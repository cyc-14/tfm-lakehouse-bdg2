"""Fixed completeness and dependency contract for a synthetic H09 execution."""

from hashlib import sha256
import os
from pathlib import Path
import re
from uuid import UUID

from tfm_lakehouse import resource_supervisor as supervisor
from tfm_lakehouse.config import BronzeConfig
from tfm_lakehouse.gold import analytics, synthetic as gold
from tfm_lakehouse.ingestion import historical_snapshot as bronze
from tfm_lakehouse.silver import contextual_identity, historical_publication as history
from tfm_lakehouse.silver import real_silver_workload
from tfm_lakehouse.silver import silver_iqr_publication as iqr
from tfm_lakehouse.silver import silver_synthetic_publication as silver
from tfm_lakehouse.silver import weather_capture, weather_identity, weather_publication
from tfm_lakehouse.silver.weather_integrity import weather_tree_fingerprint

PROFILE = 'synthetic-weather-chain-v1'
DATASET = 'invented-weather-chain'
VERSION = 1
LOCAL_VERSION = 3
LOCAL_POLICY = 'local-user-service-v1'
REAL_PROFILE = 'bdg2-sixteen-buildings-v1'
REAL_POLICY = 'local-real-user-service-v1'
REAL_DATASET = real_silver_workload._REFERENCE
SOURCES = ('electricity', 'metadata', 'weather')
VERIFIED = 'verified-execution.json'
PROOF = 'execution-proof.json'
ACCEPTED = 'accepted/manifest.json'
_SHA = re.compile('[a-f0-9]{64}')
_MAX_RECORD = 2 * 1024**2

# Order is topological. Edges represent table reads that produce another table.
# Independent reconciliation reads are recorded separately.
GRAPH = {
    'bronze_electricity': (),
    'bronze_metadata': (),
    'bronze_weather': (),
    'electrical': ('bronze_electricity',),
    'contextual_capture': ('electrical', 'bronze_metadata'),
    'contextual': ('contextual_capture',),
    'weather_capture': ('contextual', 'bronze_weather'),
    'weather': ('weather_capture',),
    'weather_observations': ('weather',),
    'weather_coverage': ('weather_observations',),
}
CHECK_INPUTS = {
    'contextual': ('electrical', 'bronze_metadata'),
    'weather_capture': ('electrical',),
    'weather': ('electrical', 'contextual'),
    'weather_coverage': ('weather',),
}
NAMESPACES = {
    'electrical': 'silver-publications',
    'contextual_capture': 'contextual-captures',
    'contextual': 'contextual-publications',
    'weather_capture': 'weather-captures',
    'weather': 'weather-publications',
}

_WEATHER_METHOD = [weather_identity.ASSOCIATION_POLICY, weather_identity.NUMERIC_POLICY,
                   weather_identity.QUALITY_POLICY]
CONTRACTS = {
    **{f'bronze_{name}': ['h02-bronze-v1', 'h09-historical-v1'] for name in SOURCES},
    'electrical': [silver._TRANSFORM],
    'contextual_capture': ['contextual-capture-v1', contextual_identity.ENRICHMENT_VERSION],
    'contextual': ['contextual-intent-v2', contextual_identity.ENRICHMENT_VERSION],
    'weather_capture': ['weather-capture-v1', *_WEATHER_METHOD],
    'weather': ['weather-publication-v1', *_WEATHER_METHOD],
    **{name: [analytics.METHODOLOGY] for name in gold.PRODUCTS},
}
CHECKS = {
    **{f'bronze_{name}': 'h02-manifest-schema-count-commit' for name in SOURCES},
    'electrical': 'h05-schema-count-multiset',
    'contextual_capture': 'contextual_and_electrical_multisets_passed',
    'contextual': 'schema_multiset_passed',
    'weather_capture': 'full_context_electric_passed',
    'weather': 'full_capture_context_electric_passed',
    **{name: gold.RECONCILIATION for name in gold.PRODUCTS},
}
REAL_GRAPH = {
    **GRAPH, 'iqr': ('electrical',),
    'energy_periods': ('electrical', 'iqr', 'contextual'),
    'energy_profiles': ('electrical', 'iqr', 'contextual'),
}
REAL_ROWS = {
    'bronze_electricity': 17544, 'bronze_metadata': 1636, 'bronze_weather': 331166,
    'electrical': 280704, 'iqr': 16, 'contextual_capture': 280704, 'contextual': 280704,
    'weather_capture': 280704, 'weather': 280704, 'energy_periods': 15918, 'energy_profiles': 3376,
    'weather_observations': 280704, 'weather_coverage': 3200,
}
REAL_CONTRACTS = {
    **CONTRACTS, 'electrical': [real_silver_workload.boundary.TRANSFORM],
    'iqr': [iqr.IQR_METHOD], 'energy_periods': [analytics.METHODOLOGY], 'energy_profiles': [analytics.METHODOLOGY],
    'contextual_capture': [contextual_identity.ENRICHMENT_VERSION, contextual_identity.HISTORICAL_ZONE_PROFILE],
    'contextual': [contextual_identity.ENRICHMENT_VERSION],
    'weather_capture': _WEATHER_METHOD, 'weather': _WEATHER_METHOD,
}
REAL_CHECKS = {
    **CHECKS, 'electrical': 'raw-csv-and-cohort-reconciled', 'iqr': 'independent-iqr-and-multiset-reconciled',
    'energy_periods': 'nominal-grid-and-iqr-reconciled', 'energy_profiles': 'nominal-grid-reconciled',
}
REAL_CHECK_INPUTS = {**CHECK_INPUTS, 'electrical': ('bronze_metadata',), 'contextual': ('electrical',),
                     'weather_capture': ('contextual',)}
REAL_GOLD = ('energy_periods', 'energy_profiles', 'weather_observations', 'weather_coverage')


class ExecutionError(supervisor.SupervisorError):
    """The selected execution cannot be accepted or materialized."""


def require(condition, message):
    if not condition:
        raise ExecutionError(message)


def config_for(root: Path) -> BronzeConfig:
    raw = root / 'raw'
    return BronzeConfig(raw, root / 'lakehouse', raw / 'electricity.csv', raw / 'metadata.csv',
                        'synthetic', DATASET, weather=raw / 'weather.csv')


def real_config(root, identity):
    paths = {name: Path(path) for name, path in identity['paths'].items()}
    return BronzeConfig(Path(identity['raw_root']), root / 'lakehouse', paths['electricity'],
                        paths['metadata'], 'real', REAL_DATASET, weather=paths['weather'])


def read_record(path):
    """Read one bounded, canonical record and its byte digest."""
    try:
        with silver._open_regular(path, os.O_RDONLY) as stream:
            supervisor._check_io()
            raw = stream.read(_MAX_RECORD + 1)
        require(len(raw) <= _MAX_RECORD, 'Execution record exceeds its limit')
        return supervisor._decode(raw), sha256(raw).hexdigest()
    except (OSError, ValueError, RuntimeError) as exc:
        raise ExecutionError(f'Invalid or unavailable execution record {path.name}') from exc


def _hash(value):
    return isinstance(value, str) and _SHA.fullmatch(value) is not None


def _keys(value, expected):
    return isinstance(value, dict) and value.keys() == set(expected)


def _uuid(value):
    try:
        return isinstance(value, str) and str(UUID(value)) == value
    except ValueError:
        return False


def parents(products, names):
    return {name: bronze.identity_sha256(products[name]['identity']) for name in names}


def validate(record, execution_id, *, accepted):
    """Enforce the complete profile independently of the members supplied."""
    supervisor._identifier(execution_id)
    keys = ('manifest_schema', 'contract_version', 'execution_id', 'status', 'data_kind',
            'profile', 'dataset', 'history', 'environment', 'products')
    version = record.get('contract_version') if isinstance(record, dict) else None
    real = isinstance(record, dict) and record.get('profile') == REAL_PROFILE
    graph, contracts, checks, check_inputs = (
        (REAL_GRAPH, REAL_CONTRACTS, REAL_CHECKS, REAL_CHECK_INPUTS) if real
        else (GRAPH, CONTRACTS, CHECKS, CHECK_INPUTS))
    versioned = accepted and version in (2, LOCAL_VERSION)
    completion = 'acceptance' if versioned else 'supervision'
    require(_keys(record, (*keys, completion) if accepted else keys)
            and record['manifest_schema'] == 'tfm-execution-manifest'
            and type(version) is int and (version == LOCAL_VERSION if real else (version == VERSION or versioned))
            and record['execution_id'] == execution_id and record['data_kind'] == ('real' if real else 'synthetic')
            and record['profile'] == (REAL_PROFILE if real else PROFILE)
            and record['status'] == ('accepted' if accepted else 'verified'),
            'Incompatible execution manifest or execution identity')
    dataset, environment, pinned, products = (record[key] for key in ('dataset', 'environment', 'history', 'products'))
    dataset_keys = ('reference', 'source_sha256', 'inventory_sha256') if real else ('reference', 'source_sha256')
    require(_keys(dataset, dataset_keys) and dataset['reference'] == (REAL_DATASET if real else DATASET)
            and (not real or _hash(dataset['inventory_sha256']))
            and _keys(dataset['source_sha256'], SOURCES) and all(map(_hash, dataset['source_sha256'].values())),
            'Execution dataset identity is incomplete')
    require(_keys(environment, ('spark_version', 'spark_profile_sha256', 'sql_timezone',
                                'timezone_resources_sha256', 'reproducibility'))
            and environment['spark_version'] == '3.5.7' and environment['sql_timezone'] == 'UTC'
            and environment['reproducibility'] == 'sealed-read-only'
            and _hash(environment['spark_profile_sha256']) and _hash(environment['timezone_resources_sha256']),
            'Execution environment is incompatible')
    require(_keys(pinned, ('identity', 'sha256')) and isinstance(pinned['identity'], dict)
            and _hash(pinned['sha256']) and bronze.identity_sha256(pinned['identity']) == pinned['sha256'],
            'Historical Silver identity is incomplete or differs')
    historical = pinned['identity']
    if real:
        require(_keys(historical, ('bronze', 'sources', 'timezone_evidence'))
                and _keys(historical['sources'], ('raw_root', 'paths'))
                and _keys(historical['sources']['paths'], SOURCES)
                and isinstance(historical['bronze'], dict) and isinstance(historical['timezone_evidence'], list),
                'Incompatible retained real execution identity')
    else:
        require(_keys(historical, ('identity_version', 'kind', 'publication_id', 'bronze', 'products',
                               'timezone_evidence'))
            and type(historical['identity_version']) is int and historical['identity_version'] == history._CONTRACT
            and historical['kind'] == 'weather' and historical['publication_id'] == execution_id
            and isinstance(historical['bronze'], dict) and isinstance(historical['products'], dict)
            and isinstance(historical['timezone_evidence'], list), 'Incompatible historical execution identity')
    require(_keys(products, graph), 'Mandatory execution products differ')
    table_ids = set()
    for name in graph:
        row = products[name]
        require(_keys(row, ('identity', 'contracts', 'dependencies', 'reconciliation'))
                and row['contracts'] == contracts[name], f'Incompatible contract for {name}')
        pin = row['identity']
        common = ('publication_id', 'delta_table_id', 'delta_version', 'schema_sha256',
                  'output_rows', 'commit_sha256')
        physical = ('manifest_sha256', 'snapshot_sha256') if name.startswith('bronze_') else (
            'physical_tree_sha256', 'intent_sha256')
        require(_keys(pin, (*common, *physical)) and _uuid(pin['delta_table_id'])
                and type(pin['delta_version']) is int and pin['delta_version'] == 0
                and type(pin['output_rows']) is int and pin['output_rows'] > 0
                and (not real or pin['output_rows'] == REAL_ROWS[name])
                and all(_hash(pin[key]) for key in ('schema_sha256', 'commit_sha256', *physical)),
                f'Invalid table UUID, version or integrity identity for {name}')
        publication_id = (historical['bronze'].get('publication_id')
                          if name.startswith('bronze_') else
                          f'{execution_id}/{name}' if name in (REAL_GOLD if real else gold.PRODUCTS)
                          else f'{execution_id}-{name.replace("_", "-")}' if real else execution_id)
        require(isinstance(publication_id, str) and pin['publication_id'] == publication_id
                and pin['delta_table_id'] not in table_ids,
                f'Substituted or mixed execution product {name}')
        table_ids.add(pin['delta_table_id'])
        require(row['dependencies'] == parents(products, graph[name]), f'Direct dependencies differ for {name}')
        proof = row['reconciliation']
        require(_keys(proof, ('check', 'evidence_sha256', 'inputs')) and proof['check'] == checks[name]
                and _hash(proof['evidence_sha256']) and proof['inputs'] == parents(products, check_inputs.get(name, ())),
                f'Reconciliation evidence differs for {name}')
    if versioned:
        proof = record['acceptance']
        require(_keys(proof, ('integrity', 'operational_safety', 'metric_validity')),
                'Missing protected execution acceptance evidence')
        integrity, safety = proof['integrity'], proof['operational_safety']
        policy_key, policy_value = ('policy_version', 1) if version == 2 else (
            'policy', REAL_POLICY if real else LOCAL_POLICY)
        require(_keys(integrity, ('status', 'candidate_sha256')) and integrity['status'] == 'verified'
                and _hash(integrity['candidate_sha256'])
                and _keys(safety, ('status', policy_key, 'proof_sha256'))
                and safety['status'] == 'verified' and type(safety[policy_key]) is type(policy_value)
                and safety[policy_key] == policy_value and _hash(safety['proof_sha256'])
                and isinstance(proof['metric_validity'], dict),
                'Invalid protected execution acceptance evidence')
    elif accepted:
        proof = record['supervision']
        require(_keys(proof, ('verified_sha256', 'completed_sha256')) and all(map(_hash, proof.values())),
                'Missing execution completion or supervision evidence')


def _entry(products, name, pin, evidence):
    return {
        'identity': pin, 'contracts': CONTRACTS[name], 'dependencies': parents(products, GRAPH[name]),
        'reconciliation': {'check': CHECKS[name], 'evidence_sha256': evidence,
                           'inputs': parents(products, CHECK_INPUTS.get(name, ()))},
    }


def real_folder(root, execution_id, role):
    if role in REAL_GOLD:
        return root / 'gold' / role
    return root / 'silver-publications' / f'{execution_id}-{role.replace("_", "-")}'


def real_table(root, execution_id, role):
    return real_folder(root, execution_id, role) / ('silver_iqr_limits' if role == 'iqr' else 'table')


def real_product(root, execution_id, role, products, *, finalized=True):
    """Rebuild real product identity from its exact commit and retained evidence."""
    folder = real_folder(root, execution_id, role)
    table = real_table(root, execution_id, role)
    intent = iqr._read(folder / 'intent.json')
    marker = iqr._read(folder / 'completed.json') if finalized else None
    commit, metadata = weather_capture.physical_commit(table, intent)
    schema = bronze._object(metadata['schemaString'])
    dependency_pins = parents(products, REAL_GRAPH[role])
    require(intent['dependencies'] == dependency_pins, f'Retained direct dependencies differ for {role}')
    tree = weather_tree_fingerprint(table)
    if marker is not None:
        publication_id = marker['publication_id'] if role != 'iqr' else marker['intent']['publication_id']
        require(publication_id == intent['publication_id'] and (role != 'iqr' or marker['intent'] == intent)
                and marker['delta_table_id'] == commit['delta_table_id']
                and marker['delta_version'] == commit['delta_version']
                and marker.get('commit_sha256', commit['commit_sha256']) == commit['commit_sha256']
                and marker.get('physical_tree_sha256', tree) == tree
                and ('schema' not in marker or marker['schema'] == schema)
                and marker['output_rows'] == REAL_ROWS[role]
                and marker.get('status') in ('passed', 'reconciled'),
                f'Real reconciliation or product identity differs for {role}')
    pin = {key: commit[key] for key in ('delta_table_id', 'delta_version', 'commit_sha256')}
    pin.update(publication_id=intent['publication_id'], schema_sha256=bronze.identity_sha256(schema),
               output_rows=REAL_ROWS[role], physical_tree_sha256=tree, intent_sha256=bronze.identity_sha256(intent))
    return {'identity': pin, 'contracts': REAL_CONTRACTS[role], 'dependencies': dependency_pins,
            'reconciliation': {'check': REAL_CHECKS[role], 'evidence_sha256': bronze.identity_sha256(marker),
                               'inputs': parents(products, REAL_CHECK_INPUTS.get(role, ()))}}


def real_products_from_records(root, execution_id, historical):
    products = _bronze_products(historical)
    for role in REAL_GRAPH:
        if role not in products:
            products[role] = real_product(root, execution_id, role, products)
    return products


def _folder(root, name, execution_id):
    return (root / NAMESPACES[name] / execution_id if name in NAMESPACES
            else root / 'gold' / name)


def _bronze_products(historical):
    selected = historical['bronze']
    require(_keys(selected['tables'], SOURCES), 'Unexpected Bronze products')
    products = {}
    for name in SOURCES:
        table = selected['tables'][name]
        pin = {key: table[key] for key in ('delta_table_id', 'delta_version', 'output_rows',
                                           'commit_sha256', 'schema_sha256')}
        pin.update(publication_id=selected['publication_id'], manifest_sha256=selected['manifest_sha256'],
                   snapshot_sha256=bronze.identity_sha256(table))
        role = f'bronze_{name}'
        products[role] = _entry(products, role, pin, selected['manifest_sha256'])
    return products


def _silver_markers(root, execution_id, historical):
    required = {'electrical', 'contextual', 'weather_capture', 'weather'}
    require(historical['kind'] == 'weather' and historical['publication_id'] == execution_id
            and _keys(historical['products'], required)
            and all(item['id'] == execution_id for item in historical['products'].values()),
            'Historical Silver belongs to a different execution')
    markers = {}
    for name in NAMESPACES:
        folder = _folder(root, name, execution_id)
        tree = weather_tree_fingerprint(folder)
        intent, marker = history._records(folder, tree)
        if name != 'contextual_capture':
            require(historical['products'][name]['tree_sha256'] == tree, f'Historical {name} seal differs')
        markers[name] = (intent, marker, tree)

    capture_intent, captured, tree = markers['contextual_capture']
    context_intent, context, _ = markers['contextual']
    binding = iqr._read(root / 'contextual-capture-bindings' / f'{execution_id}.json')
    require(binding == {'contract_version': 1, 'publication_id': execution_id, 'capture_id': execution_id,
                        'owner_id': execution_id, 'capture_tree_sha256': tree, 'capture_evidence': captured}
            and capture_intent['capture_id'] == capture_intent['owner_id'] == execution_id
            and capture_intent['contextual_intent'] == context_intent and captured['intent'] == capture_intent,
            'Contextual capture binding differs')
    return markers, context['output_rows']


def products_from_records(root, execution_id, historical, *, include_gold=True):
    """Reconstruct every pin, checking the recorded generation and actual direct inputs."""
    products = _bronze_products(historical)
    markers, context_rows = _silver_markers(root, execution_id, historical)
    for name in NAMESPACES:
        intent, marker, tree = markers[name]
        commit_hash = marker.get('commit_sha256')
        if name == 'electrical':
            require(marker['status'] == 'passed' and intent['transform_version'] == silver._TRANSFORM,
                    'Electrical Silver was not reconciled')
            # H05 completed.json pre-dates the explicit commit hash.
            log = _folder(root, name, execution_id) / 'table/_delta_log/00000000000000000000.json'
            commit_hash = bronze._file_sha256(log)
        else:
            require(marker['reconciliation'] == CHECKS[name], f'{name} was not reconciled')
        if name in ('contextual_capture', 'contextual'):
            context_intent = intent if name == 'contextual' else intent['contextual_intent']
            require(context_intent['enrichment_version'] == contextual_identity.ENRICHMENT_VERSION
                    and type(context_intent['contract_version']) is int
                    and context_intent['contract_version'] == contextual_identity.INTENT_CONTRACT_VERSION,
                    'Contextual methodology differs')
        if name in ('weather_capture', 'weather'):
            expected = weather_capture.CAPTURE_VERSION if name == 'weather_capture' else weather_publication.PUBLICATION_VERSION
            require(type(intent['contract_version']) is int and intent['contract_version'] == expected,
                    f'{name} contract differs')
            require(intent['owner_id'] == intent['capture_id'] == execution_id, f'{name} generation differs')
            if name == 'weather_capture':
                weather = intent['weather_identity']
                require([weather[key] for key in ('association_policy', 'numeric_policy', 'quality_policy')] ==
                        _WEATHER_METHOD, 'Weather association methodology differs')
        pin = {key: marker[key] for key in ('delta_table_id', 'delta_version')}
        pin.update(publication_id=execution_id, commit_sha256=commit_hash,
                   schema_sha256=bronze.identity_sha256(marker.get('schema', marker.get('physical_schema'))),
                   output_rows=marker.get('output_rows', context_rows), physical_tree_sha256=tree,
                   intent_sha256=bronze.identity_sha256(intent))
        products[name] = _entry(products, name, pin, bronze.identity_sha256(marker))

    if include_gold:
        for name in gold.PRODUCTS:
            folder = _folder(root, name, execution_id)
            tree = weather_tree_fingerprint(folder)
            intent, marker = history._records(folder, tree)
            expected = gold.intent_for(execution_id, name, parents(products, GRAPH[name]), intent['logical_schema'])
            require(intent == expected and marker['publication_id'] == intent['publication_id'],
                    f'Gold direct dependencies or generation differ for {name}')
            require(marker['reconciliation'] == gold.RECONCILIATION
                    and weather_tree_fingerprint(folder / 'table') == marker['physical_tree_sha256'],
                    f'Gold {name} reconciliation or physical identity differs')
            products[name] = _entry(products, name, gold.binding(marker, intent), bronze.identity_sha256(marker))
    return products


def verify_retained(root, execution_id, record):
    """Verify local retained records and physical hashes without starting Spark."""
    pinned = record['history']['identity']
    selected = pinned['bronze']
    real = record['profile'] == REAL_PROFILE
    config = real_config(root, pinned['sources']) if real else config_for(root)
    actual, _ = bronze._inspect(config, selected['publication_id'], selected['manifest_sha256'])
    bronze._match(selected, actual)
    require(record['dataset']['source_sha256'] == {
        name: table['commit_metadata']['source_sha256'] for name, table in actual['tables'].items()},
        'Bronze source hashes differ from the execution')
    require(record['environment']['timezone_resources_sha256'] == bronze.identity_sha256(pinned['timezone_evidence']),
            'Execution timezone evidence differs')
    if real:
        folder = real_folder(root, execution_id, 'contextual_capture')
        require(iqr._read(folder / 'completed.json')['timezone_evidence'] == pinned['timezone_evidence'],
                'Real contextual timezone resources differ')
        products = real_products_from_records(root, execution_id, pinned)
        require(bronze.identity_sha256(products) == bronze.identity_sha256(record['products']),
                'Real execution product identity differs')
        return
    current, *_ = history._inspect(root, 'weather', execution_id, actual)
    require(bronze.identity_sha256(current) == record['history']['sha256'], 'Historical dependencies differ')
    require(bronze.identity_sha256(products_from_records(root, execution_id, pinned)) ==
            bronze.identity_sha256(record['products']), 'Execution product identity differs')
