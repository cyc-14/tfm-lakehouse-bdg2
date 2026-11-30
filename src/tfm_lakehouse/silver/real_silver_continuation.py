"""Resume the accepted electrical snapshot in three isolated supervised sessions."""
import hashlib
import json
import os
from pathlib import Path
import stat
from time import monotonic

from tfm_lakehouse import resource_supervisor as supervisor
from tfm_lakehouse import scalability_workspace as workspace
from tfm_lakehouse.silver import real_silver_boundary as boundary
from tfm_lakehouse.silver import real_silver_preflight as preflight

STAGES = {
    'iqr': (('iqr',), 'iqr-results.json'),
    'contextual': (('context-capture', 'contextual'), 'contextual-quality.json'),
    'weather': (('weather-capture', 'weather'), 'weather-quality.json'),
}
GRANT = 'continuation-execution.json'
HISTORICAL_SHA = 'fec83658422d496a5e88d86924d2ff038ac1511f9a2ae14ef4247ce97c7d58ec'
ELECTRICAL_UUID = 'd42f12d0-9dbb-410b-bdfe-552b02eb0edd'
ELECTRICAL_TREE_SHA = '8bca063b723caf0bd4159e075f46ac5150914e2d72a858bf386815702b145678'
_CHECKS = preflight._ROOT / 'data/checks/real-silver'
_PRIOR = _CHECKS / ('verification-' + boundary.BRONZE_RUN + '-c10b0e40e272')
_HISTORICAL_AUTHORIZATION = _PRIOR / 'historical-recovered' / 'authorization.proposed.json'
EVIDENCE = _CHECKS / ('continuation-verification-' + boundary.BRONZE_RUN)
_REQUIRE = boundary._require


def _stage_id(stage):
    _REQUIRE(isinstance(stage, str) and stage in STAGES, 'Unknown continuation stage')
    return f'continue-{stage}-{boundary.BRONZE_RUN}'


def _read(path, limit=128 * 1024, *, mount):
    """Read evidence by directory descriptor on the approved mount."""
    with boundary.checked_directory(path.parent, mount) as parent:
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        with os.fdopen(fd, 'rb') as stream:
            info = os.fstat(stream.fileno())
            _REQUIRE(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_uid == os.getuid()
                     and preflight.resource_linux._mount_id(stream.fileno()) == mount
                     and 0 < info.st_size <= limit, 'Unsafe continuation evidence file')
            data = stream.read(info.st_size + 1)
        after = os.stat(path.name, dir_fd=parent, follow_symlinks=False)
    _REQUIRE(os.path.samestat(info, after) and len(data) == info.st_size
             and after.st_mtime_ns == info.st_mtime_ns, 'Continuation evidence changed while reading')
    return data


def _hash(data):
    return hashlib.sha256(data).hexdigest()


def _electrical(mount):
    raw = _read(_HISTORICAL_AUTHORIZATION, mount=mount)
    _REQUIRE(_hash(raw) == HISTORICAL_SHA, 'Recovered electrical authorization differs')
    historical = json.loads(raw)
    origin = workspace.Campaign(workspace.SCALABILITY_ROOT / boundary.CAMPAIGN,
                                boundary.CAMPAIGN, boundary.OWNER)
    request, expected = boundary.authorization(origin, historical['request'])
    _REQUIRE(historical == expected, 'Historical electrical execution boundary differs')
    retained = json.loads(_read(EVIDENCE / 'retained-evidence.json', mount=mount))
    _REQUIRE(retained['electrical_tree_sha256'] == ELECTRICAL_TREE_SHA,
             'Historical electrical physical evidence differs')
    paths = {
        'proof': request.evidence / 'publication-proof.json',
        'quality': request.evidence / 'electrical-quality.json',
        'intent': request.output / 'intent.json',
        'completed': request.output / 'completed.json',
        'commit': request.output / 'table/_delta_log/00000000000000000000.json',
    }
    files = {name: _read(path, mount=mount) for name, path in paths.items()}
    _REQUIRE(_hash(files['proof']) == 'f6c0b182171281a3550f1a46ea06f556abc6fcf84f72d3c86841b043282290ae'
             and _hash(files['quality']) == 'aa40908d394a123df1c24659b6e0dc60ff26356ed652f589007aeb0fde2a0688'
             and _hash(files['commit']) == 'ae7a0a18b51e1f322968cd281960e87ff8f5c88d27b43a0fccb1ede50a0afa9f',
             'Retained electrical proof, quality or commit differs')
    proof, completed, intent = (json.loads(files[k]) for k in ('proof', 'completed', 'intent'))
    _REQUIRE(proof['publication'] == completed and proof['status'] == 'passed'
             and proof['intent_sha256'] == supervisor._digest(intent)
             and completed['delta_table_id'] == ELECTRICAL_UUID and completed['delta_version'] == 0
             and completed['output_rows'] == 280704, 'Retained electrical publication differs')
    pin = {'publication_id': request.publication_id, 'path': str(request.output / 'table'),
           'delta_uuid': ELECTRICAL_UUID, 'delta_version': 0,
           'physical_tree_sha256': retained['electrical_tree_sha256'],
           'files': {str(path): _hash(files[name]) for name, path in paths.items()}}
    return request, historical, pin, intent, completed


def _targets(stage):
    _stage_id(stage)
    products = {name: str(preflight._ROOT / 'data/lakehouse/real/silver-publications'
                           / f'{name}-recovery-{boundary.BRONZE_RUN}') for name in STAGES[stage][0]}
    return products, str(_CHECKS / _stage_id(stage))


def _dependency(stage, mount):
    run = _stage_id(stage)
    directory = workspace.SCALABILITY_ROOT / run / 'evidence' / run
    result_path = directory / 'completed.json'
    data = _read(result_path, mount=mount)
    result = json.loads(data)
    binding = result['configuration']['real_silver']
    products, evidence = _targets(stage)
    _REQUIRE(result['status'] == 'supervised_success' and result['evidence_status'] == 'confirmed'
             and result['configuration']['handler'] == supervisor._REAL_SILVER_HANDLER
             and result['configuration']['run_id'] == run and binding['stage'] == stage
             and binding['products'] == products and binding['evidence'] == evidence
             and not result['watchdog']['unresolved_processes']
             and result['watchdog']['collection_complete'], 'Predecessor has no accepted supervised completion')
    from tfm_lakehouse.silver.real_silver_integrated import verify_products

    with boundary.checked_directory(directory, mount) as fd:
        proof = verify_products(fd, binding)
    _REQUIRE(proof == result['real_silver'] and proof['electrical_output_rows'] == 280704,
             'Predecessor integrity evidence differs')
    return {'supervision_evidence': str(result_path), 'supervision_sha256': _hash(data),
            'authorization_sha256': binding['integrated_sha256'], 'products': proof['products']}


def authorization(campaign, stage):
    """Build a stage grant only from reviewed inputs and terminal predecessor evidence."""
    run = _stage_id(stage)
    root = workspace._lexical_root(campaign.root)
    _REQUIRE(root.name == campaign.campaign_id == run and campaign.owner_id == boundary.OWNER,
             'Continuation campaign identity differs')
    mount = boundary._mount(campaign)
    request, historical, electrical, _, _ = _electrical(mount)
    products, evidence = _targets(stage)
    dependencies = {prefix: _dependency(prefix, mount)
                    for prefix in tuple(STAGES)[:tuple(STAGES).index(stage)]}
    grant = {
        'authorization': 'execute_continuation_stage_once', 'stage': stage, 'mode': 'real',
        'run': run, 'owner_id': boundary.OWNER, 'handler': supervisor._REAL_SILVER_HANDLER,
        'module': supervisor._CHILD_MODULE, 'executable': supervisor._interpreter(),
        'cohort': historical['cohort'],
        'bronze_binding_sha256': supervisor._digest(historical['request']),
        'historical_authorization': str(_HISTORICAL_AUTHORIZATION),
        'historical_authorization_sha256': HISTORICAL_SHA, 'electrical': electrical,
        'dependencies': dependencies, 'products': products, 'evidence': evidence, 'root': str(root),
        'supervisor_evidence': str(root / 'evidence' / run), 'temporary': str(root / 'temp'),
        'spark_local': str(root / 'spark-local'), 'spark_conf': str(root / 'spark-conf'),
        'basetemp': str(root / 'temp' / ('pytest-' + run)),
        'runtime_sha256': supervisor._digest(boundary.runtime_inventory(campaign)),
        'effects': ['read_pinned_bronze_and_electrical', 'read_exact_accepted_predecessors',
                    'write_exclusive_stage_outputs_and_evidence', 'write_isolated_spark_and_supervisor_files',
                    'discard_process_output_to_dev_null'],
    }
    boundary._validate_destinations(campaign, request, grant)
    for path in boundary._destinations(grant).values():
        _REQUIRE(not (path.is_relative_to(request.output) or request.output.is_relative_to(path)),
                 'Continuation write scope overlaps retained electrical Silver')
    return request, grant


def load_stage(campaign, stage, digest):
    _REQUIRE(isinstance(digest, str) and preflight._SHA.fullmatch(digest), 'Invalid continuation grant digest')
    data = _read(campaign.root / 'spark-conf' / GRANT, 8192, mount=boundary._mount(campaign))
    _REQUIRE(_hash(data) == digest, 'Continuation grant digest differs')
    request, expected = authorization(campaign, stage)
    _REQUIRE(data == supervisor._encode(expected), 'Continuation inputs, outputs or runtime altered')
    return request, expected


def configure_stage(campaign, basetemp, run, parameters, reservations, *, child):
    _REQUIRE(parameters.approval_sha256 == HISTORICAL_SHA, 'Historical electrical approval differs')
    _REQUIRE(child or boundary._PARENT_GRANT.get() == parameters.integrated_sha256,
             'Explicit continuation activation is required')
    _, grant = load_stage(campaign, parameters.stage, parameters.integrated_sha256)
    _REQUIRE(str(basetemp) == grant['basetemp'] and run == grant['run'], 'Continuation run identity differs')
    if reservations is not None:
        _REQUIRE(reservations == boundary.destination_identities(grant, boundary._mount(campaign)),
                 'Continuation reservations changed')
    return {'mode': 'real', 'stage': parameters.stage, 'integrated_sha256': parameters.integrated_sha256,
            'products': grant['products'], 'evidence': grant['evidence'], 'reservations': reservations,
            'annexes': [STAGES[parameters.stage][1]]}


def verify_physical_inputs(grant, mount):
    from tfm_lakehouse.silver.weather_integrity import weather_tree_fingerprint

    inputs = [grant['electrical']]
    inputs += [product for previous in grant['dependencies'].values()
               for product in previous['products'].values()]
    for item in inputs:
        path = Path(item['path'])
        workspace._reject_submounts(path)
        with boundary.checked_directory(path, mount) as fd:
            before = boundary._identity(fd)
            _REQUIRE(weather_tree_fingerprint(path) == item['physical_tree_sha256'],
                     'Continuation input physical tree differs')
        with boundary.checked_directory(path, mount) as fd:
            _REQUIRE(boundary._identity(fd) == before, 'Continuation input directory moved')
        workspace._reject_submounts(path)


def _read_context(spark, products, mount):
    from tfm_lakehouse.silver import weather_capture, weather_integrity

    parent = products['contextual']
    target = Path(parent['path'])
    folder = target.parent
    intent = json.loads(_read(folder / 'intent.json', mount=mount))
    stored = json.loads(_read(folder / 'completed.json', mount=mount))
    capture = products['context-capture']
    _REQUIRE(stored['intent_sha256'] == supervisor._digest(intent)
             and all(intent['capture'].get(key) == value for key, value in capture.items())
             and all(stored.get(key) == value for key, value in parent.items()),
             'Retained contextual publication identity differs')
    _REQUIRE(weather_integrity.weather_tree_fingerprint(target) == parent['physical_tree_sha256']
             and weather_integrity.weather_tree_fingerprint(Path(capture['path'])) == capture['physical_tree_sha256'],
             'Retained contextual publication or capture changed')
    commit = weather_capture._commit(spark, target, intent)
    _REQUIRE(all(parent.get(key) == commit[key] for key in ('delta_version', 'delta_table_id', 'commit_sha256')),
             'Retained contextual Delta commit differs')
    frame = spark.read.format('delta').option('versionAsOf', 0).load(str(target))
    schema = intent['logical_schema']
    for field in schema['fields']:
        field['nullable'] = True
    _REQUIRE(schema == frame.schema.jsonValue(), 'Retained contextual schema differs')
    return frame


def execute_stage(spark, campaign, evidence_fd, configuration, prepared):
    from tfm_lakehouse.bronze_calibration import _delta_storage
    from tfm_lakehouse.silver import real_silver_integrated as shared
    from tfm_lakehouse.silver import real_silver_workload as workload
    from tfm_lakehouse.silver import silver_synthetic_publication as publication
    from tfm_lakehouse.silver.weather_integrity import weather_tree_fingerprint

    workload._verify_grant(campaign, evidence_fd, configuration)
    request, grant, _ = prepared
    binding = configuration['real_silver']
    stage, digest = binding['stage'], binding['integrated_sha256']
    _REQUIRE(load_stage(campaign, stage, digest) == (request, grant), 'Active continuation grant differs')
    mount = boundary._mount(campaign)
    folder = request.output
    _, _, pinned, intent, prior = _electrical(mount)
    electrical, identity = shared._read_electrical(spark, folder, intent, prior)
    _REQUIRE(identity['physical_tree_sha256'] == pinned['physical_tree_sha256'],
             'Retained electrical physical tree differs')
    paths = {name: Path(path) for name, path in grant['products'].items()}
    products = {}
    annexes = {}
    start = monotonic()

    def diagnostics(name, value):
        file = Path(grant['evidence']) / (name + '.json')
        publication._exclusive_json(file, json.loads(json.dumps(value, default=str, allow_nan=False)))
        annexes[file.name] = shared._evidence_hash(file)

    def product_intent(name, **parents):
        return {'publication_id': paths[name].name, 'real_profile': 'real', 'grant_sha256': digest,
                'bronze_binding_sha256': intent['input_binding_sha256'], 'silver': identity, **parents}

    if stage == 'iqr':
        shared._publish_iqr(spark, electrical, identity, paths, products, digest, diagnostics)
    else:
        pins = {pin.relative_path: pin for pin in request.inputs}
        _, tables = workload._table_pins(preflight._ROOT, pins, request, 'real', mount,
                                        include_weather=stage == 'weather')
        if stage == 'contextual':
            item, parquet, lineage = tables['metadata']
            metadata = workload._read_exact(spark, item, parquet)
            workload._verify_cohort(metadata, item, lineage, grant['cohort'])
            shared._publish_context(spark, electrical, metadata, paths, products, product_intent, diagnostics)
        else:
            parents = grant['dependencies']['contextual']['products']
            context = _read_context(spark, parents, mount)
            products['contextual'] = parents['contextual']
            shared._publish_weather(spark, electrical, context, tables['weather'], paths, products,
                                    product_intent, diagnostics, prior['output_rows'])
            del products['contextual']

    boundary.verify_inputs(campaign, request, grant)
    verify_physical_inputs(grant, mount)
    _REQUIRE(load_stage(campaign, stage, digest) == (request, grant)
             and weather_tree_fingerprint(folder / 'table') == pinned['physical_tree_sha256']
             and boundary.destination_identities(grant, mount) == binding['reservations'],
             'Continuation inputs or destinations changed')
    for product in products.values():
        _REQUIRE(weather_tree_fingerprint(Path(product['path'])) == product['physical_tree_sha256'],
                 'Continuation output physical tree changed')
    summary = {
        'status': 'passed', 'stage': stage, 'grant_sha256': digest, 'electrical_output_rows': prior['output_rows'],
        'products': {name: {key: value[key] for key in ('path', 'delta_table_id', 'delta_version',
                                                       'commit_sha256', 'physical_tree_sha256')}
                     for name, value in products.items()},
        'diagnostics_sha256': annexes, 'stage_seconds': monotonic() - start,
        'storage': {name: _delta_storage(Path(value['path'])) for name, value in products.items()},
        'product_evidence_sha256': {
            name: {file: shared._evidence_hash(paths[name] / file) for file in ('intent.json', 'completed.json')}
            for name in products},
        'dependencies_sha256': supervisor._digest(grant['dependencies']),
    }
    publication._exclusive_json(Path(grant['evidence']) / 'integrated-proof.json', summary)
    supervisor._write_record(evidence_fd, 'integrated-silver.json', summary)


def launch(stage, digest):
    """Activate one exact, already prepared stage through the existing supervisor."""
    run = _stage_id(stage)
    root = workspace.SCALABILITY_ROOT / run
    config = str(root / 'spark-conf' / GRANT)
    _REQUIRE(os.environ.get('TFM_REAL_CONFIG') == config, 'TFM_REAL_CONFIG must name the exact stage grant')
    del os.environ['TFM_REAL_CONFIG']
    token = boundary._PARENT_GRANT.set(digest)
    try:
        campaign = workspace.authorize_campaign(run, boundary.OWNER)
        return supervisor.launch_supervised_workload(
            campaign, root / 'temp' / ('pytest-' + run), run, handler=supervisor._REAL_SILVER_HANDLER,
            parameters=supervisor.RealSilverParameters(HISTORICAL_SHA, digest, stage),
        )
    finally:
        boundary._PARENT_GRANT.reset(token)
        os.environ['TFM_REAL_CONFIG'] = config
