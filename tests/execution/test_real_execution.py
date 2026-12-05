"""Contract checks for the real profile with invented files and a mocked JVM boundary."""

from contextlib import contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
from unittest.mock import Mock
from uuid import uuid4

import pytest
from pyspark.sql.types import StringType, StructField, StructType
from test_local_execution import _records as synthetic_proof

from tfm_lakehouse import execution_manifest as manifest, execution_publication as execution
from tfm_lakehouse import local_execution as local, resource_linux as linux
from tfm_lakehouse import resource_supervisor as supervisor, scalability_workspace as workspace
from tfm_lakehouse.config import load_execution_config
from tfm_lakehouse.ingestion import historical_snapshot as bronze
from tfm_lakehouse.silver import contextual_identity, real_silver_preflight as preflight
from tfm_lakehouse.silver import silver_iqr_publication as iqr
from tfm_lakehouse.visualization import workload as visualization

pytestmark = pytest.mark.unit

_SCHEMA = StructType([StructField('value', StringType())])
_ROLES = {
    'bronze_electricity', 'bronze_metadata', 'bronze_weather', 'electrical', 'iqr', 'contextual_capture',
    'contextual', 'weather_capture', 'weather', 'energy_periods', 'energy_profiles',
    'weather_observations', 'weather_coverage',
}


def _write_actions(path, actions):
    path.write_text(''.join(json.dumps(action) + '\n' for action in actions), encoding='utf-8')


def _delta_header(identity, metadata):
    return [{'protocol': {'minReaderVersion': 1, 'minWriterVersion': 2}},
            {'metaData': {'id': identity, 'schemaString': _SCHEMA.json(),
                          'format': {'provider': 'parquet'}, 'partitionColumns': []}},
            {'commitInfo': {'timestamp': 1, 'userMetadata': metadata}}]


def _bronze_fixture(root, multiparts=True):
    raw = root / 'raw'
    source_paths = {name: str(raw / (name + '.csv')) for name in manifest.SOURCES}
    config = manifest.real_config(root, {'raw_root': str(raw), 'paths': source_paths})
    reports = config.namespace / '_runs'
    reports.mkdir(parents=True)
    names = {}
    report = {'report_contract_version': 1, 'status': 'passed', 'run_id': 'selected',
              'data_kind': 'real', 'dataset_reference': config.dataset_reference,
              'configured_sources': {name: path.as_uri() for name, path in config.sources.items()}, 'tables': []}
    for name in manifest.SOURCES:
        table = config.table_path(name)
        logs = table / '_delta_log'
        logs.mkdir(parents=True)
        for file in ('part-old.parquet', 'part-active-a.parquet', 'part-active-b.parquet', 'part-later.parquet'):
            (table / file).write_bytes(b'invented physical record')
        active = ['part-active-a.parquet', *(['part-active-b.parquet'] if multiparts else [])]
        metadata = {'run_id': 'selected', 'table_name': name, 'source_sha256': 'a' * 64, 'data_kind': 'real',
                    'dataset_reference': config.dataset_reference}
        for ver, actions in enumerate([
            _delta_header(str(uuid4()), 'other') + [{'add': {'path': 'part-old.parquet'}}],
            [{'commitInfo': {'userMetadata': json.dumps(metadata, sort_keys=True)}},
             {'remove': {'path': 'part-old.parquet'}}, *[{'add': {'path': file}} for file in active]],
            [{'commitInfo': {'userMetadata': 'later'}}, {'add': {'path': 'part-later.parquet'}}],
        ]):
            _write_actions(logs / f'{ver:020}.json', actions)
        report['tables'].append({
            'name': name, 'status': 'verified', 'table_path': str(table), 'output_rows': len(active),
            'source_uri': config.sources[name].as_uri(), 'source_sha256': 'a' * 64,
            'delta_version': 1, 'output_schema': _SCHEMA.jsonValue()})
        names[name] = [table / file for file in active]
    report_path = reports / 'selected.json'
    report_path.write_text(json.dumps(report), encoding='utf-8')
    snapshot, _ = bronze._inspect(config, 'selected', bronze._file_sha256(report_path))
    return config, snapshot, names


@pytest.mark.parametrize('multiparts', [False, True])
def test_real_bronze_opens_only_the_exact_active_files(tmp_path, multiparts):
    config, snapshot, active = _bronze_fixture(tmp_path, multiparts)
    spark = Mock()
    spark.read.option.return_value = spark.read.options.return_value = spark.read

    def parquet(*paths):
        role = Path(paths[0]).parent.name
        assert paths == tuple(map(str, active[role]))
        return Mock(schema=_SCHEMA, inputFiles=lambda: [path.as_uri() for path in active[role]],
                    count=lambda: len(active[role]))

    spark.read.parquet.side_effect = parquet
    with bronze.open_pinned_bronze(spark, config, snapshot) as frames:
        assert set(frames) == set(active)
        assert all(snapshot['tables'][role]['delta_version'] == 1 for role in frames)
    assert spark.read.parquet.call_count == 3
    assert spark.read.options.call_args.kwargs['fs.file.impl'].endswith('RawLocalFileSystem')


@pytest.mark.parametrize('failure', ['missing', 'changed', 'altered_log', 'wrong_input_files'])
def test_real_bronze_rejects_missing_or_inconsistent_dependencies(tmp_path, failure):
    config, snapshot, active = _bronze_fixture(tmp_path)
    dependency = active['electricity'][0]
    spark = Mock()
    spark.read.option.return_value = spark.read.options.return_value = spark.read
    if failure == 'missing':
        dependency.unlink()
    elif failure == 'changed':
        dependency.write_bytes(b'changed')
    elif failure == 'altered_log':
        log = dependency.parent / '_delta_log' / '00000000000000000001.json'
        log.write_bytes(log.read_bytes().replace(b'part-active-a', b'part-later'))
    else:
        spark.read.parquet.return_value = Mock(schema=_SCHEMA, inputFiles=lambda: [dependency.as_uri()])
    with pytest.raises(bronze.SnapshotError):
        with bronze.open_pinned_bronze(spark, config, snapshot):
            pytest.fail('A substituted dependency reached the computation')
    if failure != 'wrong_input_files':
        spark.read.parquet.assert_not_called()


def test_large_source_is_verified_in_bounded_blocks(tmp_path, monkeypatch):
    file = tmp_path / 'electricity.csv'
    content = b'2016-01-01 12:00:00,1\n' * 20000
    file.write_bytes(content)
    pin = preflight.FileIdentity(Path(file.name), len(content), sha256(content).hexdigest())
    original_fdopen = preflight.os.fdopen
    sizes = []

    class ObservedFile:
        def __init__(self, fd):
            self.stream = original_fdopen(fd, 'rb')

        def __enter__(self):
            return self

        def __exit__(self, *_):
            self.stream.close()

        def fileno(self):
            return self.stream.fileno()

        def read(self, size):
            sizes.append(size)
            return self.stream.read(size)

    monkeypatch.setattr(preflight.os, 'fdopen', lambda fd, _: ObservedFile(fd))
    with linux._absolute_directory(tmp_path) as root_fd:
        mount = linux._mount_id(root_fd)
        preflight._verify_file(pin, root_fd, mount)
        assert max(sizes) == 65536 and len(sizes) > 3
        file.write_bytes(b'x' * len(content))
        with pytest.raises(preflight.RealSilverPreflightError, match='fingerprint'):
            preflight._verify_file(pin, root_fd, mount)


def test_historical_timezone_uses_only_the_pinned_resource_set(tmp_path, monkeypatch):
    installed = Path('/usr/share/zoneinfo/Europe/London')
    if not installed.is_file():
        pytest.skip('Requires the system zoneinfo resources')
    pinned = tmp_path / 'London'
    pinned.write_bytes(installed.read_bytes())
    monkeypatch.setattr(contextual_identity, 'HISTORICAL_LONDON_SHA256', sha256(pinned.read_bytes()).hexdigest())
    resolve = contextual_identity.historical_zone(pinned)
    assert resolve('Europe/London')[0] == 'valid'
    assert all(resolve(label) == ('unknown', None, None)
               for label in ('US/Central', 'US/Eastern', 'US/Mountain'))
    assert resolve(None)[0] == 'null' and resolve('')[0] == 'empty'
    with pytest.raises(iqr.IQRPublicationError, match='outside'):
        resolve('America/Chicago')
    pinned.write_bytes(b'tampered')
    with pytest.raises(iqr.IQRPublicationError, match='resource differs'):
        contextual_identity.historical_zone(pinned)


def test_real_configuration_requires_reviewed_policy_and_source_locations(tmp_path, monkeypatch):
    monkeypatch.setattr(workspace, 'PROJECT_ROOT', tmp_path)
    monkeypatch.setattr(workspace, 'REAL_EXECUTION_ROOT', tmp_path / 'data/lakehouse/real/executions')
    example = Path(__file__).parents[2] / 'config/bdg2.example.toml'
    data = load_execution_config(example)
    path = tmp_path / 'config' / 'bdg2.toml'
    with pytest.raises(manifest.ExecutionError, match='approved real memory'):
        local._inputs(path, data)
    page_size = os.sysconf('SC_PAGE_SIZE')
    data['resources']['memory_max_bytes'] = page_size
    for role in (*manifest.SOURCES, 'inventory'):
        data['sources'][role].update(bytes=20, sha256='d' * 64)
    binding, _ = local._inputs(path, data)
    assert binding['memory_max'] == page_size and binding['inventory_sha256'] == 'd' * 64
    data['sources']['weather']['path'] = '../data/lakehouse/real/weather.csv'
    with pytest.raises(manifest.ExecutionError, match='raw variant'):
        local._inputs(path, data)


@pytest.mark.parametrize('defect', [None, 'digest', 'size', 'variant', 'repeated', 'count'])
def test_real_inventory_matches_the_exact_three_source_pins(defect):
    pins = {role: {'bytes': 100, 'sha256': sha256(role.encode()).hexdigest()} for role in manifest.SOURCES}
    files = [{
        'relative_path': path.relative_to(preflight._RAW).as_posix(),
        'size_bytes': pins[role]['bytes'], 'sha256': pins[role]['sha256'],
        'records': manifest.REAL_ROWS[f'bronze_{role}'], 'strict_utf8_and_csv_validation': 'passed',
    } for role, path in preflight._SOURCE.items()]
    inventory = {'data_kind': 'real', 'files': files}
    if defect == 'digest':
        files[0]['sha256'] = 'f' * 64
    if defect == 'size':
        files[0]['size_bytes'] += 1
    if defect == 'variant':
        files[0]['relative_path'] = 'data/meters/cleaned/electricity.csv'
    if defect == 'repeated':
        files[2] = files[1]
    if defect == 'count':
        files[0]['records'] += 1
    if defect:
        with pytest.raises(manifest.ExecutionError, match='inventory differs'):
            local._verify_inventory(inventory, pins)
    else:
        local._verify_inventory(inventory, pins)


def test_real_reservation_is_fresh_and_separate_from_synthetic(tmp_path, monkeypatch):
    synthetic, real = (tmp_path / name for name in ('synthetic', 'real'))
    monkeypatch.setattr(workspace, 'SCALABILITY_ROOT', synthetic)
    monkeypatch.setattr(workspace, 'REAL_EXECUTION_ROOT', real)
    monkeypatch.setattr(workspace, '_check_disk_backed', lambda *_: None)
    monkeypatch.setattr(workspace, '_check_git_exclusion', lambda *_: None)
    monkeypatch.delenv('TFM_REAL_CONFIG', raising=False)
    campaign = workspace.reserve_campaign('example', 'owner', profile='real')
    other = workspace.reserve_campaign('example', 'owner')
    assert campaign.root == real / 'example' and other.root == synthetic / 'example'
    assert workspace.authorize_campaign('example', 'owner', profile='real') == campaign
    assert workspace.authorize_campaign('example', 'owner') == other
    with pytest.raises(workspace.WorkspaceError, match='already reserved'):
        workspace.reserve_campaign('example', 'owner', profile='real')


def _records_for_real(root, execution_id):
    historical = {'bronze': {'publication_id': 'selected', 'manifest_sha256': 'a' * 64, 'tables': {}},
                  'sources': {'raw_root': str(root / 'raw'), 'paths': {
                      name: str(root / 'raw' / f'{name}.csv') for name in manifest.SOURCES}},
                  'timezone_evidence': contextual_identity.historical_zone_records(Path('/zone/Europe/London'))}
    for name in manifest.SOURCES:
        historical['bronze']['tables'][name] = {
            'delta_table_id': str(uuid4()), 'delta_version': 0, 'commit_sha256': 'b' * 64, 'schema_sha256': 'c' * 64,
            'output_rows': manifest.REAL_ROWS[f'bronze_{name}']}
    products = manifest._bronze_products(historical)
    for role in manifest.REAL_GRAPH:
        if role in products:
            continue
        table = manifest.real_table(root, execution_id, role)
        logs = table / '_delta_log'
        logs.mkdir(parents=True)
        intent_id = (f'{execution_id}/{role}' if role in manifest.REAL_GOLD
                     else table.parent.name)
        intent = {'publication_id': intent_id, 'dependencies': manifest.parents(products, manifest.REAL_GRAPH[role])}
        (table.parent / 'intent.json').write_text(iqr._canonical(intent), encoding='utf-8')
        identifier = str(uuid4())
        _write_actions(logs / '00000000000000000000.json', _delta_header(identifier, iqr._canonical(intent)))
        marker = {'delta_table_id': identifier, 'delta_version': 0, 'output_rows': manifest.REAL_ROWS[role],
                  'status': 'reconciled', 'schema': _SCHEMA.jsonValue()}
        if role == 'iqr':
            marker['intent'] = intent
        else:
            marker['publication_id'] = intent_id
        (table.parent / 'completed.json').write_text(iqr._canonical(marker), encoding='utf-8')
        products[role] = manifest.real_product(root, execution_id, role, products)
    return historical, products


def test_real_catalog_attests_direct_dependencies_and_rejects_partial_publication(tmp_path):
    run_id = 'real-example'
    retained, products = _records_for_real(tmp_path, run_id)
    assert set(products) == _ROLES
    assert len(manifest.GRAPH) == 10
    assert products == manifest.real_products_from_records(tmp_path, run_id, retained)
    assert products['energy_periods']['dependencies'].keys() == {'electrical', 'iqr', 'contextual'}
    assert products['weather_coverage']['dependencies'].keys() == {'weather_observations'}
    assert products['weather_coverage']['reconciliation']['inputs'].keys() == {'weather'}
    digest = '0' * 64
    record = _candidate(run_id, retained, products, digest)
    manifest.validate(record, run_id, accepted=False)
    accepted = dict(record, status='accepted', acceptance={
        'integrity': {'status': 'verified', 'candidate_sha256': digest},
        'operational_safety': {'status': 'verified', 'policy': manifest.REAL_POLICY, 'proof_sha256': digest},
        'metric_validity': {}})
    manifest.validate(accepted, run_id, accepted=True)
    staged = tmp_path / 'evidence'
    staged.mkdir()
    execution._publish(staged, accepted)
    assert manifest.read_record(staged / manifest.ACCEPTED)[0] == accepted
    with pytest.raises(manifest.ExecutionError, match='Mandatory'):
        manifest.validate(dict(accepted, products={role: item for role, item in products.items()
                                                   if role != 'iqr'}), run_id, accepted=True)
    completed = manifest.real_folder(tmp_path, run_id, 'iqr') / 'completed.json'
    completed.unlink()
    with pytest.raises(iqr.IQRPublicationError):
        manifest.real_products_from_records(tmp_path, run_id, retained)


def _candidate(run_id, retained, products, spark_sha):
    return {'manifest_schema': 'tfm-execution-manifest', 'contract_version': manifest.LOCAL_VERSION,
            'execution_id': run_id, 'data_kind': 'real', 'profile': manifest.REAL_PROFILE, 'status': 'verified',
            'products': products, 'history': {'identity': retained, 'sha256': bronze.identity_sha256(retained)},
            'dataset': {'reference': manifest.REAL_DATASET, 'source_sha256': dict.fromkeys(manifest.SOURCES, 'a' * 64),
                        'inventory_sha256': 'b' * 64},
            'environment': {'spark_version': '3.5.7', 'spark_profile_sha256': spark_sha, 'sql_timezone': 'UTC',
                            'timezone_resources_sha256': bronze.identity_sha256(retained['timezone_evidence']),
                            'reproducibility': 'sealed-read-only'}}


@pytest.mark.parametrize('bad_request', [False, True])
def test_real_acceptance_binds_a_distinct_policy_and_approved_request(tmp_path, monkeypatch, bad_request):
    retained, products = _records_for_real(tmp_path, 'run')
    records, application = synthetic_proof(tmp_path, complete=True)
    request, safety = records[local._REQUEST], records[local._SAFETY]
    memory_max = os.sysconf('SC_PAGE_SIZE') * 128
    candidate = _candidate('run', retained, products, supervisor._digest(request['spark']))
    request.update(policy=manifest.REAL_POLICY, execution={
        'sources': retained['sources'], 'source_sha256': candidate['dataset']['source_sha256'],
        'inventory_sha256': candidate['dataset']['inventory_sha256'], 'approval_sha256': 'c' * 64,
        'memory_max': memory_max, 'london': '/zone/Europe/London',
    })
    safety.update(policy=manifest.REAL_POLICY, request_sha256=supervisor._digest(request))
    safety['manager']['MemoryMax'] = str(memory_max)
    safety['admission'][-1]['limit'] = memory_max
    if bad_request:
        request['execution']['approval_sha256'] = 'f' * 64
    records[manifest.VERIFIED] = candidate
    application.update(request_sha256=supervisor._digest(request), candidate_sha256=supervisor._digest(candidate))
    evidence = tmp_path / 'evidence' / execution._RUN
    scratch = tmp_path / 'evidence' / 'workload'
    evidence.mkdir(parents=True)
    scratch.mkdir()
    with supervisor._directory(evidence) as fd:
        for name, value in records.items():
            supervisor._write_record(fd, name, value)
    with supervisor._directory(scratch) as fd:
        supervisor._write_record(fd, 'application.json', application)
    monkeypatch.setattr(manifest, 'verify_retained', lambda *_: None)
    if bad_request:
        with pytest.raises(manifest.ExecutionError, match='binding differs'):
            local.accepted_record(tmp_path, 'run', evidence)
    else:
        accepted = local.accepted_record(tmp_path, 'run', evidence)
        manifest.validate(accepted, 'run', accepted=True)
        assert accepted['acceptance']['operational_safety']['policy'] == manifest.REAL_POLICY
        execution._publish(evidence, accepted)
        monkeypatch.setattr(workspace, 'authorize_campaign', lambda *args, **kwargs:
                            workspace.Campaign(tmp_path, 'run', 'run', 'real'))
        assert execution._select('run', 'run', supervisor._digest(accepted), profile='real')[2] == accepted


def test_visualization_uses_accepted_current_gold_and_trusted_manifest(tmp_path, monkeypatch):
    pinned = {'identity': {'delta_table_id': str(uuid4()), 'delta_version': 0}}
    sha = 'a' * 64
    spark = object()
    events = []

    @contextmanager
    def open_execution(instance, name, owner, digest, *, profile, roles):
        assert (instance, name, owner, digest, profile, roles) == (
            spark, 'real-example', 'real-example', sha, 'real', manifest.REAL_GOLD)
        events.append('open')
        yield {'products': dict.fromkeys(roles, pinned)}, dict.fromkeys(roles, object())
        events.append('verified')

    def extract(frames, output):
        assert set(frames) == set(manifest.REAL_GOLD)
        (output / 'plot.csv').write_text('value\n1\n', encoding='utf-8')
        events.append('extract')
        return {'plot': {'source_tables': ['weather_coverage']}}

    monkeypatch.setattr(execution, 'open_execution', open_execution)
    monkeypatch.setattr(visualization.datasets, 'extract', extract)
    definition = visualization.extract_execution(spark, 'real-example', sha, tmp_path)['plot']
    assert definition['gold'] == {'weather_coverage': pinned}
    assert definition['sha256'] == sha256(b'value\n1\n').hexdigest()
    assert events == ['open', 'extract', 'verified']
