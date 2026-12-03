"""Validate the retained H09.2 generation against one new supervised generation."""

from collections import Counter
from contextlib import ExitStack, contextmanager
from datetime import date
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
from shutil import copyfile
from time import monotonic
from types import SimpleNamespace
from uuid import uuid4

import pytest

from test_execution import _campaign
from tfm_lakehouse import execution_manifest as manifest
from tfm_lakehouse import execution_publication as execution
from tfm_lakehouse import resource_spark
from tfm_lakehouse import resource_supervisor as supervisor
from tfm_lakehouse import scalability_workspace as workspace
from tfm_lakehouse.ingestion import bronze as ingestion_bronze
from tfm_lakehouse.ingestion import historical_snapshot as bronze
from tfm_lakehouse.silver import historical_publication as history
from tfm_lakehouse.silver import silver_iqr_publication as iqr
from tfm_lakehouse.spark import spark_session


A_ID = 'h09-synthetic-1322e868fde849c79b8ffc07e960ed9b'
A_SHA = 'bbe7c7735c3ba288b296afe9143240d0ce74e9466d45e81cfb22a22d75c4e2f4'
B_CANDIDATE_ID = 'h09-synthetic-0b50cd7a23654e9cae2a4c5f3736da6a'
B_CANDIDATE_SHA = '064ca4e25628cb9c602217c16d2fa1a90ef2b6f64ffcdce5ce50e079fd3342a3'
OWNER = 'h09-test'
PROVENANCE_COLUMNS = ('_bronze_source_uri', '_bronze_snapshot_run_id', '_bronze_table_path')
PUBLICATION_AREAS = ('raw', 'lakehouse', *manifest.NAMESPACES.values(),
                     'contextual-capture-bindings', 'gold', 'evidence')
EXPECTED_COUNTS = {
    'bronze_electricity': 1, 'bronze_metadata': 16, 'bronze_weather': 1,
    'electrical': 16, 'contextual_capture': 16, 'contextual': 16,
    'weather_capture': 16, 'weather': 16, 'weather_observations': 16, 'weather_coverage': 256,
}
FAILURE_TEXT = {
    'bronze': 'H09.3 injected failure before writing Bronze metadata',
    'silver': 'H09.3 injected failure before sealing Silver electrical',
}

# The production launcher and child exchange the regular D46 ticket. Only
# the granted test payload installs a failure hook, in its own interpreter.
_FAILURE_BOOTSTRAP = """
import hashlib, runpy, sys
from pathlib import Path
from types import MappingProxyType
sys.path.insert(0, sys.argv.pop(1))
from tfm_lakehouse import resource_supervisor as supervisor

supervisor._BOOTSTRAP = sys.orig_argv[5]
registry = dict(supervisor._HANDLERS)
handler = supervisor._EXECUTION_HANDLER
parameters, original = registry[handler]

def payload(evidence_fd, config):
    from pyspark.sql import DataFrameWriter
    from tfm_lakehouse import execution_manifest as manifest
    from tfm_lakehouse.silver import silver_synthetic_publication as silver

    root = Path(config['root'])
    if config['campaign_id'] != EXPECTED_ID or config['run_id'] != 'h09-execution':
        raise RuntimeError('Unexpected test campaign')
    source = manifest.config_for(root)
    silver_root = root / 'silver-publications' / EXPECTED_ID
    electricity = source.table_path('electricity')
    bronze_target = source.table_path('metadata')
    silver_marker = silver_root / 'completed.json'

    def fail(commit, target, readback=None):
        log = commit / '_delta_log/00000000000000000000.json'
        with log.open('rb') as stream:
            digest = hashlib.file_digest(stream, 'sha256').hexdigest()
        supervisor._write_record(evidence_fd, 'injected-failure.json', {
            'point': POINT, 'execution_id': EXPECTED_ID, 'commit_path': str(log),
            'commit_sha256': digest, 'blocked_path': str(target), 'message': MESSAGE,
            'unpublished_readback': readback})
        raise RuntimeError(MESSAGE)

    if POINT == 'bronze':
        save = DataFrameWriter.save

        def fail_metadata(writer, path=None, *args, **kwargs):
            if path is not None and Path(path) == bronze_target:
                fail(electricity, bronze_target)
            return save(writer, path, *args, **kwargs)

        DataFrameWriter.save = fail_metadata
    else:
        write = silver._exclusive_json

        def fail_silver(path, value):
            if path == silver_marker:
                if value['status'] != 'passed' or value['delta_version'] != 0:
                    raise RuntimeError('Silver read-back had not reconciled')
                fail(silver_root / 'table', silver_marker, value)
            return write(path, value)

        silver._exclusive_json = fail_silver
    original(evidence_fd, config)

registry[handler] = (parameters, payload)
supervisor._HANDLERS = MappingProxyType(registry)
runpy.run_module(supervisor._CHILD_MODULE, run_name='__main__', alter_sys=True)
"""


def _record(directory, name, record):
    with (directory / (name + '.json')).open('x') as out:
        json.dump(record, out, sort_keys=True, indent=2)
        out.write('\n')


def _read(path):
    return json.loads(path.read_bytes())


def _sha(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def _inventory(root):
    paths = [root / 'owner.json']
    for subtree in PUBLICATION_AREAS:
        paths.extend(path for path in (root / subtree).rglob('*') if path.is_file())
    return {str(path.relative_to(root)): _sha(path) for path in sorted(paths)}


def _versions(root):
    config = manifest.config_for(root)
    return {
        name: sorted(int(path.stem) for path in (config.table_path(name) / '_delta_log').glob('[0-9]' * 20 + '.json'))
        for name in config.sources
    }


def _launch_failure(campaign, point, monkeypatch):
    namespace = ''.join(f'{key} = {value!r}\n' for key, value in {
        'EXPECTED_ID': campaign.campaign_id, 'POINT': point, 'MESSAGE': FAILURE_TEXT[point],
    }.items())
    with monkeypatch.context() as fault:
        fault.setattr(supervisor, '_BOOTSTRAP', namespace + _FAILURE_BOOTSTRAP)
        with pytest.raises(manifest.ExecutionError, match='Execution failed under supervision: workload_failure'):
            execution.launch_execution(campaign)


def _verify_failure(campaign, point):
    evidence = campaign.root / 'evidence' / 'h09-execution'
    failure = _read(evidence / 'failure.json')
    audit = failure['watchdog']
    assert failure['status'] == 'workload_failure' and failure['evidence_status'] == 'confirmed'
    assert audit['first_stop']['kind'] == 'workload'
    assert audit['payload_granted'] and not audit['outcome_received'] and audit['exit_code'] != 0
    assert audit['leader_reaped'] and audit['collection_complete'] and audit['unresolved_processes'] == []
    assert not failure['resources']['stops']
    shutdown = _read(evidence / 'spark-shutdown.json')
    assert shutdown['gateway_collected'] and shutdown['gateway_exit_code'] == 0
    assert not shutdown['interrupted']
    _assert_failure_exception(point, shutdown['error_type'], shutdown['error'])
    injected = _read(evidence / 'injected-failure.json')
    assert injected['point'] == point and injected['execution_id'] == campaign.campaign_id
    assert _sha(Path(injected['commit_path'])) == injected['commit_sha256']
    assert not Path(injected['blocked_path']).exists()
    for name in ('completed.json', manifest.VERIFIED, manifest.PROOF, manifest.ACCEPTED, 'acceptance-staging'):
        assert not (evidence / name).exists(), name

    config = manifest.config_for(campaign.root)
    report_path, = (config.namespace / '_runs').glob('*.json')
    bronze_report = _read(report_path)
    bronze_status = {table['name']: table['status'] for table in bronze_report['tables']}
    if point == 'bronze':
        assert bronze_report['error_type'] == 'RuntimeError' and bronze_report['error'] == FAILURE_TEXT[point]
        assert bronze_report['status'] == 'failed' and bronze_status == {
            'electricity': 'verified', 'metadata': 'validated', 'weather': 'validated'}
        assert _versions(campaign.root) == {'electricity': [0], 'metadata': [], 'weather': []}
    else:
        assert bronze_report['status'] == 'passed' and set(bronze_status.values()) == {'verified'}
        assert _versions(campaign.root) == {name: [0] for name in config.sources}
    expected_commits = 1 if point == 'bronze' else 4
    commits = sorted(str(path.relative_to(campaign.root))
                     for path in campaign.root.glob('**/_delta_log/[0-9]*.json'))
    assert len(commits) == expected_commits

    with pytest.raises(manifest.ExecutionError, match='Invalid or unavailable execution record manifest.json'):
        execution._select(campaign.campaign_id, OWNER, '0' * 64)
    return {
        'execution_id': campaign.campaign_id, 'evidence_path': str(evidence), 'status': failure['status'],
        'injection': injected, 'watchdog': audit, 'spark_shutdown': shutdown, 'commits': commits,
        'bronze_table_status': bronze_status, 'accepted_manifest_present': False,
    }


def _assert_failure_exception(point, error_type, error):
    if point == 'bronze':
        assert error_type == 'IngestionError' and FAILURE_TEXT[point] in error
    else:
        assert error_type == 'RuntimeError' and error == FAILURE_TEXT[point]


def test_h0933_bronze_failure_verifier_accepts_production_wrapper(tmp_path, monkeypatch):
    config = manifest.config_for(tmp_path)
    primary = RuntimeError(FAILURE_TEXT['bronze'])
    spark = SimpleNamespace(conf=SimpleNamespace(get=lambda _: 'true', set=lambda *args: None))

    def inject(*args):
        raise primary

    monkeypatch.setattr(ingestion_bronze, 'inspect_source', inject)
    with pytest.raises(ingestion_bronze.IngestionError) as caught:
        ingestion_bronze._run_locked(spark, config, tmp_path)
    assert caught.value.__cause__ is primary
    _assert_failure_exception('bronze', type(caught.value).__name__, str(caught.value))
    report_path, = tmp_path.glob('*.json')
    report = _read(report_path)
    assert (report['status'], report['error_type'], report['error']) == ('failed', 'RuntimeError', str(primary))
    with pytest.raises(AssertionError):
        _assert_failure_exception('bronze', type(primary).__name__, str(primary))


def _logical_value(value):
    # Every field in the retained profile has a scalar type. Reject new types
    # explicitly so a string representation cannot hide incompatible values.
    if value is None or type(value) in (str, bool, int):
        return value
    if type(value) is float:
        return ['double', '0x0.0p+0' if value == 0 else value.hex()]
    if isinstance(value, Decimal):
        return ['decimal', format(value.copy_abs() if value == 0 else value, 'f')]
    if type(value) is date:
        return ['date', value.isoformat()]
    raise TypeError(f'Unsupported H09 comparison value type: {type(value)}')


def _measure_generation(root, selected, frames):
    config = manifest.config_for(root)
    selected_bronze = selected['history']['identity']['bronze']
    content, schemas, checks = {}, {}, {}
    assert set(frames) == set(EXPECTED_COUNTS)
    for name, frame in sorted(frames.items()):
        fields = tuple(field for field in PROVENANCE_COLUMNS if field in frame.columns)
        source = name.removeprefix('bronze_') if name.startswith('bronze_') else 'electricity'
        provenance = {
            '_bronze_source_uri': config.sources[source].as_uri(),
            '_bronze_snapshot_run_id': selected_bronze['publication_id'],
            '_bronze_table_path': selected_bronze['tables'][source]['table_path'],
        }
        rows = frame.collect()
        assert len(rows) == EXPECTED_COUNTS[name] == selected['products'][name]['identity']['output_rows']
        assert all(row[field] == provenance[field] for row in rows for field in fields)
        logical = [column for column in frame.columns if column not in fields]
        content[name] = Counter(json.dumps([_logical_value(row[column]) for column in logical],
                                           separators=(',', ':'), allow_nan=False) for row in rows)
        schemas[name] = frame.schema.jsonValue()
        checks[name] = {'rows': len(rows), 'schema_sha256': bronze.identity_sha256(schemas[name]),
                        'logical_multiset_sha256': bronze.identity_sha256(dict(content[name])),
                        'distinct_logical_rows': len(content[name]),
                        'duplicate_rows': len(rows) - len(content[name]),
                        'null_counts': {column: sum(row[column] is None for row in rows) for column in logical},
                        'verified_generation_fields': list(fields)}
    return content, schemas, checks


def _read_generation(spark, root, digest, expected):
    with execution.open_execution(spark, root.name, OWNER, digest) as (selected, frames):
        assert selected == expected
        return _measure_generation(root, selected, frames)


def _candidate(root):
    evidence = root / 'evidence' / 'h09-execution'
    record, digest = manifest.read_record(evidence / manifest.VERIFIED)
    failure, failure_sha = manifest.read_record(evidence / 'failure.json')
    assert digest == B_CANDIDATE_SHA and root.name == B_CANDIDATE_ID
    assert failure['status'] == 'monitoring_failure' and failure['evidence_status'] == 'confirmed'
    assert _sha(evidence / 'watchdog.json') == failure_sha
    assert all(not (evidence / marker).exists() for marker in ('completed.json', 'accepted', 'acceptance-staging'))
    with supervisor._directory(evidence) as fd:
        assert execution.verify_result(fd, failure) == {'execution_id': root.name, 'verified_sha256': digest}
    return record


def _read_candidate(spark, root, expected):
    assert _candidate(root) == expected
    pinned = expected['history']
    config = manifest.config_for(root)
    with ExitStack() as locks:
        _, weather = locks.enter_context(history.open_historical_synthetic_publication(
            spark, config, root, pinned['identity'], pinned['sha256']))
        sources = locks.enter_context(bronze.open_historical_bronze(spark, config, pinned['identity']['bronze']))
        frames = {f'bronze_{name}': frame for name, frame in sources.items()}
        frames['weather'] = weather
        frames.update({role: execution._frame(spark, root, root.name, role, product)
                       for role, product in expected['products'].items() if role not in frames})
        measured = _measure_generation(root, expected, frames)
        assert _candidate(root) == expected
    return measured


def _all_versions(root):
    tables = {}
    for log in sorted(root.glob('**/_delta_log/[0-9]*.json')):
        if len(log.stem) == 20 and log.stem.isdecimal():
            key = str(log.parent.parent.relative_to(root))
            tables.setdefault(key, []).append(int(log.stem))
    return tables


def _h0933_paths():
    output = os.environ.get('H0933_EVIDENCE')
    jars = os.environ.get('H092_OFFLINE_JARS')
    if not output or not jars:
        pytest.skip('Specify H0933_EVIDENCE and H092_OFFLINE_JARS for the retained-generation test')
    return Path(output), Path(jars)


def _spark_profile(root, terminal_marker):
    profile = _read(root / 'evidence' / 'h09-execution' / terminal_marker)['configuration']['spark']
    paths = {'event_log': root / 'evidence' / 'h09-execution' / 'spark-events',
             'spark_local': root / 'spark-local', 'temporary': root / 'temp'}
    assert {name: profile[name] for name in paths} == {name: str(path) for name, path in paths.items()}
    return {name: value for name, value in profile.items() if name not in paths}


@contextmanager
def _isolated_reader(reader, event_log):
    gateway = primary = None
    try:
        with spark_session('h0933-recovery-read', campaign=reader, event_log=event_log) as spark:
            gateway = spark.sparkContext._gateway.proc
            spark.conf.set('spark.sql.session.timeZone', 'UTC')
            yield spark, gateway.pid
    except BaseException as exc:
        primary = exc
        raise
    finally:
        if gateway is not None:
            cleanup = resource_spark._close_gateway(gateway, primary)
            if primary is None:
                if cleanup is not None:
                    raise cleanup
                assert gateway.returncode == 0


@pytest.mark.integration
def test_h0933_reconciles_candidate_and_repeats_accepted_history():
    output, jars = _h0933_paths()
    root_a, _, a = execution._select(A_ID, OWNER, A_SHA)
    root_b = workspace.authorize_campaign(B_CANDIDATE_ID, OWNER).root
    b = _candidate(root_b)
    assert a['dataset'] == b['dataset']
    assert (a['environment']['timezone_resources_sha256'] == b['environment']['timezone_resources_sha256'])
    profile = _spark_profile(root_a, 'completed.json')
    assert profile == _spark_profile(root_b, 'failure.json')
    assert {name: _sha(jars / name) for name in workspace.CAMPAIGN_JARS} == profile['jars_sha256']
    assert root_a != root_b and A_SHA != B_CANDIDATE_SHA
    assert {p['identity']['delta_table_id'] for p in a['products'].values()}.isdisjoint(
        p['identity']['delta_table_id'] for p in b['products'].values())
    before_a, before_b = _inventory(root_a), _inventory(root_b)
    versions = {root.name: _all_versions(root) for root in (root_a, root_b)}
    assert _versions(root_a) == {name: [0, 1] for name in manifest.SOURCES}
    assert _versions(root_b) == {name: [0] for name in manifest.SOURCES}
    before = {root_a.name: before_a, root_b.name: before_b}
    _record(output, 'retained-before', {'inventories': before, 'versions': versions})
    reader = workspace.reserve_campaign('h0933-read-' + uuid4().hex, OWNER)
    libraries = reader.root / 'ivy' / 'jars'
    libraries.mkdir()
    for name in workspace.CAMPAIGN_JARS:
        copyfile(jars / name, libraries / name)
    event_log = reader.root / 'evidence' / 'h0933' / 'spark-events'
    event_log.mkdir(parents=True)
    _record(output, 'reader', {'campaign_id': reader.campaign_id, 'root': str(reader.root)})
    started = monotonic()
    with _isolated_reader(reader, event_log) as (spark, pid):
        for label in ('before', 'after'):
            with pytest.raises(manifest.ExecutionError, match='Invalid or unavailable execution record manifest.json'):
                with execution.open_execution(spark, root_b.name, OWNER, B_CANDIDATE_SHA):
                    pytest.fail(f'Accepted selector admitted candidate {label} comparison')
            if label == 'before':
                left = _read_generation(spark, root_a, A_SHA, a)
                right = _read_candidate(spark, root_b, b)
                repeated = _read_generation(spark, root_a, A_SHA, a)
        app_id = spark.sparkContext.applicationId
    comparison = {}
    for role, products in a['products'].items():
        target = b['products'][role]
        comparison[role] = {
            'a_binding': products, 'candidate_b_binding': target,
            'same_contract_and_reconciliation': products['contracts'] == target['contracts']
            and products['reconciliation']['check'] == target['reconciliation']['check'],
            'same_schema': left[1][role] == right[1][role],
            'a_minus_b': sum((left[0][role] - right[0][role]).values()),
            'b_minus_a': sum((right[0][role] - left[0][role]).values()),
            'a': left[2][role], 'candidate_b': right[2][role], 'repeated_a': repeated[2][role],
        }
    after = {root.name: _inventory(root) for root in (root_a, root_b)}
    after_versions = {root.name: _all_versions(root) for root in (root_a, root_b)}
    _record(output, 'recovery', {
        'seconds': monotonic() - started, 'spark_app_id': app_id, 'gateway_pid': pid, 'gateway_exit_code': 0,
        'reads_in_order': [{'execution_id': root.name, 'sha256': digest, 'status': status} for root, digest, status in
                           ((root_a, A_SHA, 'accepted'), (root_b, B_CANDIDATE_SHA, 'verified'),
                            (root_a, A_SHA, 'accepted'))],
        'source_sha256': a['dataset']['source_sha256'], 'comparison': comparison,
        'spark_profile_without_generation_paths': profile,
        'accepted_selector_rejected_candidate_twice': True, 'same_materialized_a': left == repeated,
        'artifacts_unchanged': before == after, 'artifact_counts': {name: len(items) for name, items in after.items()},
        'versions_after_reads': after_versions,
    })
    assert before == after and versions == after_versions and left == repeated
    for result in comparison.values():
        assert result['same_contract_and_reconciliation'] and result['same_schema']
        assert not result['a_minus_b'] and not result['b_minus_a']


def _partial_commits(root, paths, point, injection):
    commits = {}
    for relative in paths:
        log = root / relative
        table = log.parent.parent
        actions = [json.loads(line) for line in log.read_bytes().splitlines()]
        metadata, = [action['metaData'] for action in actions if 'metaData' in action]
        info, = [action['commitInfo'] for action in actions if 'commitInfo' in action]
        files = {action['add']['path']: _sha(table / action['add']['path']) for action in actions if 'add' in action}
        assert files and log.stem == '0' * 20
        commits[str(table.relative_to(root))] = {
            'version': 0, 'delta_table_id': metadata['id'], 'commit_sha256': _sha(log),
            'schema_sha256': bronze.identity_sha256(json.loads(metadata['schemaString'])),
            'user_metadata': json.loads(info['userMetadata']), 'parquet_sha256': files,
        }
    if point == 'silver':
        table = Path(injection['commit_path']).parent.parent
        committed = commits[str(table.relative_to(root))]
        readback = injection['unpublished_readback']
        intent = _read(table.parent / 'intent.json')
        assert iqr._commit_info(Path(injection['commit_path']).read_bytes(), intent)[0] == committed['delta_table_id']
        assert readback['status'] == 'passed' and readback['output_rows'] == 16
        assert readback['delta_version'] == committed['version'] and readback['delta_table_id'] == committed['delta_table_id']
        assert bronze.identity_sha256(readback['schema']) == committed['schema_sha256']
        config = manifest.config_for(root)
        source, report = bronze._inspect(config, intent['source_run_id'], intent['manifest_sha256'])
        assert source['manifest_sha256'] == intent['manifest_sha256']
        assert {item['name'] for item in report['tables']} == set(manifest.SOURCES)
    return commits


@pytest.mark.integration
@pytest.mark.parametrize('point', ['bronze', 'silver'])
def test_h0933_controlled_partial_commit(monkeypatch, point):
    output, jars = _h0933_paths()
    root_a, _, accepted = execution._select(A_ID, OWNER, A_SHA)
    before_a = _inventory(root_a)
    campaign, config = _campaign(jars)
    hashes = {name: _sha(path) for name, path in config.sources.items()}
    before_versions = _all_versions(campaign.root)
    assert hashes == accepted['dataset']['source_sha256'] and not before_versions
    _record(output, f'attempt-{point}', {'execution_id': campaign.campaign_id, 'root': str(campaign.root),
                                         'input_sha256': hashes, 'versions_before_failure': before_versions})
    started = monotonic()
    _launch_failure(campaign, point, monkeypatch)
    result = _verify_failure(campaign, point)
    result.update(seconds=monotonic() - started, input_sha256=hashes,
                  versions_after_failure=_all_versions(campaign.root),
                  partial_identities=_partial_commits(campaign.root, result['commits'], point, result['injection']))
    result['input_preserved'] = hashes == {name: _sha(path) for name, path in config.sources.items()}
    result['a_unchanged'] = execution._select(A_ID, OWNER, A_SHA)[2] == accepted and _inventory(root_a) == before_a
    _record(output, f'failure-{point}', result)
    assert result['input_preserved'] and result['a_unchanged']


@pytest.mark.integration
def test_h093_recovers_previous_generation_after_supervised_partial_failures(monkeypatch):
    jars = os.environ.get('H092_OFFLINE_JARS')
    report_path = os.environ.get('H093_EVIDENCE')
    if not jars or not report_path:
        pytest.skip('Specify H093_EVIDENCE and H092_OFFLINE_JARS for the retained-generation test')
    output = Path(report_path)
    retained = Path(os.environ['H093_RETAINED']) if 'H093_RETAINED' in os.environ else None
    root_a, _, a = execution._select(A_ID, OWNER, A_SHA)
    assert _versions(root_a) == {name: [0, 1] for name in manifest.SOURCES}
    before_a = _inventory(root_a)
    if retained is not None:
        assert _read(retained / 'preserved-a-before.json') == before_a
    _record(output, 'preserved-a-before', before_a)

    if retained is None:
        generation_b, config_b = _campaign(Path(jars))
        assert {name: _sha(path) for name, path in config_b.sources.items()} == a['dataset']['source_sha256']
        launch = {'execution_id': generation_b.campaign_id, 'root': str(generation_b.root)}
        _record(output, 'generation-b', launch)
        started = monotonic()
        digest_b = execution.launch_execution(generation_b)
        launch_seconds = monotonic() - started
    else:
        launch = _read(retained / 'generation-b.json')
        archived_b = _read(retained / 'accepted-b.json')
        digest_b = archived_b['manifest_sha256']
        launch_seconds = archived_b['launch_and_selection_seconds']
        _record(output, 'generation-b', launch)
    root_b, _, b = execution._select(launch['execution_id'], OWNER, digest_b)
    assert root_a != root_b and A_SHA != digest_b and a['dataset'] == b['dataset']
    assert a['environment']['timezone_resources_sha256'] == b['environment']['timezone_resources_sha256']
    assert set(a['products']) == set(b['products']) == set(EXPECTED_COUNTS)
    assert {p['identity']['delta_table_id'] for p in a['products'].values()}.isdisjoint(
        p['identity']['delta_table_id'] for p in b['products'].values())
    for name in EXPECTED_COUNTS:
        left, right = a['products'][name], b['products'][name]
        assert left['contracts'] == right['contracts']
        assert left['reconciliation']['check'] == right['reconciliation']['check']
    before_b = _inventory(root_b)
    if retained is not None and (retained / 'preserved-b-before.json').is_file():
        assert _read(retained / 'preserved-b-before.json') == before_b
    _record(output, 'preserved-b-before', before_b)
    _record(output, 'accepted-b', {'manifest_sha256': digest_b, 'products': b['products'],
                                  'launch_and_selection_seconds': launch_seconds})

    for point in FAILURE_TEXT:
        archived = retained / f'attempt-{point}.json' if retained is not None else None
        reuse = archived is not None and archived.is_file()
        if reuse:
            failed = workspace.authorize_campaign(_read(archived)['execution_id'], OWNER)
        else:
            failed, _ = _campaign(Path(jars))
        _record(output, f'attempt-{point}', {'execution_id': failed.campaign_id, 'root': str(failed.root)})
        if not reuse:
            _launch_failure(failed, point, monkeypatch)
        _record(output, f'failure-{point}', _verify_failure(failed, point))

    # Use a separate Spark workspace. Both accepted generation roots remain read-only.
    reader = workspace.reserve_campaign('h093-read-' + uuid4().hex, OWNER)
    jars_dir = reader.root / 'ivy' / 'jars'
    jars_dir.mkdir()
    for name in workspace.CAMPAIGN_JARS:
        copyfile(Path(jars) / name, jars_dir / name)
    started = monotonic()
    with spark_session('h093-recovery-read', campaign=reader) as spark:
        spark.conf.set('spark.sql.session.timeZone', 'UTC')
        left = _read_generation(spark, root_a, A_SHA, a)
        right = _read_generation(spark, root_b, digest_b, b)
        repeated = _read_generation(spark, root_a, A_SHA, a)
        assert left == right == repeated
    assert before_a == _inventory(root_a) and before_b == _inventory(root_b)
    assert _versions(root_a) == {name: [0, 1] for name in manifest.SOURCES}
    assert _versions(root_b) == {name: [0] for name in manifest.SOURCES}
    _record(output, 'recovery', {
        'read_seconds': monotonic() - started, 'read_workspace': str(reader.root),
        'reads_in_order': [{'execution_id': root.name, 'manifest_sha256': digest}
                           for root, digest in ((root_a, A_SHA), (root_b, digest_b), (root_a, A_SHA))],
        'identical_logical_multisets': left[2], 'a_b_publication_bytes_unchanged': True,
        'preserved_artifact_counts': {A_ID: len(before_a), root_b.name: len(before_b)},
        'versions_after_reads': {A_ID: _versions(root_a), root_b.name: _versions(root_b)},
    })
