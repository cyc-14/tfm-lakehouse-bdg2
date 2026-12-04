"""Verify protected acceptance without starting Spark or system administration."""

import copy
from contextlib import nullcontext
from io import BytesIO
from types import SimpleNamespace

import pytest

from test_execution import _manifest
from tfm_lakehouse import execution_manifest as manifest
from tfm_lakehouse import execution_publication as execution
from tfm_lakehouse import protected_execution_policy as policy
from tfm_lakehouse import protected_execution_proof as proof
from tfm_lakehouse import protected_execution_systemd as managed
from tfm_lakehouse import resource_supervisor as supervisor
from tfm_lakehouse import scalability_workspace as workspace


@pytest.fixture
def retained(tmp_path):
    root = tmp_path / 'run'
    evidence = root / 'evidence' / execution._RUN
    evidence.mkdir(parents=True)
    candidate = _manifest()
    candidate.pop('supervision')
    candidate['status'] = 'verified'
    spark = {'master': 'local[2]'}
    candidate['environment']['spark_profile_sha256'] = supervisor._digest(spark)
    token = '1' * 32
    unit, slice_name = f'tfm-execution-{token}.service', f'system-tfmexecution{token}.slice'
    request = {
        'contract_version': 1, 'coordinator_uid': 1000, 'uid': 12000,
        'label': f'Protected synthetic execution {token}', 'unit': unit, 'slice': slice_name,
        'cgroup': f'/system.slice/{slice_name}/{unit}',
        'configuration': {'campaign_id': 'run', 'owner_id': 'author', 'root': str(root),
                          'handler': supervisor._EXECUTION_HANDLER, 'spark': spark,
                          'execution': {'profile': manifest.PROFILE,
                                        'source_sha256': candidate['dataset']['source_sha256']}},
    }
    identity = {key: request[key] for key in ('unit', 'slice', 'cgroup', 'uid')}
    identity.update(pid=17, start_ticks=99, mount_namespace=90, tmp_device=11, tmp_filesystem=12,
                    invocation_id='2' * 32, slice_invocation_id='3' * 32)
    release = {'identity': {**identity, 'request_sha256': supervisor._digest(request),
                            'control_protection_verified': True},
               'start_ticks': 99, 'slice': [2, 10], 'workload': [2, 11],
               'memory_max': policy.MEMORY_MAX, 'swap_max': 0,
               'released_ns': 15, 'slice_invocation_id': identity['slice_invocation_id']}
    app = {'contract_version': 1, 'execution_id': 'run', 'request_sha256': supervisor._digest(request),
           'invocation_id': identity['invocation_id'], 'candidate_sha256': supervisor._digest(candidate),
           'gateway_exit_code': 0}
    account = {'identity': [2, 10], 'cgroup_events': {'populated': 0}, 'pids_current': 0,
               'memory_max': policy.MEMORY_MAX, 'swap_max': 0, 'swap_current': 0,
               'memory_current': 0, 'memory_peak': 0,
               'memory_events': dict.fromkeys(policy.MEMORY_EVENTS, 0),
               'swap_events': dict.fromkeys(policy.SWAP_EVENTS, 0)}
    scopes = [{'scope': 'host', 'limit': 16 * policy.GIB, 'used': policy.GIB},
              {'scope': '/system.slice', 'limit': None, 'used': 40},
              {'scope': f'/system.slice/{slice_name}', 'limit': None, 'used': 0},
              {'scope': 'workload', 'limit': policy.MEMORY_MAX, 'used': 0}]
    storage = vars(policy.Storage(0, 40 * policy.GIB, 0, 4 * policy.GIB))
    safety = {'identity': identity, 'admission': scopes,
              'baseline': account, 'terminal': {**copy.deepcopy(account), 'memory_peak': 100},
              'isolation': {'verified': True, 'empty': True, 'manager_exit': 0,
                            'units_removed': True, 'bridge_removed': True},
              'timing': {'start_ns': 10, 'campaign_start_ns': 5, 'end_ns': 50, 'released_ns': 15},
              'exit': {'InvocationID': identity['invocation_id'], 'Result': 'success', 'ExecMainPID': '17',
                       'ExecMainCode': '1', 'ExecMainStatus': '0', 'MainPID': '0', 'SubState': 'exited'},
              'storage': [{'monotonic_ns': 20, **storage}, {'monotonic_ns': 50, **storage}],
              'observations': [{'monotonic_ns': 30, 'scopes': scopes, 'warning': False}],
              'rss': [85]}
    return root, evidence, request, release, candidate, app, safety


def _record(retained):
    root, _, *bindings = retained
    return proof.make_record(root, *bindings)


def _write(evidence, records):
    with supervisor._directory(evidence) as fd:
        for name, value in records.items():
            supervisor._write_record(fd, name, value)


@pytest.mark.unit
@pytest.mark.parametrize('rss', ([85], []))
def test_accepts_with_available_or_missing_auxiliary_metrics(retained, monkeypatch, rss):
    root, evidence, request, release, candidate, _, safety = retained
    safety['rss'] = rss
    record = _record(retained)
    _write(evidence, {'protected-request.json': request, 'release.json': release,
                      manifest.VERIFIED: candidate, proof.RECORD: record})
    checked = []
    monkeypatch.setattr(manifest, 'verify_retained', lambda *args: checked.append(args))
    accepted = proof.accepted_record(root, 'run', evidence)
    manifest.validate(accepted, 'run', accepted=True)
    assert checked == [(root, 'run', candidate)]
    metric = accepted['acceptance']['metric_validity']['sampled_process_rss']
    assert metric['status'] == ('partial' if rss else 'unavailable')
    assert not metric['eligible']
    assert accepted['acceptance']['metric_validity']['charged_memory_peak']['eligible']
    execution._publish(evidence, accepted)
    monkeypatch.setattr(workspace, 'authorize_campaign', lambda *_: workspace.Campaign(root, 'run', 'author'))
    assert execution._select('run', 'author', supervisor._digest(accepted))[2] == accepted
    with pytest.raises(manifest.ExecutionError, match='SHA-256 differs'):
        execution._select('run', 'author', 'f' * 64)


@pytest.mark.unit
@pytest.mark.parametrize('defect', (
    'missing_containment', 'missing_terminal', 'invocation', 'unit', 'migration',
    'resource_limit', 'oom_zero_exit', 'incomplete_cleanup', 'application_failure',
    'alien_application', 'effective_memory', 'storage', 'late_initial_sample',
))
def test_safety_and_application_fail_closed(retained, defect):
    _, _, _, release, _, app, safety = retained
    if defect == 'missing_containment':
        safety['identity'].pop('cgroup')
    elif defect == 'missing_terminal':
        safety['terminal'].pop('memory_peak')
    elif defect == 'invocation':
        safety['identity']['invocation_id'] = '3' * 32
    elif defect == 'unit':
        safety['identity']['unit'] = 'different.service'
    elif defect == 'migration':
        release['identity']['control_protection_verified'] = False
    elif defect == 'resource_limit':
        safety['terminal']['memory_events']['max'] = 1
    elif defect == 'oom_zero_exit':
        safety['terminal']['memory_events']['oom_kill'] = 1
        assert safety['isolation']['manager_exit'] == 0
    elif defect == 'incomplete_cleanup':
        safety['terminal']['cgroup_events']['populated'] = 1
    elif defect == 'application_failure':
        app['gateway_exit_code'] = 15
    elif defect == 'alien_application':
        app['execution_id'] = 'other'
    elif defect == 'effective_memory':
        safety['terminal']['memory_peak'] = 4 * policy.GIB
    elif defect == 'late_initial_sample':
        safety['timing']['end_ns'] = 3 * 10**9
        safety['storage'][-1]['monotonic_ns'] = 3 * 10**9
        safety['observations'][0]['monotonic_ns'] = 3 * 10**9
    else:
        safety['storage'][-1]['tmp_free_bytes'] = 2 * policy.GIB
    with pytest.raises((supervisor.SupervisorError, KeyError)):
        _record(retained)


@pytest.mark.unit
@pytest.mark.parametrize('defect', ('missing_product', 'altered_dependency', 'old_failure'))
def test_candidate_and_retained_records_fail_closed(retained, defect, monkeypatch):
    root, evidence, request, release, candidate, app, _ = retained
    if defect == 'missing_product':
        candidate['products'].pop('weather')
    if defect == 'altered_dependency':
        candidate['products']['weather_coverage']['dependencies'] = {}
    app['candidate_sha256'] = supervisor._digest(candidate)
    _write(evidence, {'protected-request.json': request, 'release.json': release,
                      manifest.VERIFIED: candidate, proof.RECORD: _record(retained)})
    if defect == 'old_failure':
        _write(evidence, {'failure.json': {'status': 'monitoring_failure'}})
    monkeypatch.setattr(manifest, 'verify_retained', lambda *_: pytest.fail('must reject before reading data'))
    with pytest.raises(manifest.ExecutionError):
        proof.accepted_record(root, 'run', evidence)


@pytest.mark.unit
def test_managed_commands_are_scoped_and_exclude_coordinator_writes(retained, monkeypatch, tmp_path):
    root, evidence, request, *_ = retained
    monkeypatch.setattr(managed.supervisor, '_interpreter', lambda: '/usr/bin/python3')
    bridge = tmp_path / 'bridge'
    args = managed._service_command(request, bridge, evidence / 'protected-request.json', 12000, 42)
    assert '--wait' in args and '--pipe' in args and 'RuntimeMaxSec=42s' in args
    assert 'Delegate=no' in args and 'MemoryMax=5368709120' in args and 'MemorySwapMax=0' in args
    assert 'ProtectHome=tmpfs' in args and 'NoNewPrivileges=yes' in args
    ro = next(arg for arg in args if arg.startswith('BindReadOnlyPaths='))
    rw = next(arg for arg in args if arg.startswith('BindPaths='))
    assert f'{bridge}:{root}' in ro
    assert 'evidence/workload' in rw and 'h09-execution' not in rw
    assert f'{root}/raw' not in rw
    assert managed._slice_command(request['slice'], request['label'])[-1] == '0'


@pytest.mark.unit
def test_admission_checks_every_finite_scope(retained):
    *_, safety = retained
    baseline = safety['admission']
    assert not policy.check_memory(baseline, admission=True)
    bounded_ancestor = {'scope': '/system.slice', 'limit': 8 * policy.GIB, 'used': policy.GIB}
    with pytest.raises(supervisor.SupervisorError, match='/system.slice'):
        policy.check_memory([baseline[0], bounded_ancestor, baseline[-1]], admission=True)


@pytest.mark.unit
def test_fresh_campaign_managed_preparation_and_cleanup(retained, tmp_path, monkeypatch):
    root, evidence, request, _, _, _, safety = retained
    for folder in workspace._LAYOUT:
        (root / folder).mkdir(exist_ok=True)
    campaign = workspace.Campaign(root, root.name, 'author')
    controls = tmp_path / 'cgroup'
    controls.mkdir()
    monkeypatch.setattr(managed, '_GROUP_ROOT', controls)
    monkeypatch.setattr(managed.pwd, 'getpwnam', lambda _: SimpleNamespace(
        pw_name='dedicated', pw_uid=12000, pw_gid=12000, pw_shell='/usr/sbin/nologin'))
    monkeypatch.setattr(managed.os, 'getgrouplist', lambda *_: [12000])
    monkeypatch.setattr(managed.os, 'geteuid', lambda: 1000)
    monkeypatch.setattr(managed, '_mapped_view', lambda *_: nullcontext(tmp_path / 'view'))
    monkeypatch.setattr(managed.linux, 'campaign_directory', lambda *_: nullcontext(None))
    monkeypatch.setattr(managed.sampling, '_campaign_clock', lambda *_args, **_kwargs: 0)
    monkeypatch.setattr(managed.time, 'monotonic_ns', lambda: 10)
    monkeypatch.setattr(managed.sampling, 'bounded_evidence', lambda *_: {})
    monkeypatch.setattr(managed, '_scopes', lambda *_: safety['admission'])
    commands = []
    removed = []

    def show(unit):
        state = {'Id': unit, 'LoadState': 'not-found', 'ActiveState': 'inactive', 'SubState': 'dead',
                 'Transient': 'no', **dict.fromkeys(
                     ('FragmentPath', 'SourcePath', 'DropInPaths', 'Job', 'InvocationID', 'ControlGroup'), '')}
        if commands and unit.endswith('.slice') and unit not in removed:
            state.update(Transient='yes', InvocationID='b' * 32)
            state['Description'] = next(item for item in commands[0] if item.startswith('Protected synthetic execution'))
            state['ControlGroup'] = f'/system.slice/{unit}'
        return state

    def system_call(args):
        commands.append(args)
        name = next(arg for arg in args if arg.endswith('.slice'))
        (controls / 'system.slice' / name).mkdir(parents=True)

    monkeypatch.setattr(managed, '_show', show)
    monkeypatch.setattr(managed, '_call', system_call)
    monkeypatch.setattr(managed, '_account', lambda _: copy.deepcopy(safety['baseline']))
    monkeypatch.setattr(managed, '_check_domain', lambda *_: None)
    monkeypatch.setattr(managed.supervisor, '_interpreter', lambda: '/usr/bin/python3')
    monkeypatch.setattr(managed.subprocess, 'Popen', lambda *_args, **_kwargs:
                        SimpleNamespace(stdin=BytesIO(), wait=lambda *, timeout: 0))
    def cleanup(unit, _label, path, **_kwargs):
        removed.append(unit)
        if path.exists():
            path.rmdir()

    monkeypatch.setattr(managed, '_cleanup', cleanup)
    def collect(actual, *_):
        assert set(actual['mounts']) == {str(root), *(str(root / name) for name in workspace.PROTECTED_OUTPUTS)}
        assert all((root / name).is_dir() for name in workspace.PROTECTED_OUTPUTS)
        return copy.deepcopy(safety)

    monkeypatch.setattr(managed, '_collect', collect)
    actual, closed = managed.run(campaign, evidence, request['configuration'], 'dedicated')
    assert removed == [actual['unit'], actual['slice']]
    assert closed['isolation']['bridge_removed'] is True
    assert closed['isolation']['units_removed'] is True


@pytest.mark.unit
def test_cleanup_still_checks_both_units_after_channel_and_stop_errors(retained, tmp_path, monkeypatch):
    _, _, request, *_ = retained
    checked = []
    stopped = []
    reaped = []

    def broken_pipe():
        raise OSError('channel failed')

    def stop(name, *_args, **_kwargs):
        stopped.append(name)
        if name == request['unit']:
            raise supervisor.SupervisorError('workload stop failed')

    def show(name):
        checked.append(name)
        return {'Id': name, 'LoadState': 'not-found', 'ActiveState': 'inactive', 'SubState': 'dead',
                'Transient': 'no', **dict.fromkeys(
                    ('FragmentPath', 'SourcePath', 'DropInPaths', 'Job', 'InvocationID', 'ControlGroup'), '')}

    process = SimpleNamespace(stdin=SimpleNamespace(close=broken_pipe),
                              wait=lambda *, timeout: reaped.append(timeout))
    monkeypatch.setattr(managed, '_cleanup', stop)
    monkeypatch.setattr(managed, '_show', show)
    with pytest.raises(RuntimeError, match='original failure') as failure:
        try:
            raise RuntimeError('original failure')
        finally:
            managed._finish(request, process, True, (tmp_path / 'workload', tmp_path / 'slice'), {})
    assert stopped == checked == [request['unit'], request['slice']]
    assert reaped
    assert any('workload stop failed' in note for note in failure.value.__notes__)


@pytest.mark.unit
@pytest.mark.parametrize('exited', (True, False))
def test_leaf_removal_requires_manager_exit_and_retained_slice(retained, tmp_path, monkeypatch, exited):
    _, _, request, *_, safety = retained
    active = {'ActiveState': 'active', 'SubState': 'running'}
    terminal = {'ActiveState': 'active', 'SubState': 'exited'} if exited else active
    monkeypatch.setattr(managed, '_show', lambda *_args, **_kwargs: next(states))
    monkeypatch.setattr(managed, '_account', lambda _: safety['terminal'])
    monkeypatch.setattr(managed, '_scopes', lambda *_: safety['admission'])
    states = iter((active, terminal))
    args = (request, tmp_path / 'pruned', [2, 11], tmp_path)
    if exited:
        assert managed._observe_execution(*args) == (terminal, safety['terminal'], safety['admission'])
    else:
        with pytest.raises(supervisor.SupervisorError, match='disappeared'):
            managed._observe_execution(*args)
