"""Focused local-launch and publication checks without Spark."""

from pathlib import Path
import subprocess
import sys
from uuid import UUID

import pytest

from tfm_lakehouse import cli, execution_manifest as manifest, execution_publication as publication
from tfm_lakehouse import local_execution as local, protected_execution_policy as policy
from tfm_lakehouse import resource_supervisor as supervisor, scalability_workspace as workspace
from tfm_lakehouse.config import ConfigurationError, load_execution_config

from test_execution import _manifest


def test_worker_startup_checks_isolated_interpreter_without_spark(monkeypatch, tmp_path):
    monkeypatch.setattr(local.os, 'geteuid', lambda: 1000)
    monkeypatch.setattr(sys, 'flags', type('Flags', (), {'isolated': 1, 'no_site': 1})())
    monkeypatch.delenv('TFM_REAL_CONFIG', raising=False)
    monkeypatch.setenv('INVOCATION_ID', 'a' * 32)
    request = {'root': str(tmp_path), 'policy': manifest.LOCAL_POLICY}
    with pytest.raises(manifest.ExecutionError, match='Workload was not started in the user service'):
        local.worker_campaign(request, '/not-the-current-cgroup')


def test_common_execution_config(monkeypatch, tmp_path):
    monkeypatch.delenv('TFM_REAL_CONFIG', raising=False)
    example = workspace.PROJECT_ROOT / 'config' / 'synthetic.toml'
    data = load_execution_config(example)
    sources, _ = local._inputs(example, data)
    assert {name: supervisor._source(path)['sha256'] for name, (path, _) in sources.items()} == {
        name: digest for name, (_, digest) in sources.items()}
    for key, wrong in [('root', str(tmp_path)), ('temporary', '/tmp')]:
        with pytest.raises(manifest.ExecutionError):
            local._inputs(example, {**data, 'execution': {**data['execution'], key: wrong}})
    data['sources']['weather']['path'] = str(tmp_path / 'outside.csv')
    with pytest.raises(manifest.ExecutionError, match='repository fixtures'):
        local._inputs(example, data)


def test_real_and_ambiguous_profiles_do_not_dispatch(monkeypatch, tmp_path):
    from hashlib import sha256

    path = tmp_path / 'run.toml'
    path.write_text('profile = "production"')
    with pytest.raises(ConfigurationError, match='synthetic or real'):
        local.run(path)
    path.write_text('profile = "real"')
    monkeypatch.delenv('TFM_REAL_CONFIG', raising=False)
    with pytest.raises(manifest.ExecutionError, match='explicit authorization'):
        local.run(path)
    monkeypatch.setenv('TFM_REAL_CONFIG', str(path))
    with pytest.raises(manifest.ExecutionError, match='explicit authorization'):
        local.run(path)
    monkeypatch.setenv('TFM_REAL_EXECUTION_SHA256', 'a' * 64)
    with pytest.raises(ConfigurationError, match='authorized SHA-256'):
        local.run(path)
    monkeypatch.setenv('TFM_REAL_EXECUTION_SHA256', sha256(path.read_bytes()).hexdigest())
    with pytest.raises(manifest.ExecutionError, match='Invalid execution contract'):
        local.run(path)


def test_cli_dispatches_to_local_execution(monkeypatch, capsys):
    def run(path):
        assert path == Path('synthetic.toml')
        return {'policy': manifest.LOCAL_POLICY}

    monkeypatch.setattr(local, 'run', run)
    assert cli.main(['run', '--config', 'synthetic.toml']) == 0
    assert manifest.LOCAL_POLICY in capsys.readouterr().out


def _terminal():
    state = {
        'ActiveState': 'active', 'SubState': 'exited', 'Result': 'success', 'ExecMainCode': '1',
        'ExecMainStatus': '0', 'Delegate': 'no', 'KillMode': 'control-group',
        'MemoryMax': str(policy.MEMORY_MAX), 'MemorySwapMax': '0',
    }
    account = {
        'cgroup_events': {'populated': 0}, 'pids_current': 0, 'identity': [1, 2],
        'swap_max': 0, 'swap_current': 0, 'memory_peak': 1, 'memory_current': 0,
        'memory_events': dict.fromkeys(policy.MEMORY_EVENTS, 0), 'swap_events': dict.fromkeys(policy.SWAP_EVENTS, 0),
    }
    return state, account, {**account, 'memory_peak': 10}


@pytest.mark.parametrize('defect, message', [
    ('oom', 'Cgroup resource intervention'),
    ('max', 'Cgroup resource intervention'),
    ('unknown', 'Missing mandatory cgroup counters'),
    ('populated', 'Empty retained containment boundary'),
    ('identity', 'Empty retained containment boundary'),
    ('timeout', 'timeout'),
    ('peak', 'charged-memory peak'),
])
def test_terminal_requires_positive_evidence_even_with_exit_zero(defect, message):
    state, before, after = _terminal()
    local._verify_terminal(state, before, after)
    if defect == 'timeout':
        state.update(ActiveState='failed', Result='timeout', ExecMainCode='2', ExecMainStatus='15')
    elif defect == 'populated':
        after['cgroup_events'] = {'populated': 1}
    elif defect == 'identity':
        after['identity'] = [1, 3]
    elif defect == 'peak':
        after['memory_peak'] = 4 * policy.GIB
    else:
        after['memory_events'] = after['memory_events'].copy()
        if defect == 'unknown':
            del after['memory_events']['oom_kill']
        else:
            after['memory_events'][defect] = 1
    with pytest.raises(manifest.ExecutionError if defect in ('timeout', 'populated', 'identity')
                       else supervisor.SupervisorError, match=message):
        local._verify_terminal(state, before, after)


def test_service_command_is_bounded_and_cleanup_does_not_stop_a_foreign_unit(monkeypatch, tmp_path):
    command = local._service_command('run.service', 'run.slice', 'run', 1800, ('/bin/true',))
    assert '--user' in command
    assert {'Delegate=no', f'MemoryMax={policy.MEMORY_MAX}', 'MemorySwapMax=0',
            'KillMode=control-group', 'RuntimeMaxSec=1800s', 'OOMPolicy=kill'} <= set(command)
    monkeypatch.setattr(local, '_show', lambda _: {
        'Id': 'run.service', 'LoadState': 'loaded', 'Transient': 'yes',
        'Description': 'another execution', 'ControlGroup': '/run'})
    monkeypatch.setattr(subprocess, 'run', lambda *args, **kwargs: pytest.fail('Must not stop a foreign unit'))
    with pytest.raises(manifest.ExecutionError, match='unrelated'):
        local._remove('run.service', 'run', tmp_path, '/run')


@pytest.mark.parametrize('expires', [False, True])
def test_managed_completion_and_deadline_remove_only_owned_units(monkeypatch, tmp_path, expires):
    token = 'a' * 32
    unit, slice_name = f'tfm-execution-{token}.service', f'tfmexecution{token}.slice'
    boundary = f'/manager/{slice_name}'
    group = f'{boundary}/{unit}'
    label = f'Local Lakehouse execution {token}'
    boundary_path = tmp_path / boundary[1:]
    root = tmp_path / 'campaign'
    root.mkdir()
    manager, before, after = _terminal()
    manager.update(Transient='yes', Description=label, ControlGroup=group, InvocationID='b' * 32, Id=unit)
    scopes = [{'scope': 'host', 'used': 1, 'limit': 32 * policy.GIB},
              {'scope': '/manager', 'used': 1, 'limit': None},
              {'scope': 'workload', 'used': 0, 'limit': policy.MEMORY_MAX}]
    commands, cleanup = [], []

    def show(name):
        if not boundary_path.exists():
            absent = dict.fromkeys(('Job', 'DropInPaths', 'InvocationID', 'ControlGroup', 'FragmentPath',
                                    'SourcePath'), '')
            return dict(absent, Id=name, LoadState='not-found', Transient='no', ActiveState='inactive',
                        SubState='dead')
        assert name == slice_name
        return {'Id': name, 'Transient': 'yes', 'ControlGroup': boundary,
                'InvocationID': 'c' * 32, 'Description': label}

    def call(command):
        commands.append(command)
        if command[0].endswith('busctl'):
            boundary_path.mkdir(parents=True)

    def remove(name, description, *args, **kwargs):
        assert description == label
        cleanup.append(name)

    # Model the deadline at the application observation, after both units start.
    now = iter([1, (local.limits.OPERATION_STOP_SECONDS if expires else 1) * local._NS + 1,
                local._NS + 2])
    monkeypatch.setattr(local, '_CGROUP', tmp_path)
    monkeypatch.setattr(local, 'uuid4', lambda: UUID(hex=token))
    monkeypatch.setattr(local.time, 'monotonic_ns', lambda: next(now))
    monkeypatch.setattr(local, '_manager_group', lambda: '/manager')
    monkeypatch.setattr(local, '_show', show)
    monkeypatch.setattr(local, '_account', lambda _: before)
    monkeypatch.setattr(local, '_observe', lambda *_: (manager, after, scopes))
    monkeypatch.setattr(local, '_scopes', lambda *_: scopes)
    monkeypatch.setattr(local, '_call', call)
    monkeypatch.setattr(local, '_remove', remove)
    monkeypatch.setattr(local, '_storage_sample', lambda *_: {})
    monkeypatch.setattr(local.sampling, 'bounded_evidence', lambda target, *args: target(None, *args))
    if expires:
        with pytest.raises(manifest.ExecutionError, match='deadline reached'):
            local._managed(root, ('/bin/true',), 0)
    else:
        proof = local._managed(root, ('/bin/true',), 0)
        assert proof['units_removed'] and proof['terminal'] == after
    assert len(commands) == 2
    assert cleanup == [unit, slice_name]


def test_input_copy_rejects_bad_hash_links_and_reuse(tmp_path):
    original, copied = (tmp_path / name for name in ('original', 'copied'))
    original.write_bytes(b'input')
    fingerprint = lambda path: supervisor._source(path)['sha256']
    with pytest.raises(manifest.ExecutionError, match='Trusted input digest'):
        local._copy_input(original, copied, 'a' * 64, fingerprint)
    assert not copied.exists()
    digest = fingerprint(original)
    local._copy_input(original, copied, digest, fingerprint)
    assert copied.read_bytes() == original.read_bytes()
    with pytest.raises(FileExistsError):
        local._copy_input(original, copied, digest, fingerprint)
    alias = tmp_path / 'alias'
    alias.symlink_to(original)
    with pytest.raises(supervisor.SupervisorError, match='fixture unavailable'):
        local._copy_input(alias, tmp_path / 'other', digest, fingerprint)


def _records(root, complete):
    owner = 'run'
    candidate = _manifest()
    del candidate['supervision']
    candidate['status'] = 'verified'
    if not complete:
        del candidate['products']['weather_coverage']
    spark = {'test_profile': 'offline'}
    candidate['environment']['spark_profile_sha256'] = supervisor._digest(spark)
    request = {
        'policy': manifest.LOCAL_POLICY, 'execution_id': owner, 'owner_id': owner, 'root': str(root),
        'execution': {'source_sha256': candidate['dataset']['source_sha256']}, 'spark': spark,
    }
    state, before, after = _terminal()
    boundary = '/manager/run.slice'
    group = boundary + '/run.service'
    state.update(InvocationID='a' * 32, Transient='yes', ControlGroup=group, Id='run.service', Description='run')
    slice_state = {
        'InvocationID': 'b' * 32, 'ControlGroup': boundary, 'Transient': 'yes', 'Description': 'run',
    }
    scopes = [{'scope': 'host', 'used': 1, 'limit': 32 * policy.GIB},
              {'scope': '/manager', 'used': 1, 'limit': None},
              {'scope': 'workload', 'used': 0, 'limit': policy.MEMORY_MAX}]
    storage = dict(campaign_bytes=1, tmp_bytes=1, scratch_bytes=1, campaign_free_bytes=26 * policy.GIB,
                   scratch_free_bytes=4 * policy.GIB, tmp_free_bytes=4 * policy.GIB)
    safety = {
        'policy': manifest.LOCAL_POLICY, 'manager': state, 'slice': slice_state,
        'baseline': before, 'terminal': after, 'cgroup': group, 'units_removed': True,
        'storage': [[0, storage], [2, storage]], 'memory': [[1, [1, 1, 0]]],
        'admission': scopes, 'elapsed_ns': 2, 'campaign_elapsed_ns': 3,
    }
    application = {'request_sha256': supervisor._digest(request), 'candidate_sha256': supervisor._digest(candidate),
                   'invocation_id': 'a' * 32, 'cgroup': group, 'gateway_exit_code': 0}
    return {local._REQUEST: request, local._SAFETY: safety, manifest.VERIFIED: candidate}, application


@pytest.mark.parametrize('defect', [None, 'partial', 'application', 'missing', 'policy', 'ancestor',
                                  'cadence', 'intermediate_memory', 'intermediate_storage', 'counter',
                                  'malformed_storage'])
def test_local_acceptance_publishes_only_a_complete_bound_result(tmp_path, monkeypatch, defect):
    evidence = tmp_path / 'evidence' / publication._RUN
    scratch = tmp_path / 'evidence' / 'workload'
    evidence.mkdir(parents=True)
    scratch.mkdir()
    records, application = _records(tmp_path, defect != 'partial')
    if defect == 'application':
        application['invocation_id'] = 'c' * 32
    if defect == 'missing':
        del records[local._SAFETY]
    if defect == 'policy':
        records[local._SAFETY]['policy'] = 'legacy'
    if defect == 'ancestor':
        del records[local._SAFETY]['admission'][1]
    if defect == 'cadence':
        records[local._SAFETY]['memory'] = []
    if defect == 'intermediate_memory':
        records[local._SAFETY]['memory'] = [[1, [1, 1, 4 * policy.GIB]], [2, [1, 1, 0]]]
    if defect == 'intermediate_storage':
        storage = records[local._SAFETY]['storage']
        storage.insert(1, [1, dict(storage[0][1], scratch_bytes=2 * policy.GIB)])
    if defect == 'counter':
        del records[local._SAFETY]['terminal']['memory_events']['oom_kill']
    if defect == 'malformed_storage':
        records[local._SAFETY]['storage'][0] = []
    with supervisor._directory(evidence) as fd:
        for name, value in records.items():
            supervisor._write_record(fd, name, value)
    with supervisor._directory(scratch) as fd:
        supervisor._write_record(fd, 'application.json', application)
    monkeypatch.setattr(manifest, 'verify_retained', lambda *_: None)
    if defect:
        with pytest.raises(manifest.ExecutionError):
            local.accepted_record(tmp_path, 'run', evidence)
        assert not (evidence / manifest.ACCEPTED).exists()
        return
    accepted = local.accepted_record(tmp_path, 'run', evidence)
    manifest.validate(accepted, 'run', accepted=True)
    publication._publish(evidence, accepted)
    reconstructed = publication._reconstruct(tmp_path, 'run', accepted['contract_version'])
    assert manifest.read_record(evidence / manifest.ACCEPTED) == (reconstructed, supervisor._digest(accepted))
