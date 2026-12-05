"""One local user service and one acceptance decision for a complete execution."""

import logging
from hashlib import sha256
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from uuid import uuid4

from tfm_lakehouse import execution_manifest as manifest, execution_publication as publication
from tfm_lakehouse import protected_execution_policy as policy
from tfm_lakehouse import resource_limits as limits, resource_linux as linux
from tfm_lakehouse import resource_sampler as sampling, resource_spark
from tfm_lakehouse import resource_supervisor as supervisor, scalability_workspace as workspace
from tfm_lakehouse.config import load_execution_config
from tfm_lakehouse.ingestion import historical_snapshot as bronze
from tfm_lakehouse.protected_execution_systemd import (
    _account, _control_dir, _scopes, _storage, _unused, _wait,
)
from tfm_lakehouse.silver import contextual_identity, real_silver_preflight
from tfm_lakehouse.silver.real_silver_boundary import restrict_writes
from tfm_lakehouse.silver.silver_synthetic_publication import _open_regular


_LOGGER = logging.getLogger(__name__)
_CGROUP = Path('/sys/fs/cgroup')
_CTL = ('/usr/bin/systemctl', '--user', '--no-ask-password', '--no-pager')
_UNIT_KEYS = (
    'Id LoadState ActiveState SubState Transient FragmentPath SourcePath DropInPaths Job '
    'InvocationID Description ControlGroup Delegate KillMode MemoryMax MemorySwapMax '
    'Result ExecMainCode ExecMainStatus'
).split()
_OUTPUTS = ('lakehouse', 'silver-publications', 'contextual-captures', 'contextual-capture-bindings',
            'contextual-publications', 'weather-captures', 'weather-publications', 'gold',
            'spark-local', 'temp', 'evidence/workload')
_REQUEST = 'local-request.json'
_SAFETY = 'local-safety.json'
_NS = 10**9
_MEMORY_GAP = 2 * _NS
_STORAGE_GAP = 10 * _NS
_INVOCATION = re.compile(r'(?!0{32})[0-9a-f]{32}\Z')


def _inputs(path, data):
    manifest.require(data.keys() == {'profile', 'sources', 'analysis', 'execution', 'spark', 'resources'}
                     and data['profile'] in ('synthetic', 'real'), 'Invalid execution contract')
    real = data['profile'] == 'real'
    locations, spark, sources = (data[key] for key in ('execution', 'spark', 'sources'))
    spark_keys = {'master', 'jars', 'sha256'}
    if not real and isinstance(spark, dict) and 'bronze_min_partitions' in spark:
        manifest.require(type(spark['bronze_min_partitions']) is int and spark['bronze_min_partitions'] in (1, 2),
                         'Invalid synthetic Bronze partition minimum')
        spark_keys.add('bronze_min_partitions')
    manifest.require(manifest._keys(locations, ('root', 'temporary')) and locations['temporary'] == 'temp'
                     and manifest._keys(spark, spark_keys) and spark['master'] == 'local[2]'
                     and manifest._keys(spark['sha256'], workspace.CAMPAIGN_JARS),
                     'Invalid execution paths or Spark profile')

    def absolute(value):
        return Path(os.path.abspath(path.expanduser().absolute().parent / Path(value).expanduser()))

    namespace = workspace.REAL_EXECUTION_ROOT if real else workspace.SCALABILITY_ROOT
    manifest.require(absolute(locations['root']) == namespace, 'Output root is outside the reserved namespace')
    jars = absolute(spark['jars'])
    workspace._check_components(jars)
    manifest.require(all(map(manifest._hash, spark['sha256'].values())), 'Missing trusted artifact digest')
    artifacts = {name: (jars / name, digest) for name, digest in spark['sha256'].items()}
    if real:
        return _real_inputs(data, absolute), artifacts
    manifest.require('TFM_REAL_CONFIG' not in os.environ, 'Real configuration must be unset')
    manifest.require(data['analysis'] == {'contract': manifest.PROFILE}
                     and data['resources'] == {'policy': manifest.LOCAL_POLICY}
                     and manifest._keys(sources, manifest.SOURCES), 'Invalid synthetic execution contract')
    fixtures = workspace.PROJECT_ROOT / 'tests' / 'fixtures'
    pins = {}
    for name, item in sources.items():
        manifest.require(manifest._keys(item, ('path', 'sha256')) and manifest._hash(item['sha256']),
                         f'Missing trusted source digest: {name}')
        source = absolute(item['path'])
        manifest.require(source.is_relative_to(fixtures), 'Synthetic sources must be repository fixtures')
        workspace._check_components(source.parent)
        pins[name] = (source, item['sha256'])
    manifest.require(len({source for source, _ in pins.values()}) == len(pins), 'Sources must be distinct')
    return pins, artifacts


def _real_inputs(data, absolute):
    analysis, sources = data['analysis'], data['sources']
    manifest.require(manifest._keys(analysis, ('contract', 'timezone_profile', 'london'))
                     and analysis['contract'] == manifest.REAL_PROFILE
                     and analysis['timezone_profile'] == contextual_identity.HISTORICAL_ZONE_PROFILE
                     and manifest._keys(sources, ('root', 'inventory', *manifest.SOURCES)),
                     'Invalid real analytical contract or source inventory')
    memory_max = _real_memory(data['resources'])
    raw = absolute(sources['root'])
    project = workspace.PROJECT_ROOT
    manifest.require(raw.is_relative_to(project / 'data/raw') and raw != project / 'data/raw',
                     'Real inputs must use an isolated raw dataset directory')
    workspace._check_components(raw)
    pins = {}
    expected = {**real_silver_preflight._SOURCE, 'inventory': real_silver_preflight._MANIFEST}
    for role, relative in expected.items():
        item = sources[role]
        manifest.require(manifest._keys(item, ('path', 'sha256', 'bytes'))
                         and manifest._hash(item['sha256']) and type(item['bytes']) is int and item['bytes'] > 0,
                         f'Missing reviewed real source identity: {role}')
        path = absolute(item['path'])
        manifest.require(path == raw / relative.relative_to(real_silver_preflight._RAW),
                         f'Real source path differs from the declared raw variant: {role}')
        pins[role] = {'path': str(path), 'bytes': item['bytes'], 'sha256': item['sha256']}
    return {'sources': {'raw_root': str(raw), 'paths': {role: pins[role]['path'] for role in manifest.SOURCES}},
            'source_sha256': {role: pins[role]['sha256'] for role in manifest.SOURCES},
            'inventory_sha256': pins['inventory']['sha256'], 'pins': pins,
            'london': str(absolute(analysis['london'])), 'memory_max': memory_max}


def _real_memory(resources):
    manifest.require(manifest._keys(resources, ('policy', 'memory_max_bytes'))
                     and resources['policy'] == manifest.REAL_POLICY
                     and type(resources['memory_max_bytes']) is int and resources['memory_max_bytes'] > 0
                     and resources['memory_max_bytes'] % os.sysconf('SC_PAGE_SIZE') == 0,
                     'An explicitly approved real memory limit in bytes is required')
    return resources['memory_max_bytes']


def _verify_real_inputs(binding):
    """Verify the trusted raw files and inventory in place with bounded reads."""
    project = workspace.PROJECT_ROOT
    raw = Path(binding['sources']['raw_root'])
    expected = {**real_silver_preflight._SOURCE, 'inventory': real_silver_preflight._MANIFEST}
    manifest.require(raw.is_absolute() and '..' not in raw.parts and raw.is_relative_to(project / 'data/raw')
                     and raw != project / 'data/raw' and manifest._keys(binding['pins'], expected),
                     'Invalid real input boundary')
    with linux._absolute_directory(project) as fd:
        mount = linux._mount_id(fd)
        for role, relative in expected.items():
            entry = binding['pins'][role]
            path = raw / relative.relative_to(real_silver_preflight._RAW)
            expected_hash = binding['inventory_sha256'] if role == 'inventory' else binding['source_sha256'][role]
            manifest.require(entry['path'] == str(path) and entry['sha256'] == expected_hash
                             and (role == 'inventory' or binding['sources']['paths'][role] == str(path)),
                             'Real source identity differs from the authorized inventory')
            pin = real_silver_preflight.FileIdentity(path.relative_to(project), entry['bytes'], entry['sha256'])
            real_silver_preflight._verify_file(pin, fd, mount)
    inventory = Path(binding['pins']['inventory']['path'])
    with bronze._regular(inventory) as stream:
        raw_inventory = stream.read(manifest._MAX_RECORD + 1)
    manifest.require(len(raw_inventory) <= manifest._MAX_RECORD
                     and sha256(raw_inventory).hexdigest() == binding['inventory_sha256'],
                     'Source inventory changed or exceeds its bound')
    _verify_inventory(bronze._object(raw_inventory), binding['pins'])
    contextual_identity.historical_zone(Path(binding['london']))


def _verify_inventory(inventory, pins):
    files = inventory.get('files')
    manifest.require(inventory.get('data_kind') == 'real' and isinstance(files, list)
                     and len(files) == len(manifest.SOURCES) and all(isinstance(item, dict) for item in files),
                     'The approved real source inventory must describe the three inputs')
    by_path = {item.get('relative_path'): item for item in files}
    for role, relative in real_silver_preflight._SOURCE.items():
        item = by_path.get(relative.relative_to(real_silver_preflight._RAW).as_posix(), {})
        pin = pins[role]
        manifest.require(item.get('size_bytes') == pin['bytes'] and item.get('sha256') == pin['sha256']
                         and item.get('records') == manifest.REAL_ROWS[f'bronze_{role}']
                         and item.get('strict_utf8_and_csv_validation') == 'passed',
                         f'Approved source inventory differs for {role}')


def _copy_input(source, target, digest, fingerprint):
    manifest.require(fingerprint(source) == digest, f'Trusted input digest differs: {source.name}')
    with _open_regular(source, os.O_RDONLY) as original, target.open('xb') as copy:
        # Both supported fingerprints bound the source. Bound the copy too.
        remaining = os.fstat(original.fileno()).st_size
        manifest.require(remaining <= 16 * 1024**2, 'Local input exceeds its size bound')
        while remaining:
            block = original.read(min(remaining, 65536))
            manifest.require(bool(block), 'Local input became shorter during copy')
            copy.write(block)
            remaining -= len(block)
        manifest.require(not original.read(1), 'Local input grew during copy')
    manifest.require(fingerprint(target) == digest, f'Copied input digest differs: {target.name}')


def _call(command, *, timeout=10, accepted=(0,)):
    result = subprocess.run(command, capture_output=True, text=True, timeout=timeout, check=False)
    manifest.require(result.returncode in accepted, f'{command[0]} failed: {result.stderr.strip()[-600:]}')
    return result.stdout.strip()


def _show(unit):
    output = _call((*_CTL, 'show', '-p', ','.join(_UNIT_KEYS), '--', unit), timeout=1.5, accepted=(0, 1))
    state = dict(line.split('=', 1) for line in output.splitlines())
    manifest.require(state.get('Id') == unit and state.get('LoadState'),
                     f'User manager did not report the unit identity: {unit}')
    return state


def _manager_group():
    value = _call((*_CTL, 'show', '-p', 'ControlGroup', '--value'))
    manifest.require(value.startswith('/') and value != '/' and '..' not in Path(value).parts
                     and value == str(Path(value)) and not value.startswith('//'),
                     'Invalid cgroup path for the systemd user manager')
    mounts = [line.partition(' - ') for line in Path('/proc/self/mountinfo').read_text().splitlines()]
    unified = [tail.split()[2].split(',') for head, _, tail in mounts
               if head.split()[3:5] == ['/', str(_CGROUP)] and tail.startswith('cgroup2 ')]
    manifest.require(len(unified) == 1 and 'memory_localevents' not in unified[0],
                     'Hierarchical cgroup v2 memory events are required')
    return value


def _slice_command(name, label):
    return ('/usr/bin/busctl', '--user', '--allow-interactive-authorization=no', '--timeout=5s',
            'call', 'org.freedesktop.systemd1', '/org/freedesktop/systemd1',
            'org.freedesktop.systemd1.Manager', 'StartTransientUnit', 'ssa(sv)a(sa(sv))',
            name, 'fail', '4', 'Description', 's', label, 'StopWhenUnneeded', 'b', 'false',
            'MemoryAccounting', 'b', 'true', 'MemorySwapMax', 't', '0', '0')


def _service_command(unit, slice_name, label, duration, command, memory_max=policy.MEMORY_MAX):
    return ('/usr/bin/systemd-run', '--user', '--no-ask-password', '--quiet', '--job-mode=fail',
            '--expand-environment=no', '--service-type=exec', f'--unit={unit}', f'--slice={slice_name}',
            f'--description={label}', '-p', 'RemainAfterExit=yes', '-p', 'Delegate=no',
            '-p', f'MemoryMax={memory_max}', '-p', 'MemorySwapMax=0', '-p', 'OOMPolicy=kill',
            '-p', f'RuntimeMaxSec={duration}s', '-p', 'TimeoutStopSec=30s',
            '-p', 'KillMode=control-group', '--', *command)


def _owned(state, label, group, invocation=None):
    return (state.get('Transient') == 'yes' and state.get('Description') == label
            and state.get('ControlGroup') in ('', group)
            and (invocation is None or state.get('InvocationID') == invocation))


def _remove(unit, label, path, group, invocation=None, *, slice_unit=False):
    state = _show(unit)
    if _unused(state) and not path.exists():
        return
    manifest.require(_owned(state, label, group, invocation), f'Refusing to stop unrelated unit: {unit}')
    if slice_unit and path.exists():
        manifest.require(_empty(_account(path)) and not any(child.is_dir() for child in path.iterdir()),
                         'Refusing to stop a slice that still has descendants')
    _call((*_CTL, 'stop', '--', unit), timeout=40)
    state = _show(unit)
    if state.get('ActiveState') == 'failed':
        manifest.require(_owned(state, label, group, invocation), f'Refusing to reset unrelated unit: {unit}')
        _call((*_CTL, 'reset-failed', '--', unit))
    _wait(lambda: True if _unused(_show(unit)) and not path.exists() else None, 5,
          f'User unit removal was not confirmed: {unit}')


def _empty(account):
    populated, tasks = account['cgroup_events'].get('populated'), account['pids_current']
    return type(populated) is type(tasks) is int and populated == tasks == 0


def _verify_terminal(state, before, after, memory_max=policy.MEMORY_MAX):
    manifest.require(state.get('ActiveState') == 'active' and state.get('SubState') == 'exited'
                     and state.get('Result') == 'success' and state.get('ExecMainCode') == '1'
                     and state.get('ExecMainStatus') == '0',
                     f'User service did not exit successfully: {state.get("Result")} '
                     f'({state.get("ExecMainCode")}/{state.get("ExecMainStatus")})')
    manifest.require(state.get('Delegate') == 'no' and state.get('KillMode') == 'control-group'
                     and state.get('MemoryMax') == str(memory_max) and state.get('MemorySwapMax') == '0',
                     'User service controls differ')
    manifest.require(_empty(before) and _empty(after) and before['identity'] == after['identity']
                     and isinstance(before['identity'], list) and len(before['identity']) == 2
                     and all(map(policy.natural, before['identity'])),
                     'Empty retained containment boundary was not confirmed')
    # The slice accounts for its only service, whose effective limit is checked
    # inside the service. The slice itself need not have a finite hard cap.
    policy.check_accounting(dict(before, memory_max=memory_max), dict(after, memory_max=memory_max),
                            memory_max=memory_max)


def _storage_sample(root, root_fd, tmp_identity):
    sample = _storage(root, root_fd, tmp_identity)
    with linux._absolute_directory(root / 'temp') as temp_fd:
        scratch_free = linux.filesystem(temp_fd)['available_bytes']
        mount = linux._mount_id(root_fd)
        manifest.require(linux._mount_id(temp_fd) == mount, 'Effective temporary filesystem differs')
        scratch_blocks, _ = linux._tree_usage(temp_fd, mount)
    sample.update(scratch_free_bytes=scratch_free, scratch_bytes=scratch_blocks * 512)
    _verify_storage(sample)
    return sample


def _verify_storage(sample):
    values = dict(sample)
    scratch_free = values.pop('scratch_free_bytes')
    scratch_bytes = values.pop('scratch_bytes')
    manifest.require(policy.natural(scratch_free) and scratch_free >= 3 * policy.GIB
                     and policy.natural(scratch_bytes) and scratch_bytes < 2 * policy.GIB,
                     'Effective temporary storage limit reached')
    policy.Storage(**values).verify()


def _observe(unit, path):
    state = _show(unit)
    account = _account(path)
    return state, account, _scopes(path.parent, account['memory_current'])


def _scope_limits(scopes):
    return [(scope['scope'], scope['limit']) for scope in scopes]


def _verify_observations(safety, memory_max=policy.MEMORY_MAX):
    elapsed = safety['elapsed_ns']
    admission = safety['admission']
    policy.check_memory(admission, admission=True, memory_max=memory_max)
    manager = Path(safety['cgroup']).parent.parent
    scopes = ['host', *[str(p) for p in reversed((manager, *manager.parents)) if p != Path('/')],
              'workload']
    manifest.require([scope['scope'] for scope in admission] == scopes and admission[-1]['used'] == 0,
                     'Local memory scopes differ from the user cgroup hierarchy')
    previous = 0
    for timestamp, usage in safety['memory']:
        manifest.require(type(timestamp) is int and 0 < timestamp - previous <= _MEMORY_GAP
                         and len(usage) == len(scopes), 'Local memory observation cadence or scopes differ')
        policy.check_memory([dict(scope, used=used) for scope, used in zip(admission, usage)],
                            memory_max=memory_max)
        previous = timestamp
    manifest.require(bool(safety['memory']) and 0 <= elapsed - previous <= _MEMORY_GAP
                     and safety['memory'][-1][1][-1] == safety['terminal']['memory_current'],
                     'Missing terminal memory observation')
    storage = safety['storage']
    manifest.require(len(storage) >= 2 and storage[0][0] == 0 and storage[-1][0] == elapsed,
                     'Missing initial or terminal storage observation')
    previous = -1
    for timestamp, sample in storage:
        manifest.require(type(timestamp) is int and 0 < timestamp - previous < _STORAGE_GAP,
                         'Local storage observation cadence differs')
        _verify_storage(sample)
        previous = timestamp


def _managed(root, command, campaign_started, *, policy_id=manifest.LOCAL_POLICY, memory_max=policy.MEMORY_MAX):
    parent = _manager_group()
    token = uuid4().hex
    label = 'Local Lakehouse execution ' + token
    slice_name, unit = f'tfmexecution{token}.slice', f'tfm-execution-{token}.service'
    boundary, group = f'{parent}/{slice_name}', f'{parent}/{slice_name}/{unit}'
    path, leaf = _CGROUP / boundary[1:], _CGROUP / group[1:]
    manifest.require(all(_unused(_show(name)) and not os.path.lexists(directory)
                         for name, directory in ((slice_name, path), (unit, leaf))),
                     'User unit or cgroup name is already in use')
    slice_attempted = service_attempted = False
    slice_invocation = invocation = None
    failure = None
    last_account = last_service = None
    with linux.campaign_directory(root) as root_fd:
        temporary = os.stat('/tmp').st_dev, os.statvfs('/tmp').f_fsid
        try:
            slice_attempted = True
            _call(_slice_command(slice_name, label))
            _wait(lambda: path.is_dir() or None, 5, 'Retained user slice did not start')
            state = _show(slice_name)
            slice_invocation = state.get('InvocationID')
            manifest.require(_owned(state, label, boundary) and state.get('ControlGroup') == boundary
                             and _INVOCATION.fullmatch(slice_invocation or ''),
                             'Retained user slice identity differs')
            before = _account(path)
            manifest.require(_empty(before) and not any(child.is_dir() for child in path.iterdir()),
                             'Retained user slice was in use before launch')
            baseline = dict(before, memory_max=memory_max)
            policy.check_accounting(baseline, baseline, memory_max=memory_max)
            admission = sampling.bounded_evidence(lambda _: _scopes(path.parent, 0))
            admission[-1]['limit'] = memory_max
            if policy.check_memory(admission, admission=True, memory_max=memory_max):
                _LOGGER.warning('La admisión supera el umbral de aviso de memoria')
            storage_samples = [[0, sampling.bounded_evidence(
                lambda _, fd: _storage_sample(root, fd, temporary), root_fd)]]
            started = time.monotonic_ns()
            duration = min(limits.OPERATION_STOP_SECONDS,
                           (campaign_started + limits.CAMPAIGN_STOP_SECONDS * _NS - started) // _NS)
            manifest.require(duration > 0, 'Campaign deadline reached before launch')
            service_attempted = True
            _call(_service_command(unit, slice_name, label, duration, (*command, group), memory_max))
            warning = False
            memory_samples = []
            while True:
                state, account, current = sampling.bounded_evidence(lambda _: _observe(unit, path))
                last_service, last_account = state, account
                observed = state.get('InvocationID')
                manifest.require(_owned(state, label, group, invocation) and _INVOCATION.fullmatch(observed or ''),
                                 'User service identity differs')
                invocation = observed
                elapsed = time.monotonic_ns() - started
                manifest.require(elapsed < duration * _NS, 'Local execution deadline reached')
                previous = memory_samples[-1][0] if memory_samples else 0
                manifest.require(0 < elapsed - previous <= _MEMORY_GAP
                                 and elapsed - storage_samples[-1][0] < _STORAGE_GAP,
                                 'Mandatory resource observations exceeded their deadline')
                manifest.require(account['identity'] == before['identity'], 'Retained user cgroup changed')
                policy.check_accounting(baseline, dict(account, memory_max=memory_max), memory_max=memory_max)
                current[-1]['limit'] = memory_max
                manifest.require(_scope_limits(current) == _scope_limits(admission),
                                 'Effective cgroup memory limits changed during execution')
                if policy.check_memory(current, memory_max=memory_max) and not warning:
                    warning = True
                    _LOGGER.warning('La ejecución supera el umbral de aviso de memoria')
                memory_samples.append([elapsed, [scope['used'] for scope in current]])
                if state.get('ActiveState') in ('failed', 'inactive') or state.get('SubState') == 'exited':
                    break
                manifest.require(state.get('ActiveState') == 'active', 'User service is no longer active')
                if elapsed - storage_samples[-1][0] >= 5 * _NS:
                    observed_storage = sampling.bounded_evidence(
                        lambda _, fd: _storage_sample(root, fd, temporary), root_fd)
                    storage_samples.append([time.monotonic_ns() - started, observed_storage])
                time.sleep(max(0, 0.8 - (time.monotonic_ns() - started - elapsed) / _NS))
            final_slice = _show(slice_name)
            manifest.require(_owned(final_slice, label, boundary, slice_invocation)
                             and final_slice.get('ControlGroup') == boundary, 'Retained user slice changed')
            _verify_terminal(state, before, account, memory_max)
            final_storage = sampling.bounded_evidence(lambda _, fd: _storage_sample(root, fd, temporary), root_fd)
            ended = time.monotonic_ns()
            storage_samples.append([ended - started, final_storage])
            manifest.require(ended - started < duration * _NS, 'Local execution deadline reached')
        except BaseException as exc:
            failure = exc
            failure.add_note(f'Service: {unit}; retained slice: {slice_name}')
            if last_service is not None:
                failure.add_note(f'Last service state: {last_service}')
            if last_account is not None:
                failure.add_note(f'Last cgroup accounting: {last_account}')
        finally:
            resources = ((unit, leaf, group, invocation, service_attempted),
                         (slice_name, path, boundary, slice_invocation, slice_attempted))
            for name, directory, member, identifier, attempted in resources:
                if attempted:
                    try:
                        _remove(name, label, directory, member, identifier, slice_unit=name == slice_name)
                        if failure is not None:
                            failure.add_note(f'Removal confirmed: {name}')
                    except BaseException as exc:
                        if failure is None:
                            failure = exc
                        else:
                            supervisor._note(failure, f'Could not remove user unit {name}', exc)
    if failure is not None:
        raise failure
    return {'policy': policy_id, 'cgroup': group, 'manager': state,
            'slice': final_slice, 'baseline': before, 'terminal': account, 'units_removed': True,
            'admission': admission, 'memory': memory_samples, 'storage': storage_samples,
            'elapsed_ns': ended - started, 'campaign_elapsed_ns': ended - campaign_started}


def worker_campaign(request, group):
    """Check the worker is in the approved service before using its reservation."""
    root = Path(request['root'])
    invocation = os.environ.get('INVOCATION_ID', '')
    real = request['policy'] == manifest.REAL_POLICY
    memory_max = _request_memory(request)
    manifest.require(os.geteuid() != 0 and sys.flags.isolated and sys.flags.no_site
                     and 'TFM_REAL_CONFIG' not in os.environ
                     and group.startswith('/') and '..' not in Path(group).parts
                     and _INVOCATION.fullmatch(invocation)
                     and Path('/proc/self/cgroup').read_text().strip() == '0::' + group,
                     'Workload was not started in the user service')
    leaf = _CGROUP / group[1:]
    control, mount = _control_dir(leaf)
    with control as fd:
        effective = [linux._control(fd, name, mount) for name in ('memory.max', 'memory.swap.max')]
    manifest.require(effective == [str(memory_max), '0'], 'Effective workload memory limits differ')
    campaign = workspace.authorize_campaign(request['execution_id'], request['owner_id'],
                                            profile='real' if real else 'synthetic')
    manifest.require(root == campaign.root, 'Workload path differs from the reserved execution')
    return campaign, invocation


def worker(request_path, group):
    """Run the approved profile with writes restricted to its reservation."""
    request, request_sha = manifest.read_record(Path(request_path))
    campaign, invocation = worker_campaign(request, group)
    root = campaign.root
    real = request['policy'] == manifest.REAL_POLICY
    with linux.campaign_directory(root) as root_fd:
        restrict_writes([root / name for name in _OUTPUTS], linux._mount_id(root_fd))
    binding = request['execution'] if real else publication.plan(
        campaign, publication._RUN, prepared_gold=True,
        bronze_min_partitions=request['execution'].get('bronze_min_partitions', 1))
    if real:
        _verify_real_inputs(binding)
    profile = resource_spark.spark_profile(root, 'workload')
    manifest.require(binding == request['execution'] and profile == request['spark'],
                     'Workload source or Spark artifacts differ')
    scratch = root / 'evidence' / 'workload'
    os.environ.update(SPARK_LOCAL_IP='127.0.0.1', PYTHONDONTWRITEBYTECODE='1')
    with resource_spark.execution_session(campaign, profile, 'tfm-local-execution') as spark:
        if real:
            candidate = publication._build_real_candidate(spark, campaign, request)
            _verify_real_inputs(binding)
        else:
            candidate = publication._build_candidate(
                spark, campaign, {'run_id': publication._RUN, 'execution': binding, 'spark': profile},
                prepared_gold=True)
    with supervisor._directory(scratch) as fd:
        supervisor._write_record(fd, 'candidate.json', candidate)
        supervisor._write_record(fd, 'application.json', {
            'request_sha256': request_sha, 'invocation_id': invocation, 'cgroup': group,
            'gateway_exit_code': 0, 'candidate_sha256': supervisor._digest(candidate),
        })


def accepted_record(root, execution_id, evidence):
    """Reconstruct acceptance from retained evidence, independently of the launcher."""
    try:
        return _accepted_record(root, execution_id, evidence)
    except manifest.ExecutionError:
        raise
    except (OSError, KeyError, IndexError, TypeError, ValueError, RuntimeError) as exc:
        raise manifest.ExecutionError(f'Invalid retained local execution evidence: {exc}') from exc


def _accepted_record(root, execution_id, evidence):
    manifest.require(not os.path.lexists(evidence / 'failure.json'), 'Local execution has failed evidence')
    request, request_sha = manifest.read_record(evidence / _REQUEST)
    safety, safety_sha = manifest.read_record(evidence / _SAFETY)
    candidate, candidate_sha = manifest.read_record(evidence / manifest.VERIFIED)
    application, _ = manifest.read_record(root / 'evidence' / 'workload' / 'application.json')
    manifest.validate(candidate, execution_id, accepted=False)
    policy_id = manifest.REAL_POLICY if candidate['profile'] == manifest.REAL_PROFILE else manifest.LOCAL_POLICY
    manifest.require(safety['policy'] == request['policy'] == policy_id, 'Local execution policy differs')
    memory_max = _request_memory(request)
    manager, retained = (safety[key] for key in ('manager', 'slice'))
    group = safety['cgroup']
    invocation = manager['InvocationID']
    manifest.require(safety['units_removed'] is True and request['root'] == str(root)
                     and request['execution_id'] == execution_id and request['owner_id'] == execution_id
                     and manager['Transient'] == retained['Transient'] == 'yes'
                     and _INVOCATION.fullmatch(invocation) and _INVOCATION.fullmatch(retained['InvocationID'])
                     and manager['ControlGroup'] in ('', group) and group == retained['ControlGroup'] + '/' + manager['Id']
                     and manager['Description'] == retained['Description']
                     and application == {'request_sha256': request_sha, 'invocation_id': invocation, 'cgroup': group,
                                         'gateway_exit_code': 0, 'candidate_sha256': candidate_sha}
                     and candidate['dataset']['source_sha256'] == request['execution']['source_sha256']
                     and candidate['environment']['spark_profile_sha256'] == supervisor._digest(request['spark']),
                     'Local execution result differs from the managed request')
    if policy_id == manifest.REAL_POLICY:
        binding = request['execution']
        historical = candidate['history']['identity']
        manifest.require(safety['request_sha256'] == request_sha
                         and candidate['dataset']['inventory_sha256'] == binding['inventory_sha256']
                         and historical['sources'] == binding['sources']
                         and historical['timezone_evidence'] ==
                         contextual_identity.historical_zone_records(Path(binding['london'])),
                         'Real source inventory or timezone binding differs')
    _verify_terminal(manager, safety['baseline'], safety['terminal'], memory_max)
    elapsed, campaign_elapsed = (safety[key] for key in ('elapsed_ns', 'campaign_elapsed_ns'))
    manifest.require(type(elapsed) is type(campaign_elapsed) is int and 0 < elapsed <= campaign_elapsed
                     and elapsed < limits.OPERATION_STOP_SECONDS * _NS
                     and campaign_elapsed < limits.CAMPAIGN_STOP_SECONDS * _NS, 'Local execution deadline reached')
    _verify_observations(safety, memory_max)
    manifest.verify_retained(root, execution_id, candidate)
    metrics = policy.metric_records([], safety['terminal']['memory_peak'], elapsed)
    del metrics['sampled_process_rss']
    return dict(candidate, status='accepted', contract_version=manifest.LOCAL_VERSION, acceptance={
        'integrity': {'status': 'verified', 'candidate_sha256': candidate_sha},
        'operational_safety': {'status': 'verified', 'policy': policy_id, 'proof_sha256': safety_sha},
        'metric_validity': metrics,
    })


def _request_memory(request):
    if request['policy'] == manifest.LOCAL_POLICY:
        return policy.MEMORY_MAX
    manifest.require(request['policy'] == manifest.REAL_POLICY
                     and manifest._hash(request['execution']['approval_sha256']),
                     'Missing approved real execution identity')
    return _real_memory({'policy': request['policy'], 'memory_max_bytes': request['execution']['memory_max']})


def worker_command(root, request_path, module, entry):
    """Start an installed worker with only the service's invocation identity."""
    source = workspace.PROJECT_ROOT / 'src'
    installed = workspace.PROJECT_ROOT / '.venv/lib/python3.11/site-packages'
    bootstrap = ('import sys; sys.path[:0] = sys.argv[1:3]; '
                 f'from {module} import {entry}; {entry}(*sys.argv[3:])')
    return ('/bin/sh', '-c', 'cd "$1" && shift && exec /usr/bin/env -i '
            '"INVOCATION_ID=$INVOCATION_ID" "$@"', 'lakehouse', str(root / 'temp'),
            f'HOME={Path.home()}', 'PATH=/usr/bin:/bin', 'LANG=C.UTF-8',
            supervisor._interpreter(), '-I', '-B', '-S', '-c', bootstrap,
            str(source), str(installed), str(request_path))


def run(path):
    """Reserve, execute and publish once from a common TOML configuration."""
    started = time.monotonic_ns()
    data = load_execution_config(path)
    kind = data['profile']
    approval = None
    if kind == 'real':
        config_path = os.environ.get('TFM_REAL_CONFIG')
        approval = os.environ.get('TFM_REAL_EXECUTION_SHA256')
        manifest.require(config_path and Path(config_path).expanduser().resolve() == path.expanduser().resolve()
                         and manifest._hash(approval), 'Real execution requires explicit authorization of this configuration')
        data = load_execution_config(path, expected_sha256=approval)
        manifest.require(data['profile'] == kind, 'Authorized configuration profile differs')
    sources, jars = _inputs(path, data)
    manifest.require(os.geteuid() != 0, 'Local execution requires an unprivileged user')
    if kind == 'real':
        sources['approval_sha256'] = approval
        workspace._check_git_exclusion(Path(sources['sources']['raw_root']))
        _verify_real_inputs(sources)
    execution_id = kind + '-' + uuid4().hex
    campaign = workspace.reserve_campaign(execution_id, execution_id, profile=kind)
    root = campaign.root
    evidence = supervisor.reserve_evidence(campaign, publication._RUN)
    with supervisor._directory(evidence) as fd:
        try:
            for name in ('gold', 'contextual-captures', 'contextual-capture-bindings',
                         'evidence/workload', 'ivy/jars'):
                (root / name).mkdir(mode=0o700)
            if kind == 'synthetic':
                for name, (source, digest) in sources.items():
                    _copy_input(source, manifest.config_for(root).sources[name], digest,
                                lambda file: supervisor._source(file)['sha256'])
            for name, (source, digest) in jars.items():
                _copy_input(source, root / 'ivy' / 'jars' / name, digest, resource_spark._digest_jar)
            policy_id = manifest.REAL_POLICY if kind == 'real' else manifest.LOCAL_POLICY
            binding = sources if kind == 'real' else publication.plan(
                campaign, publication._RUN, prepared_gold=True,
                bronze_min_partitions=data['spark'].get('bronze_min_partitions', 1))
            request = {'policy': policy_id, 'root': str(root), 'execution_id': execution_id,
                       'owner_id': campaign.owner_id,
                       'execution': binding,
                       'spark': resource_spark.spark_profile(root, 'workload')}
            supervisor._write_record(fd, _REQUEST, request)
            command = worker_command(root, evidence / _REQUEST, __name__, 'worker')
            safety = _managed(root, command, started, policy_id=policy_id, memory_max=_request_memory(request))
            if kind == 'real':
                safety['request_sha256'] = supervisor._digest(request)
            candidate, _ = manifest.read_record(root / 'evidence' / 'workload' / 'candidate.json')
            supervisor._write_record(fd, manifest.VERIFIED, candidate)
            supervisor._write_record(fd, _SAFETY, safety)
            accepted = accepted_record(root, execution_id, evidence)
            manifest.validate(accepted, execution_id, accepted=True)
        except BaseException as error:
            try:
                supervisor._write_record(fd, 'failure.json', {'type': type(error).__name__,
                                                              'message': str(error)[:2000],
                                                              'notes': getattr(error, '__notes__', [])})
            except BaseException as secondary:
                supervisor._note(error, 'Could not retain local execution failure', secondary)
            raise
    publication._publish(evidence, accepted)
    return {'execution_id': execution_id, 'owner_id': campaign.owner_id, 'policy': policy_id,
            'manifest': str(evidence / manifest.ACCEPTED), 'manifest_sha256': supervisor._digest(accepted)}
