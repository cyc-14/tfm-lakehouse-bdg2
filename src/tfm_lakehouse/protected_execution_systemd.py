"""System-managed execution with a retained, externally monitored cgroup."""

from contextlib import contextmanager
import os
from pathlib import Path
import pwd
import re
import secrets
import signal
import subprocess
import sys
import tempfile
import time

from tfm_lakehouse import protected_execution_policy as policy
from tfm_lakehouse import resource_limits as limits
from tfm_lakehouse import resource_linux as linux
from tfm_lakehouse import resource_sampler as sampling
from tfm_lakehouse import resource_supervisor as supervisor
from tfm_lakehouse import scalability_workspace as workspace


_GROUP_ROOT = Path('/sys/fs/cgroup')
_SUDO = ('/usr/bin/sudo', '-n', '--')
_CTL = ('/usr/bin/systemctl', '--system', '--no-ask-password', '--no-pager')
_NS = 10**9
_PROPERTIES = ('Id', 'LoadState', 'ActiveState', 'SubState', 'Transient', 'FragmentPath',
               'SourcePath', 'DropInPaths', 'InvocationID', 'Job', 'ControlGroup', 'Description',
               'MainPID', 'ExecMainPID', 'ExecMainCode', 'ExecMainStatus', 'Result', 'Delegate',
               'MemoryMax', 'MemorySwapMax', 'NoNewPrivileges', 'ProtectControlGroups', 'KillMode')


def _call(args, *, timeout=10, accepted=(0,)):
    result = subprocess.run(args, capture_output=True, text=True, timeout=timeout, check=False)
    policy.require(result.returncode in accepted, f'{args[0]} failed: {result.stderr[-500:]}')
    return result.stdout


def _show(unit, *, timeout=4):
    text = _call((*_CTL, 'show', *[f'-p{k}' for k in _PROPERTIES], '--', unit),
                 accepted=(0, 1), timeout=timeout)
    result = dict(line.split('=', 1) for line in text.splitlines() if '=' in line)
    policy.require(result.get('Id') == unit and result.get('LoadState'),
                   f'Unavailable manager identity: {unit}')
    return result


def _unused(status):
    if status['LoadState'] != 'not-found' and not (
            status['LoadState'] == 'loaded' and status['Id'].endswith('.slice')):
        return False
    fields = ('FragmentPath', 'SourcePath', 'DropInPaths', 'Job', 'InvocationID', 'ControlGroup')
    return (status.get('ActiveState') == 'inactive' and status.get('SubState') == 'dead'
            and status.get('Transient') == 'no' and all(status.get(key) == '' for key in fields))


def _owned(status, label):
    return status.get('Transient') == 'yes' and status.get('Description') == label


def _wait(action, seconds, message):
    expiry = time.monotonic() + seconds
    while True:
        result = action()
        if result is not None:
            return result
        policy.require(time.monotonic() < expiry, message)
        time.sleep(0.1)


def _mapping(path):
    info = path.stat()
    return [info.st_dev, info.st_ino]


@contextmanager
def _mapped_view(root, uid, gid):
    """Translate only this private disk-backed campaign, outside its canonical tree."""
    base = Path(tempfile.mkdtemp(prefix='tfm-protected-', dir='/tmp'))
    mount = base / 'view'
    mount.mkdir()
    mapping = f'u:{uid}:{os.geteuid()}:1 g:{gid}:{os.getegid()}:1'
    try:
        _call((*_SUDO, '/usr/bin/mount', '--bind', '-o', 'X-mount.idmap=' + mapping,
               '--', str(root), str(mount)))
        policy.require(workspace._campaign_mounts(mount) == {mount}, 'Invalid campaign bridge mount')
        yield mount
    finally:
        if mount in workspace._campaign_mounts(mount):
            _call((*_SUDO, '/usr/bin/umount', '--', str(mount)))
        policy.require(not workspace._campaign_mounts(mount), 'Campaign bridge was not removed')
        # Never recursively remove a path that held a campaign bind mount.
        mount.rmdir()
        base.rmdir()


def _slice_command(name, label):
    return (*_SUDO, '/usr/bin/busctl', '--system', '--allow-interactive-authorization=no',
            '--timeout=5s', 'call', 'org.freedesktop.systemd1', '/org/freedesktop/systemd1',
            'org.freedesktop.systemd1.Manager', 'StartTransientUnit', 'ssa(sv)a(sa(sv))',
            name, 'fail', '4', 'Description', 's', label, 'StopWhenUnneeded', 'b', 'false',
            'MemoryAccounting', 'b', 'true', 'MemorySwapMax', 't', '0', '0')


def _service_command(request, bridge, request_path, gid, duration):
    root = Path(request['configuration']['root'])
    # Bind mounts preserve the canonical paths used by Delta, Bronze and Silver.
    code = workspace.PROJECT_ROOT / 'src'
    venv = workspace.PROJECT_ROOT / '.venv'
    interpreter = Path(supervisor._interpreter()).resolve(strict=True)
    # A user-installed interpreter and its symlink aliases are under the same runtime parent.
    paths = (code, venv, interpreter.parents[2]) if interpreter.is_relative_to(Path.home()) else (code, venv)
    policy.require(all(not re.search(r'[\s:%\\]', str(path)) for path in (*paths, root, bridge)),
                   'Unsupported protected bind path')
    binding = [f'{bridge}:{root}', *(str(path) for path in paths)]
    outputs = [f'{bridge / name}:{root / name}' for name in workspace.PROTECTED_OUTPUTS]
    command = ('import sys; sys.path[:0] = sys.argv[1:3]; '
               'from tfm_lakehouse.protected_execution_worker import main; main(sys.argv[3])')
    return (*_SUDO, '/usr/bin/systemd-run', '--system', '--no-ask-password',
            '--job-mode=fail', '--expand-environment=no', '--wait', '--pipe',
            f'--unit={request["unit"]}', f'--slice={request["slice"]}', f'--description={request["label"]}',
            '-p', f'User={request["uid"]}', '-p', f'Group={gid}', '-p', 'Type=exec',
            '-p', 'Delegate=no', '-p', 'CollectMode=inactive', '-p', 'RemainAfterExit=yes',
            '-p', 'CapabilityBoundingSet=', '-p', 'AmbientCapabilities=', '-p', 'NoNewPrivileges=yes',
            '-p', 'ProtectControlGroups=yes', '-p', 'ProtectSystem=strict', '-p', 'ProtectHome=tmpfs',
            '-p', 'PrivateTmp=yes', '-p', 'PrivateNetwork=yes', '-p', 'PrivateDevices=yes',
            '-p', 'ProtectProc=invisible', '-p', 'RestrictNamespaces=yes',
            '-p', 'InaccessiblePaths=-/run/dbus/system_bus_socket -/run/systemd/private -/run/user -/mnt',
            '-p', 'BindReadOnlyPaths=' + ' '.join(binding), '-p', 'BindPaths=' + ' '.join(outputs),
            '-p', f'MemoryMax={policy.MEMORY_MAX}', '-p', 'MemorySwapMax=0', '-p', 'OOMPolicy=continue',
            '-p', f'RuntimeMaxSec={duration}s', '-p', 'TimeoutStopSec=30s', '-p', 'KillMode=control-group',
            '--', supervisor._interpreter(), '-I', '-B', '-S', '-c', command, str(code),
            str(venv / 'lib/python3.11/site-packages'), str(request_path))


def _control_dir(path):
    entries = linux._memory_mounts()[2]
    mounts = [entry for entry in entries if str(entry[0]) == '/' and entry[1] == _GROUP_ROOT]
    policy.require(len(mounts) == 1, 'Unified cgroup hierarchy is not fully visible')
    return linux._group_directory(path, mounts[0][2]), mounts[0][2]


def _account(path):
    directory, mount = _control_dir(path)
    with directory as fd:
        functions = {'memory.current': 'memory_current', 'memory.peak': 'memory_peak',
                     'memory.swap.current': 'swap_current', 'memory.swap.max': 'swap_max'}
        result = {key: int(linux._control(fd, source, mount)) for source, key in functions.items()}
        for source, key in (('memory.events', 'memory_events'), ('memory.swap.events', 'swap_events'),
                            ('cgroup.events', 'cgroup_events')):
            result[key] = {name: int(value) for name, value in
                           (line.split() for line in linux._control(fd, source, mount).splitlines())}
        result['pids_current'] = int(linux._control(fd, 'pids.current', mount))
        raw_limit = linux._control(fd, 'memory.max', mount)
        result['domain_memory_max'] = None if raw_limit == 'max' else int(raw_limit)
        result['identity'] = [os.fstat(fd).st_dev, os.fstat(fd).st_ino]
    return result


def _scopes(slice_path, workload_current):
    system, failures = linux.system_memory()
    policy.require(not failures and system['memory'] is not None, 'Cannot measure Linux VM memory')
    scopes = [{'scope': 'host', 'used': system['memory']['used_bytes'],
               'limit': system['memory']['total_bytes']}]
    for path in reversed((slice_path, *slice_path.parents)):
        if not path.is_relative_to(_GROUP_ROOT):
            continue
        directory, mount = _control_dir(path)
        member = '/' + path.relative_to(_GROUP_ROOT).as_posix() if path != _GROUP_ROOT else '/'
        with directory as fd:
            group = linux._read_cgroup_controls(2, fd, path, Path(member), Path('/'), mount)
        policy.require(path == _GROUP_ROOT or group['status'] == 'valid',
                       f'Ancestor memory controller unavailable: {member}')
        if group['status'] == 'valid':
            scopes.append({'scope': member, 'used': group['used_bytes'], 'limit': group['limit_bytes']})
    return [*scopes, {'scope': 'workload', 'used': workload_current, 'limit': policy.MEMORY_MAX}]


def _storage(root, root_fd, tmp_identity):
    policy.require((os.stat('/tmp').st_dev, os.statvfs('/tmp').f_fsid) == tmp_identity,
                   'Workload temporary filesystem differs')
    campaign = linux.filesystem(root_fd)
    tmp = linux.temporary_filesystem()
    tree = linux.campaign_storage(root, root_fd)
    result = policy.Storage(tree['allocated_bytes'], campaign['available_bytes'],
                            tmp['used_bytes'], tmp['available_bytes'])
    result.verify()
    return vars(result)


def _rss(path):
    """A best-effort sample; lifetime gaps have no effect on operational safety."""
    try:
        pids = (path / 'cgroup.procs').read_text().split()
        group = '0::/' + path.relative_to(_GROUP_ROOT).as_posix()
        pages = 0
        for value in pids:
            pid = int(value)
            proc = Path('/proc') / value
            before = supervisor.read_process_identity(pid)
            if (proc / 'cgroup').read_text().strip() != group:
                return None
            pages += int((proc / 'statm').read_text().split()[1])
            if ((proc / 'cgroup').read_text().strip() != group
                    or supervisor.read_process_identity(pid) != before):
                return None
        if pids and set(pids) == set((path / 'cgroup.procs').read_text().split()):
            return pages * os.sysconf('SC_PAGE_SIZE')
    except (OSError, ValueError, IndexError, supervisor.SupervisorError):
        pass
    return None


def _manager_identity(state, request, ready):
    policy.require(_owned(state, request['label']) and state['ControlGroup'] == request['cgroup']
                   and state['MainPID'] == str(ready['pid']) and state['InvocationID'] == ready['invocation_id']
                   and re.fullmatch('[a-f0-9]{32}', ready['invocation_id'])
                   and state['Delegate'] == 'no' and state['NoNewPrivileges'] == 'yes'
                   and state['ProtectControlGroups'] == 'yes' and state['KillMode'] == 'control-group'
                   and state['MemoryMax'] == str(policy.MEMORY_MAX) and state['MemorySwapMax'] == '0',
                   'Managed workload identity or mandatory controls differ')
    pid = ready['pid']
    first = supervisor.read_process_identity(pid)
    proc = Path(f'/proc/{pid}')
    uid = re.search(r'^Uid:\s+(\d+)\s+(\d+)\s+(\d+)\s+(\d+)$',
                    (proc / 'status').read_text(), re.MULTILINE)
    policy.require(uid and set(uid.groups()) == {str(request['uid'])}
                   and (proc / 'cgroup').read_text().strip() == '0::' + request['cgroup']
                   and ready['mount_namespace'] != os.stat('/proc/self/ns/mnt').st_ino
                   and ready['request_sha256'] == supervisor._digest(request)
                   and ready['control_protection_verified'] is True
                   and ready['uid'] == request['uid'] and ready['cgroup'] == request['cgroup']
                   and supervisor.read_process_identity(pid) == first,
                   'Protected worker identity changed before release')
    return first.start_ticks


def _cleanup(unit, label, directory, *, invocation=None, slice_unit=False):
    state = _show(unit)
    if _unused(state) and not directory.exists():
        return
    policy.require(_owned(state, label) and (invocation is None or state['InvocationID'] == invocation),
                   f'Refusing to stop an unowned unit or invocation: {unit}')
    policy.require(state['ControlGroup'] in ('', '/' + directory.relative_to(_GROUP_ROOT).as_posix()),
                   f'Refusing to stop a unit outside its expected cgroup: {unit}')
    if slice_unit:
        policy.require(not any(path.is_dir() for path in directory.iterdir())
                       and _account(directory)['cgroup_events']['populated'] == 0,
                       'Protected slice still has descendants')
    _call((*_SUDO, *_CTL, 'stop', '--', unit), timeout=40)
    state = _show(unit)
    if state.get('ActiveState') == 'failed':
        policy.require(_owned(state, label) and (invocation is None or state['InvocationID'] == invocation)
                       and state['ControlGroup'] in ('', '/' + directory.relative_to(_GROUP_ROOT).as_posix()),
                       f'Refusing to reset an unowned unit or invocation: {unit}')
        _call((*_SUDO, *_CTL, 'reset-failed', '--', unit))
    _wait(lambda: True if _unused(_show(unit)) and not directory.exists() else None, 5,
          f'Unit removal was not confirmed: {unit}')


def _read_ready(scratch):
    with supervisor._directory(scratch) as fd:
        try:
            return supervisor._read_record(fd, 'ready.json')
        except FileNotFoundError:
            return None


def _check_domain(path, accounting):
    policy.require(path.stat().st_uid == 0 and accounting['identity'] == _mapping(path)
                   and not path.stat().st_mode & 0o022
                   and all((path / field).stat().st_uid == 0
                           and not (path / field).stat().st_mode & 0o022
                           for field in ('cgroup.procs', 'memory.max', 'memory.swap.max')),
                   'Cgroup controls are not independently owned')


def _observe_execution(request, workload_path, expected_identity, slice_path):
    state = _show(request['unit'], timeout=0.8)
    if state.get('SubState') != 'exited' and state.get('ActiveState') == 'active':
        try:
            policy.require(_mapping(workload_path) == expected_identity
                           and (workload_path / 'memory.max').read_text().strip() == str(policy.MEMORY_MAX)
                           and (workload_path / 'memory.swap.max').read_text().strip() == '0',
                           'Workload boundary or kernel limit changed')
        except FileNotFoundError:
            # The manager may prune the leaf after exit. The retained slice still
            # supplies accounting and independent evidence of an empty boundary.
            state = _show(request['unit'], timeout=0.4)
            policy.require(state.get('SubState') == 'exited',
                           'Workload cgroup disappeared before verified exit')
    accounting = _account(slice_path)
    return state, accounting, _scopes(slice_path, accounting['memory_current'])


def _collect(request, proc, scratch, slice_path, workload_path, baseline, start, campaign_start,
             root, root_fd, fd, invocations):
    def readiness():
        policy.require(proc.poll() is None, 'Managed workload launcher failed before readiness')
        current = _account(slice_path)
        policy.check_memory(_scopes(slice_path, current['memory_current']))
        return _read_ready(scratch)

    ready = _wait(lambda: sampling.bounded_evidence(lambda _: readiness()), 25,
                  'Protected worker did not report readiness')
    state = _show(request['unit'])
    start_ticks = _manager_identity(state, request, ready)
    invocations['workload'] = state['InvocationID']
    policy.require((workload_path / 'cgroup.procs').read_text().split() == [str(ready['pid'])],
                   'Unexpected descendants before workload release')
    workload = _account(workload_path)
    _check_domain(workload_path, workload)
    policy.require(workload['domain_memory_max'] == policy.MEMORY_MAX and workload['swap_max'] == 0,
                   'Kernel memory limits differ from the managed request')
    policy.require([p.name for p in slice_path.iterdir() if p.is_dir()] == [request['unit']],
                   'Unexpected cgroup in the protected slice')
    admission = _scopes(slice_path, workload['memory_current'])
    policy.check_memory(admission, admission=True)
    tmp_identity = ready['tmp_device'], ready['tmp_filesystem']
    first_storage = sampling.bounded_evidence(lambda _, pinned: _storage(root, pinned, tmp_identity), root_fd)
    released = time.monotonic_ns()
    release = {
        'identity': ready, 'start_ticks': start_ticks, 'slice': baseline['identity'],
        'workload': workload['identity'], 'memory_max': workload['domain_memory_max'],
        'swap_max': workload['swap_max'], 'released_ns': released,
        'slice_invocation_id': invocations['slice'],
    }
    sampling.bounded_evidence(lambda _, pinned: supervisor._write_record(pinned, 'release.json', release), fd)
    proc.stdin.write(supervisor._digest(ready).encode() + b'\n')
    proc.stdin.close()
    rss = []
    samples = []
    storage_samples = [{'monotonic_ns': released, **first_storage}]
    rss_work = None

    while True:
        current, observed, scopes = sampling.bounded_evidence(
            lambda _: _observe_execution(request, workload_path, workload['identity'], slice_path))
        now = time.monotonic_ns()
        policy.require(now - start < limits.OPERATION_STOP_SECONDS * _NS
                       and now - campaign_start < limits.CAMPAIGN_STOP_SECONDS * _NS,
                       'Protected execution deadline reached')
        policy.require(_owned(current, request['label']) and current['InvocationID'] == ready['invocation_id'],
                       'Workload invocation changed')
        policy.require(observed['identity'] == baseline['identity'], 'Protected slice changed')
        observed['memory_max'] = policy.MEMORY_MAX
        policy.check_accounting(baseline, observed)
        warning = policy.check_memory(scopes)
        sample = {'monotonic_ns': now, 'scopes': scopes, 'warning': warning}
        previous = samples[-1]['monotonic_ns'] if samples else released
        policy.require(now - previous <= 2 * _NS,
                       'Mandatory memory observation cadence exceeded')
        samples.append(sample)
        if now - storage_samples[-1]['monotonic_ns'] >= 5 * _NS:
            policy.require(now - storage_samples[-1]['monotonic_ns'] < 10 * _NS,
                           'Mandatory storage observation cadence exceeded')
            observed_storage = sampling.bounded_evidence(
                lambda _, pinned: _storage(root, pinned, tmp_identity), root_fd)
            storage_samples.append({'monotonic_ns': time.monotonic_ns(), **observed_storage})
        if current.get('SubState') == 'exited' or current.get('ActiveState') in ('failed', 'inactive'):
            policy.require(current.get('Result') == 'success' and current.get('SubState') == 'exited'
                           and current['MainPID'] == '0' and current['ExecMainPID'] == str(ready['pid'])
                           and current['ExecMainCode'] == '1' and current['ExecMainStatus'] == '0'
                           and observed['cgroup_events']['populated'] == 0 and observed['pids_current'] == 0,
                           'Application exit or protected group cleanup failed')
            break
        policy.require(current.get('ActiveState') == 'active', 'Workload unit is no longer active')
        if rss_work is not None and rss_work.done.is_set():
            if rss_work.result is not None:
                rss.append(rss_work.result)
            rss_work = None
        if rss_work is None:
            try:
                rss_work = sampling._submit('process', lambda _: _rss(workload_path))
            except OSError:
                pass
        time.sleep(max(0, 0.8 - (time.monotonic_ns() - now) / _NS))
    final_storage = sampling.bounded_evidence(lambda _, pinned: _storage(root, pinned, tmp_identity), root_fd)
    ended = time.monotonic_ns()
    policy.require(ended - storage_samples[-1]['monotonic_ns'] < 10 * _NS
                   and ended - now <= 2 * _NS
                   and ended - start < limits.OPERATION_STOP_SECONDS * _NS
                   and ended - campaign_start < limits.CAMPAIGN_STOP_SECONDS * _NS,
                   'Terminal safety observation exceeded its deadline')
    storage_samples.append({'monotonic_ns': ended, **final_storage})
    return {
        'identity': {'unit': request['unit'], 'slice': request['slice'], 'invocation_id': ready['invocation_id'],
                     'slice_invocation_id': invocations['slice'],
                     'pid': ready['pid'], 'uid': ready['uid'], 'start_ticks': start_ticks,
                     'cgroup': request['cgroup'], 'mount_namespace': ready['mount_namespace'],
                     'tmp_device': tmp_identity[0], 'tmp_filesystem': tmp_identity[1]},
        'isolation': {'verified': True, 'empty': True, 'manager_exit': 0},
        'exit': {key: current[key] for key in ('InvocationID', 'Result', 'ExecMainPID', 'ExecMainCode',
                                               'ExecMainStatus', 'MainPID', 'SubState')},
        'timing': {'start_ns': start, 'campaign_start_ns': campaign_start, 'end_ns': ended,
                   'released_ns': released},
        'admission': admission, 'observations': samples,
        'storage': storage_samples, 'baseline': baseline, 'terminal': observed, 'rss': rss,
    }


def _finish(request, process, service_attempted, paths, invocations):
    """Attempt each release independently and keep the original failure."""
    unit, slice_name, label = (request[key] for key in ('unit', 'slice', 'label'))
    workload_path, slice_path = paths
    primary = sys.exception()
    errors = []

    def attempt(action):
        try:
            action()
        except Exception as error:
            errors.append(error)

    if process is not None:
        attempt(process.stdin.close)
    if service_attempted:
        attempt(lambda: _cleanup(unit, label, workload_path, invocation=invocations.get('workload')))
    attempt(lambda: _cleanup(slice_name, label, slice_path, invocation=invocations.get('slice'),
                             slice_unit=True))
    if process is not None:
        def reap_launcher():
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.send_signal(signal.SIGTERM)
                process.wait(timeout=5)

        attempt(reap_launcher)
    for name, directory in ((unit, workload_path), (slice_name, slice_path)):
        if name != unit or service_attempted:
            attempt(lambda: policy.require(_unused(_show(name)) and not directory.exists(),
                                           f'Unit reappeared after the launcher exited: {name}'))
    if errors:
        first = primary or errors.pop(0)
        for error in errors:
            supervisor._note(first, 'Protected cleanup failed', error)
        if primary is None:
            raise first


def run(campaign, evidence, configuration, workload_user):
    """Run a fresh synthetic reservation. No admission or evidence can be supplied by callers."""
    user = pwd.getpwnam(workload_user)
    policy.require(os.geteuid() != 0 and user.pw_uid not in (0, os.geteuid())
                   and user.pw_shell in ('/usr/sbin/nologin', '/sbin/nologin', '/bin/false')
                   and set(os.getgrouplist(user.pw_name, user.pw_gid)) == {user.pw_gid},
                   'An existing dedicated non-login workload identity is required')
    root = campaign.root
    for name in ('gold', 'contextual-captures', 'contextual-capture-bindings', 'evidence/workload'):
        (root / name).mkdir(mode=0o700)
    scratch = root / 'evidence' / 'workload'
    label = 'Protected synthetic execution ' + secrets.token_hex(16)
    suffix = label.rsplit(' ', 1)[1]
    slice_name, unit = f'system-tfmexecution{suffix}.slice', f'tfm-execution-{suffix}.service'
    slice_path = _GROUP_ROOT / 'system.slice' / slice_name
    workload_path = slice_path / unit
    request = {
        'contract_version': 1, 'configuration': configuration, 'uid': user.pw_uid,
        'coordinator_uid': os.geteuid(), 'label': label, 'slice': slice_name, 'unit': unit,
        'cgroup': '/' + workload_path.relative_to(_GROUP_ROOT).as_posix(),
        'mounts': {str(path): _mapping(path) for path in (root, *(root / n for n in workspace.PROTECTED_OUTPUTS))},
    }
    request_path = evidence / 'protected-request.json'
    policy.require(all(_unused(_show(name)) and not path.exists()
                       for name, path in ((slice_name, slice_path), (unit, workload_path))),
                   'Protected unit name already exists')
    with supervisor._directory(evidence) as fd, linux.campaign_directory(root) as root_fd:
        supervisor._write_record(fd, request_path.name, request)
        campaign_start = sampling._campaign_clock(root_fd, time.monotonic_ns(), nonblocking=True)
        with _mapped_view(root, user.pw_uid, user.pw_gid) as bridge, (evidence / 'systemd.log').open('xb') as log:
            service_attempted = False
            process = None
            invocations = {}
            try:
                _call(_slice_command(slice_name, label))
                _wait(lambda: True if _owned(_show(slice_name), label) and slice_path.is_dir() else None,
                      5, 'Protected slice did not start')
                slice_state = _show(slice_name)
                policy.require(_owned(slice_state, label) and slice_state['ControlGroup'] ==
                               '/' + slice_path.relative_to(_GROUP_ROOT).as_posix()
                               and re.fullmatch('[a-f0-9]{32}', slice_state['InvocationID']),
                               'Protected slice identity differs')
                invocations['slice'] = slice_state['InvocationID']
                baseline = _account(slice_path)
                baseline['memory_max'] = policy.MEMORY_MAX
                _check_domain(slice_path, baseline)
                policy.require(baseline['cgroup_events']['populated'] == baseline['pids_current'] == 0
                               and not any(child.is_dir() for child in slice_path.iterdir()),
                               'Protected slice was populated before launch')
                policy.check_accounting(baseline, baseline)
                policy.check_memory(_scopes(slice_path, 0), admission=True)
                host_tmp = os.stat('/tmp').st_dev, os.statvfs('/tmp').f_fsid
                sampling.bounded_evidence(lambda _, pinned: _storage(root, pinned, host_tmp), root_fd)
                started = time.monotonic_ns()
                duration = min(limits.OPERATION_STOP_SECONDS,
                               (campaign_start + limits.CAMPAIGN_STOP_SECONDS * _NS - started) // _NS)
                policy.require(duration > 0, 'Campaign deadline reached before managed launch')
                service_attempted = True
                process = subprocess.Popen(_service_command(request, bridge, request_path, user.pw_gid, duration),
                                           stdin=subprocess.PIPE, stdout=log, stderr=log)
                result = _collect(request, process, scratch, slice_path, workload_path,
                                  baseline, started, campaign_start, root, root_fd, fd, invocations)
            finally:
                _finish(request, process, service_attempted, (workload_path, slice_path), invocations)
    result['isolation']['units_removed'] = True
    result['isolation']['bridge_removed'] = True
    return request, result
