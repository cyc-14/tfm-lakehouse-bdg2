"""Linux measurements for the restricted workload sampler."""

from contextlib import ExitStack, contextmanager
from dataclasses import asdict, dataclass, field
import os
from pathlib import Path, PurePosixPath
import re
import stat
import time

from tfm_lakehouse import resource_supervisor as supervisor
from tfm_lakehouse import scalability_workspace as workspace


class InvalidMeasurement(ValueError):
    """A kernel record or a measurement boundary is inconsistent."""


READ_ERRORS = (OSError, ValueError, IndexError, workspace.WorkspaceError)
EXIT_ERRORS = (FileNotFoundError, ProcessLookupError)
DEAD_STATES = (b'Z', b'X', b'x')
MUTABLE_IDENTITY_FIELDS = {'parent_pid', 'process_group'}


def issue(metric, error):
    status = 'invalid'
    if isinstance(error, FileNotFoundError):
        status = 'missing'
    elif isinstance(error, OSError):
        status = 'unavailable'
    return {
        'metric': metric,
        'status': status,
        'error': type(error).__name__,
        'errno': getattr(error, 'errno', None),
        'detail': str(error) if isinstance(error, InvalidMeasurement) else None,
        **getattr(error, '_observation_evidence', {}),
    }


@dataclass
class _MemberObservation:
    identity: supervisor.ProcessIdentity | None
    operation: str
    pidfd: int | None = None
    pidfd_bound: bool = False
    pidfd_exited: bool | None = None
    metrics: dict = field(default_factory=dict)
    membership: tuple | None = None
    complete_while_live: bool = False
    process_directory: int | None = None
    discovery_ns: int | None = None
    phase: str | None = None
    identity_transition: dict | None = None

    def poll_exit(self):
        self.pidfd_exited = None
        if self.pidfd is not None:
            self.pidfd_exited = supervisor._pidfd_exited(self.pidfd)
        return self.pidfd_exited

    def confirm_exit(self):
        try:
            self.poll_exit()
            return self.pidfd_bound and self.pidfd_exited and _confirmed_exit(self.identity, self.pidfd)
        except READ_ERRORS:
            return False

    def evidence(self):
        return {
            'operation': self.operation,
            'identity': asdict(self.identity) if self.identity is not None else None,
            'pidfd_acquired': self.pidfd is not None,
            'pidfd_bound': self.pidfd_bound,
            'pidfd_exited': self.pidfd_exited,
            'counters_complete': bool(self.metrics) and all(value is not None for value in self.metrics.values()),
            'membership_verified': self.membership is not None,
            'complete_while_live': self.complete_while_live,
        }

    def failure(self, metric, error, lifecycle='ambiguous'):
        evidence = {**issue(metric, error), **self.evidence(), 'lifecycle': lifecycle}
        if self.identity_transition is not None:
            evidence['identity_transition'] = self.identity_transition
        return evidence


def _uint(text):
    if not re.fullmatch(r'[0-9]{1,20}', text) or int(text) > 2**64 - 1:
        raise InvalidMeasurement('Expected a non-negative integer')
    return int(text)


class ProcessTracker:
    """Retain verified instances even when they leave the observed session."""

    def __init__(self):
        self.members = {}
        self.events = []
        self.suspects = ()
        self.terminal_observations = []

    def inspect(self, identities, states, failures, *, terminal_times=None, phase=None, retire=None):
        skip = set()
        self.events = []
        for pid, (original, fd) in list(self.members.items()):
            current = identities.get(pid)
            try:
                exited = supervisor._pidfd_exited(fd)
            except OSError:
                self._problem(pid, 'ambiguous_pid', 'Verified pidfd cannot be polled', failures)
                skip.add(pid)
                continue
            if current is not None and current.start_ticks != original.start_ticks:
                self._problem(pid, 'pid_reused', 'Observed PID was reused', failures, exited=exited)
                skip.add(pid)
                self._retire(pid, retire)
            elif not exited and current is not None and states[pid] in DEAD_STATES:
                skip.add(pid)
                self._terminal_pending(current, states[pid], failures,
                                       (terminal_times or {}).get(pid), phase)
            elif exited:
                skip.add(pid)
                try:
                    confirmed = current is None or (
                        current == original and states[pid] in DEAD_STATES and _pidfd_names(fd, pid))
                except READ_ERRORS:
                    confirmed = False
                self.events.append({'pid': pid, 'start_ticks': original.start_ticks, 'kind': 'exited'})
                if not confirmed:
                    self._problem(pid, 'ambiguous_pid', 'Process exit or identity is ambiguous', failures, exited=exited)
                self._retire(pid, retire)
            elif current is None:
                self._problem(pid, 'lost', 'Previously verified descendant is no longer observable', failures,
                              exited=exited)
            elif current.session_id != original.session_id:
                self._problem(pid, 'session_changed', 'Verified descendant changed session', failures,
                              exited=exited, session_id=current.session_id, process_group=current.process_group)
                skip.add(pid)
            elif current.process_group != original.process_group:
                self.events.append({'pid': pid, 'start_ticks': original.start_ticks, 'kind': 'group_changed',
                                    'previous_process_group': original.process_group,
                                    'process_group': current.process_group})
        return skip

    def _terminal_pending(self, current, state, failures, observed_ns, phase):
        pid = current.pid
        original, fd = self.members[pid]
        polls = [{'operation': 'inspection', 'monotonic_ns': time.monotonic_ns(),
                  'ready': False if fd is not None else None}]
        names, fdinfo_error = None, None
        if fd is not None:
            try:
                names = _pidfd_pids(fd)
            except READ_ERRORS as exc:
                fdinfo_error = issue('process_membership', exc)
        matched = fd is not None and current == original and names == [str(pid)]
        lifecycle = 'terminal_leader_pending' if matched else 'ambiguous'
        self.terminal_observations.append({
            **_MemberObservation(original, 'process_discovery', fd, matched, polls[0]['ready']).evidence(),
            'pid': pid, 'retained_identity': asdict(original), 'current_identity': asdict(current),
            'procfs_state': state.decode('ascii'), 'procfs_monotonic_ns': observed_ns, 'phase': phase,
            'original_pidfd': fd, 'fdinfo_pids': names, 'fdinfo_error': fdinfo_error,
            'pidfd_observations': polls, 'cgroup_verified': False, 'lifecycle': lifecycle,
            'rediscovery_started': False,
        })
        kind = 'terminal_leader_pending' if matched else 'ambiguous_pid'
        detail = ('Terminal thread-group leader without confirmed process exit' if matched
                  else 'Process exit or identity is ambiguous')
        self._problem(pid, kind, detail, failures, exited=False, lifecycle=lifecycle, bound=matched)

    def _corroborate_terminal(self, failure, deadline_ns):
        """Recheck a sole provisional fault using the same tracked descriptor."""
        if (failure.get('lifecycle') != 'terminal_leader_pending' or time.monotonic_ns() >= deadline_ns):
            return False
        terminal = self.terminal_observations[-1]
        identity, fd = self.members[failure['pid']]
        ready = None
        try:
            supervisor._check_io()
            ready = supervisor._pidfd_exited(fd)
        except READ_ERRORS as exc:
            terminal['corroboration_error'] = issue('process_membership', exc)
        terminal['pidfd_observations'].append({
            'operation': 'corroboration', 'monotonic_ns': time.monotonic_ns(), 'ready': ready})
        if ready is False:
            return False
        confirmed = False
        if ready:
            try:
                confirmed = _exit_matches_procfs(identity, fd)
            except READ_ERRORS as exc:
                terminal['corroboration_error'] = issue('process_membership', exc)
        terminal['confirmation_monotonic_ns'] = time.monotonic_ns()
        terminal['lifecycle'] = 'confirmed_exit' if confirmed else 'ambiguous'
        if not confirmed:
            failure['lifecycle'] = 'ambiguous'
        if confirmed and terminal['confirmation_monotonic_ns'] < deadline_ns:
            terminal['rediscovery_started'] = True
            return True
        return False

    def _problem(self, pid, kind, detail, failures, *, exited=None, lifecycle='ambiguous', bound=None, **event):
        original, fd = self.members[pid]
        self.events.append(dict(event, pid=pid, start_ticks=original.start_ticks, kind=kind))
        sample = _MemberObservation(original, 'process_discovery', fd, fd is not None if bound is None else bound,
                                    exited if fd is not None else None)
        failures.append(dict(sample.failure('process_membership', InvalidMeasurement(detail), lifecycle), pid=pid))

    def _retire(self, pid, retire):
        if retire is None:
            self._forget(pid)
        else:
            retire.append(pid)

    def _forget(self, pid):
        _, fd = self.members.pop(pid)
        if fd is not None:
            os.close(fd)

    def close(self):
        error = None
        for pid in list(self.members):
            try:
                self._forget(pid)
            except OSError as exc:
                if error is None:
                    error = exc
        if error is not None:
            raise error


def _process_snapshot(root, previous, tracker, discoveries=None, anchors=None):
    identities = {root.pid: root}
    states = {}
    terminal_times = {}
    failures = []
    supervisor._check_io()
    with os.scandir('/proc') as entries:
        for entry in entries:
            supervisor._check_io()
            if not entry.name.isdecimal() or int(entry.name) == root.pid:
                continue
            pid = int(entry.name)
            tracked = tracker.members.get(pid) if tracker is not None else None
            directory = None
            if anchors is not None and tracked is None:
                try:
                    # Keep the original procfs object across the numeric PID lookup.
                    directory = os.open(f'/proc/{pid}', os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
                except OSError:
                    # Without this anchor an unbound identity transition must fail closed.
                    pass
            try:
                identity, fields = supervisor._process_stat(pid)
                identities[pid] = identity
                if discoveries is not None and identity.session_id == root.session_id:
                    discoveries[pid] = (directory, time.monotonic_ns())
                    if directory is not None:
                        anchors.callback(os.close, directory)
                        directory = None
                if tracked is not None:
                    states[pid] = fields[0]
                    if fields[0] in DEAD_STATES:
                        terminal_times[pid] = time.monotonic_ns()
            except READ_ERRORS as exc:
                if isinstance(exc, EXIT_ERRORS) and pid not in previous and tracked is None:
                    continue
                original, fd = tracked if tracked is not None else (previous.get(pid), None)
                sample = _MemberObservation(original, 'process_discovery', fd, fd is not None)
                # Discovery lacks the current sample even if inspect() can later prove exit.
                confirmed = isinstance(exc, EXIT_ERRORS) and sample.confirm_exit()
                lifecycle = 'confirmed_exit' if confirmed else 'ambiguous'
                failures.append(dict(sample.failure('process_membership', exc, lifecycle), pid=pid))
            finally:
                if directory is not None:
                    os.close(directory)

    # A new session cannot be joined from outside. Descendants in it may
    # change group or be reparented. A visible descendant outside it is
    # evidence of incomplete coverage, even if it was never sampled.
    members = {pid: identity for pid, identity in identities.items()
               if identity.session_id == root.session_id}
    children = {}
    for pid, identity in identities.items():
        if pid != root.pid:
            children.setdefault(identity.parent_pid, []).append(pid)
    pending = list(members)
    visited = set(members)
    while pending:
        for pid in children.get(pending.pop(), ()):
            if pid not in visited:
                visited.add(pid)
                pending.append(pid)
    escaped = visited.difference(members)
    escaped.update(pid for pid, old in previous.items()
                   if pid in identities and identities[pid].start_ticks == old.start_ticks
                   and pid not in members)
    if escaped:
        failures.append(issue('process_membership',
                              InvalidMeasurement('Descendant outside the verified session')))
    suspects = tuple(identities[pid] for pid in sorted(escaped))
    return identities, states, terminal_times, members, suspects, failures


def _discover(root, previous, tracker=None, *, outside_session=None, phase=None, deadline_ns=None,
              discoveries=None, anchors=None):
    # Defer descriptor retirement until the process set has been established.
    # A corroborated exit permits a fresh scan, never reuse of provisional data.
    if tracker is not None:
        tracker.terminal_observations.clear()
    for pass_number in (1, 2):
        identities, states, terminal_times, members, suspects, failures = _process_snapshot(
            root, previous, tracker, discoveries, anchors)
        retire = []
        if tracker is not None:
            for pid in tracker.inspect(identities, states, failures, terminal_times=terminal_times,
                                       phase=phase, retire=retire):
                members.pop(pid, None)
            if (pass_number == 1 and deadline_ns is not None and len(failures) == 1
                    and tracker._corroborate_terminal(failures[0], deadline_ns)):
                if discoveries is not None:
                    anchors.close()
                    discoveries.clear()
                continue
            tracker.suspects = suspects
            for pid in retire:
                tracker._forget(pid)
        break
    if outside_session is not None:
        outside_session.extend(suspects)
    return members, failures


def _membership(pid):
    entries = []
    supervisor._check_io()
    for line in Path(f'/proc/{pid}/cgroup').read_text(encoding='utf-8').splitlines():
        index, controllers, path = line.split(':', 2)
        if controllers and 'memory' in controllers.split(','):
            entries.append((1, _cgroup_path(path)))
        elif index == '0' and not controllers:
            entries.append((2, _cgroup_path(path)))
    for version in (1, 2):
        paths = [path for kind, path in entries if kind == version]
        if len(paths) > 1:
            raise InvalidMeasurement('Ambiguous process memory cgroup')
        if paths:
            return version, paths[0]
    raise InvalidMeasurement('Memory cgroup membership unavailable')


def _pidfd_pids(fd):
    supervisor._check_io()
    lines = Path(f'/proc/self/fdinfo/{fd}').read_bytes().splitlines()
    return [line.partition(b':')[2].strip().decode('ascii') for line in lines if line.startswith(b'Pid:')]


def _pidfd_names(fd, pid):
    """Check that a descriptor names this PID in the same procfs view as stat."""
    return _pidfd_pids(fd) == [str(pid)]


def _corroborate_attributes(sample, current, fields):
    original = sample.identity
    old, new = asdict(original), asdict(current)
    changed = [key for key, value in old.items() if new[key] != value]
    detail = {'discovered': old, 'observed': new, 'mismatching_fields': changed,
              'phase': sample.phase, 'process_state': fields[0].decode('ascii'),
              'discovery_monotonic_ns': sample.discovery_ns, 'observed_monotonic_ns': time.monotonic_ns(),
              'procfs_anchor': sample.process_directory is not None, 'pidfd_bound_before': sample.pidfd_bound,
              'pidfd_ready_before_read': sample.pidfd_exited, 'corroborated': False}
    sample.identity_transition = detail
    error = InvalidMeasurement('Process identity changed during sampling')
    fd, directory = sample.pidfd, sample.process_directory
    if (original.pid == original.session_id or fd is None or fields[0] in DEAD_STATES
            or not set(changed) <= MUTABLE_IDENTITY_FIELDS or (not sample.pidfd_bound and directory is None)):
        raise error
    if not _pidfd_names(fd, original.pid):
        raise error
    if sample.pidfd_bound:
        verified, stat_fields = supervisor._process_stat(original.pid)
    else:
        # A fresh read through the directory opened before discovery cannot
        # resolve a recycled numeric PID. A live matching pidfd ties both views.
        supervisor._check_io()
        with os.fdopen(os.open('stat', os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC,
                               dir_fd=directory), 'rb') as stream:
            verified, stat_fields = supervisor._parse_process_stat(original.pid, stream.read())
    detail.update(corroboration_identity=asdict(verified), corroboration_state=stat_fields[0].decode('ascii'),
                  corroboration_monotonic_ns=time.monotonic_ns(), pidfd_ready_after_read=sample.poll_exit())
    if verified != current or stat_fields[0] in DEAD_STATES or detail['pidfd_ready_after_read']:
        raise error
    detail['corroborated'] = True
    detail['corroborated_monotonic_ns'] = time.monotonic_ns()
    sample.identity = current
    sample.pidfd_bound = True
    return stat_fields


def _read_member(sample, *, track_completion):
    identity, pidfd = sample.identity, sample.pidfd
    sample.operation = 'initial_pidfd_poll'
    if sample.poll_exit():
        raise ProcessLookupError('Process exited before observing its resources')
    sample.operation = 'initial_procfs'
    pid = identity.pid
    current, fields = supervisor._process_stat(pid)
    if current != identity:
        fields = _corroborate_attributes(sample, current, fields)
        identity = sample.identity
    if fields[0] in DEAD_STATES:
        raise ProcessLookupError('Process exited during sampling')
    if pidfd is not None and not sample.pidfd_bound:
        sample.operation = 'pidfd_binding'
        named = _pidfd_names(pidfd, pid)
        if sample.poll_exit() or not named:
            raise InvalidMeasurement('Process descriptor could not be bound to the identity')
        sample.pidfd_bound = True

    failures = []
    sample.operation = 'initial_counters'
    for metric, fields_to_read, units in (
        ('rss_bytes', (21,), os.sysconf('SC_PAGE_SIZE')),
        ('cpu_ticks', (11, 12), 1),
    ):
        try:
            if units <= 0:
                raise InvalidMeasurement('Invalid kernel measurement unit')
            sample.metrics[metric] = units * sum(_uint(fields[field].decode('ascii')) for field in fields_to_read)
        except READ_ERRORS as exc:
            sample.metrics[metric] = None
            failures.append((metric, exc, sample.operation))
    sample.operation = 'cgroup_membership'
    try:
        first = _membership(pid)
        if first != _membership(pid):
            raise InvalidMeasurement('Process moved between memory cgroups')
        sample.membership = first
    except READ_ERRORS as exc:
        failures.append(('cgroup_membership', exc, sample.operation))

    if track_completion and sample.pidfd_bound and sample.membership is not None and not failures:
        # Seal the complete observation while the same process, session and
        # descriptor are live. A later exit cannot repair a missing seal.
        sample.operation = 'measurement_revalidation'
        sample.pidfd_exited = None
        _recheck_member(identity, pidfd)
        sample.pidfd_exited = False
        sample.complete_while_live = True
    diagnostics = [dict(sample.failure(metric, error), operation=operation)
                   for metric, error, operation in failures]
    return diagnostics


def _finish_member(sample, tracker, *, leader):
    """Separate a rejected observation from any counter or membership diagnostics."""
    pidfd = sample.pidfd
    try:
        failures = _read_member(sample, track_completion=tracker is not None and not leader)
    except EXIT_ERRORS as exc:
        return _member_loss(sample, tracker, leader, exc), []
    try:
        sample.operation = 'identity_revalidation'
        sample.pidfd_exited = None
        _recheck_member(sample.identity, pidfd)
    except EXIT_ERRORS as exc:
        loss = _member_loss(sample, tracker, leader, exc)
        return loss, failures
    return None, failures


def _member_loss(sample, tracker, leader, exc):
    confirmed = not leader and sample.confirm_exit()
    lifecycle = 'confirmed_exit' if confirmed else 'ambiguous'
    preserve = confirmed and sample.complete_while_live and tracker is not None
    if confirmed and tracker is not None:
        tracker.events.append(dict(sample.failure('process_membership', exc, lifecycle),
                                   pid=sample.identity.pid, start_ticks=sample.identity.start_ticks,
                                   kind='exited_during_member_sample', retained_measurements=preserve))
    return None if preserve else sample.failure('process_membership', exc, lifecycle)


def _recheck_member(identity, pidfd=None):
    current, fields = supervisor._process_stat(identity.pid)
    if current != identity:
        raise InvalidMeasurement('Process identity changed during sampling')
    if fields[0] in DEAD_STATES or supervisor._pidfd_exited(pidfd):
        raise ProcessLookupError('Process exited during sampling')


def _confirmed_exit(identity, pidfd):
    """Require the original pidfd and reject a reused or ambiguous /proc PID."""
    if pidfd is None or not supervisor._pidfd_exited(pidfd):
        return False
    return _exit_matches_procfs(identity, pidfd)


def _exit_matches_procfs(identity, pidfd):
    """Revalidate the identity after the original descriptor signals exit."""
    try:
        current, fields = supervisor._process_stat(identity.pid)
    except EXIT_ERRORS:
        return True
    return current == identity and fields[0] in DEAD_STATES and _pidfd_names(pidfd, identity.pid)


def _check_leader(root, pidfd, *, final):
    operation = 'leader_revalidation' if final else 'leader_verification'
    sample = _MemberObservation(root, operation, pidfd, pidfd is not None)
    try:
        if sample.poll_exit() or supervisor._process_stat(root.pid)[0] != root:
            state = 'changed during sampling' if final else 'is unavailable'
            raise InvalidMeasurement(f'Verified session leader {state}')
        if final:
            _recheck_member(root, pidfd)
    except READ_ERRORS as exc:
        exc._observation_evidence = dict(sample.evidence(), lifecycle='ambiguous', pid=root.pid)
        raise


def processes(root, pidfd, previous, tracker=None, *, phase=None, deadline_ns=None):
    discoveries = {}
    with ExitStack() as anchors:
        members, failures = _discover(root, previous, tracker, phase=phase, deadline_ns=deadline_ns,
                                      discoveries=discoveries, anchors=anchors)
        return _measure_members(root, pidfd, previous, tracker, members, failures, discoveries, phase)


def _measure_members(root, pidfd, previous, tracker, members, failures, discoveries, phase):
    observed = {}
    memberships = {}
    # Check the session leader on both sides of the scan before returning any
    # measurement. Without its identity a reused numeric session proves nothing.
    _check_leader(root, pidfd, final=False)
    for pid, identity in sorted(members.items()):
        leader = pid == root.pid
        tracked = tracker.members.get(pid) if tracker is not None else None
        fd = pidfd if leader else tracked[1] if tracked is not None else None
        local_fd = not leader and tracked is None
        sample = _MemberObservation(identity, 'identity_verification', fd, fd is not None)
        sample.process_directory, sample.discovery_ns = discoveries.get(pid, (None, None))
        sample.phase = phase
        try:
            if pid in previous and previous[pid].start_ticks != identity.start_ticks:
                raise InvalidMeasurement('Observed PID was reused')
            if local_fd:
                sample.operation = 'pidfd_acquisition'
                sample.pidfd = supervisor._optional_pidfd(pid)
            loss, errors = _finish_member(sample, tracker, leader=leader)
            failures.extend(dict(error, pid=pid) for error in errors)
            if loss is not None:
                failures.append(dict(loss, pid=pid))
                continue
            identity = sample.identity
            if not leader and tracker is not None:
                tracker.members[pid] = (identity, sample.pidfd)
                local_fd = False
                if sample.identity_transition is not None:
                    tracker.events.append({'kind': 'process_attributes_changed', 'pid': pid,
                                           'membership_verified': sample.membership is not None,
                                           **sample.identity_transition})
            observed[identity] = sample.metrics
            if sample.membership is not None:
                memberships[identity] = sample.membership
        except READ_ERRORS as exc:
            failures.append(dict(sample.failure('process_membership', exc), pid=pid))
        finally:
            if local_fd and sample.pidfd is not None:
                # Closing can fail. Keep the original error and never retry a close.
                try:
                    os.close(sample.pidfd)
                except OSError as exc:
                    failures.append(dict(sample.failure('process_membership', exc), pid=pid,
                                         operation='pidfd_close'))
    _check_leader(root, pidfd, final=True)
    return observed, memberships, failures


def system_memory():
    supervisor._check_io()
    data = Path('/proc/meminfo').read_text(encoding='ascii').splitlines()
    result = {'scope': 'shared_system', 'memory': None, 'swap': None}
    failures = []
    for name, total, remaining in (
        ('memory', 'MemTotal', 'MemAvailable'), ('swap', 'SwapTotal', 'SwapFree'),
    ):
        try:
            values = {}
            for line in data:
                key, _, contents = line.partition(':')
                if key in (total, remaining):
                    fields = contents.split()
                    if key in values or len(fields) != 2 or fields[1] != 'kB':
                        raise InvalidMeasurement('Invalid /proc/meminfo field')
                    values[key] = _uint(fields[0]) * 1024
            if total not in values or remaining not in values:
                raise FileNotFoundError('Required /proc/meminfo field unavailable')
            if values[remaining] > values[total] or (name == 'memory' and not values[total]):
                raise InvalidMeasurement('Inconsistent /proc/meminfo capacities')
            result[name] = {'total_bytes': values[total], 'available_bytes': values[remaining],
                            'used_bytes': values[total] - values[remaining]}
        except READ_ERRORS as exc:
            failures.append(issue('system_' + name, exc))
    return result, failures


def _cgroup_path(value):
    path = PurePosixPath(value)
    if path.root != '/' or '..' in path.parts or str(path) != value:
        raise InvalidMeasurement('Invalid cgroup path')
    return path


def _mount_path(value):
    return re.sub(r'\\([0-7]{3})', lambda match: chr(int(match[1], 8)), value)


def _memory_mounts():
    mounts = {1: [], 2: []}
    supervisor._check_io()
    for line in Path('/proc/self/mountinfo').read_text(encoding='utf-8').splitlines():
        raw_mount, raw_filesystem = line.split(' - ', 1)
        filesystem = raw_filesystem.split()
        if filesystem[0] == 'cgroup2':
            version = 2
        elif filesystem[0] == 'cgroup' and 'memory' in filesystem[2].split(','):
            version = 1
        else:
            continue
        fields = raw_mount.split()
        root = _cgroup_path(_mount_path(fields[3]))
        point = Path(_cgroup_path(_mount_path(fields[4])))
        mounts[version].append((root, point, _uint(fields[0])))
    return mounts


@contextmanager
def _group_directory(directory, mount_id):
    prohibited = (workspace.PROJECT_ROOT / 'data' / name for name in ('raw', 'lakehouse/real', 'checks'))
    if any(directory.is_relative_to(path) for path in prohibited):
        raise InvalidMeasurement('Cgroup mount overlaps a protected path')
    with _absolute_directory(directory) as fd:
        if _mount_id(fd) != mount_id:
            raise InvalidMeasurement('Memory hierarchy mount changed')
        yield fd


def _control(fd, name, mount_id):
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
    supervisor._check_io()
    with os.fdopen(os.open(name, flags, dir_fd=fd), encoding='ascii') as handle:
        control_fd = handle.fileno()
        if not stat.S_ISREG(os.fstat(control_fd).st_mode) or _mount_id(control_fd) != mount_id:
            raise InvalidMeasurement('Invalid cgroup control file')
        supervisor._check_io()
        return handle.read().strip()


def _read_cgroup_group(version, directory, member_path, mount_root, mount_id):
    with _group_directory(directory, mount_id) as fd:
        return _read_cgroup_controls(version, fd, directory, member_path, mount_root, mount_id)


def _read_cgroup_controls(version, fd, directory, member_path, mount_root, mount_id):
    def read(name):
        return _control(fd, name, mount_id)

    details = {}
    if version == 1:
        if read('memory.use_hierarchy') != '1':
            raise InvalidMeasurement('Non-hierarchical legacy memory controller')
        current = _uint(read('memory.usage_in_bytes'))
        raw_limit = _uint(read('memory.limit_in_bytes'))
        # v1 exposes PAGE_COUNTER_MAX rounded down to the kernel page size.
        page_size = os.sysconf('SC_PAGE_SIZE')
        if page_size <= 0:
            raise InvalidMeasurement('Invalid page size for legacy cgroup memory limit')
        unlimited_floor = (2**63 - 1) // page_size * page_size
        unlimited = raw_limit >= unlimited_floor
        reported = [line.split()[1] for line in read('memory.stat').splitlines()
                    if line.split()[:1] == ['hierarchical_memory_limit']]
        if len(reported) != 1:
            raise InvalidMeasurement('Legacy hierarchical memory limit unavailable')
        hierarchical = _uint(reported[0])
        details['reported_hierarchical_limit_bytes'] = hierarchical if hierarchical < unlimited_floor else None
    else:
        try:
            raw = read('memory.max')
        except FileNotFoundError:
            try:
                read('memory.current')
            except FileNotFoundError:
                pass
            else:
                raise InvalidMeasurement('Incomplete cgroup memory interface')
            # v2 only exports the interfaces below the hierarchy root and
            # where the parent enabled its memory controller for children.
            if member_path == mount_root:
                if 'memory' not in read('cgroup.controllers').split():
                    raise InvalidMeasurement('Cannot establish visible cgroup memory coverage')
            else:
                with _group_directory(directory.parent, mount_id) as parent_fd:
                    if 'memory' in _control(parent_fd, 'cgroup.subtree_control', mount_id).split():
                        raise
                read('cgroup.type')
            return {'path': str(member_path), 'version': version, 'status': 'not_applicable'}
        current = _uint(read('memory.current'))
        unlimited = raw == 'max'
        raw_limit = None if unlimited else _uint(raw)
    limit = None if unlimited else raw_limit
    return {
        'path': str(member_path), 'version': version, 'status': 'valid',
        'used_bytes': current, 'limit_bytes': limit, 'unlimited': unlimited,
        # A hard limit of zero leaves no usable capacity, even at zero usage.
        'utilization_fraction': None if unlimited else (current / limit if limit else 1.0),
        **details,
    }


def cgroup_memory(memberships, leader_pid=None, leader_pidfd=None, tracker=None):
    mounts = _memory_mounts()
    groups = {}
    failures = []
    for version, member in sorted(set(memberships.values())):
        candidates = [mount for mount in mounts[version] if member.is_relative_to(mount[0])]
        if not candidates:
            failures.append(issue('cgroup_memory', FileNotFoundError('Memory hierarchy not mounted')))
            continue
        mount_root, mount_point, mount_id = min(candidates, key=lambda item: len(item[0].parts))
        if mount_root != PurePosixPath('/'):
            failures.append(issue('cgroup_memory', InvalidMeasurement('Hidden cgroup ancestors')))
        for path in (member, *member.parents):
            if not path.is_relative_to(mount_root):
                break
            key = (version, path)
            if key in groups:
                continue
            directory = mount_point / path.relative_to(mount_root)
            try:
                group = _read_cgroup_group(version, directory, path, mount_root, mount_id)
                if version == 2 and path == PurePosixPath('/') and group['status'] == 'valid':
                    failures.append(issue('cgroup_memory', InvalidMeasurement('Hidden cgroup ancestors')))
                groups[key] = group
            except READ_ERRORS as exc:
                failure = issue('cgroup_memory', exc)
                groups[key] = {'path': str(path), 'version': version, 'status': failure['status']}
                failures.append(dict(failure, cgroup=str(path)))
        if version == 1 and mount_root == PurePosixPath('/'):
            chain = [groups[(version, path)] for path in (member, *member.parents)]
            if all(group['status'] == 'valid' for group in chain):
                finite = [group['limit_bytes'] for group in chain if not group['unlimited']]
                if chain[0]['reported_hierarchical_limit_bytes'] != min(finite, default=None):
                    failures.append(issue('cgroup_memory',
                                          InvalidMeasurement('Hidden or changing legacy cgroup limits')))
    failures = [dict(error, operation='cgroup_hierarchy', hierarchy_verified=False) for error in failures]
    # It is unsafe to associate a successfully read hierarchy with a workload
    # whose member changed cgroups while the hierarchy was being read.
    for identity, expected in sorted(memberships.items(), key=lambda pair: pair[0].pid == leader_pid):
        leader = identity.pid == leader_pid
        tracked = tracker.members.get(identity.pid) if tracker is not None else None
        fd = leader_pidfd if leader else tracked[1] if tracked and tracked[0] == identity else None
        try:
            if _membership(identity.pid) != expected:
                raise InvalidMeasurement('Process moved between memory cgroups')
            _recheck_member(identity, fd)
        except READ_ERRORS as exc:
            # The hierarchy already includes this member's last observed
            # ancestors. Keep those measurements, validate every survivor, and
            # never waive loss of the session leader.
            sample = _MemberObservation(identity, 'cgroup_revalidation', fd, fd is not None, membership=expected)
            if not leader and isinstance(exc, EXIT_ERRORS) and sample.confirm_exit():
                tracker.events.append({'pid': identity.pid, 'start_ticks': identity.start_ticks,
                                       'kind': 'exited_during_cgroup_recheck'})
                continue
            failures.append(dict(sample.failure('cgroup_membership', exc), pid=identity.pid,
                                 counters_complete=None, complete_while_live=None, hierarchy_verified=False))
    return list(groups.values()), failures


_DIRECTORY_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC


@contextmanager
def _absolute_directory(root):
    """Open an absolute directory without following any symbolic links."""
    supervisor._check_io()
    fd = os.open('/', _DIRECTORY_FLAGS)
    try:
        for part in root.parts[1:]:
            supervisor._check_io()
            child = os.open(part, _DIRECTORY_FLAGS, dir_fd=fd)
            os.close(fd)
            fd = child
        yield fd
    finally:
        os.close(fd)


@contextmanager
def campaign_directory(root):
    """Pin the campaign on the same mount as its authorized parent."""
    with _absolute_directory(root.parent) as parent_fd:
        fd = os.open(root.name, _DIRECTORY_FLAGS, dir_fd=parent_fd)
        try:
            if _mount_id(fd) != _mount_id(parent_fd):
                raise InvalidMeasurement('Campaign root mount changed')
            yield fd
        finally:
            os.close(fd)


def _mount_id(fd):
    supervisor._check_io()
    data = Path(f'/proc/self/fdinfo/{fd}').read_text(encoding='ascii').splitlines()
    values = [line.split()[1] for line in data if line.startswith('mnt_id:')]
    if len(values) != 1:
        raise InvalidMeasurement('Mount identity unavailable')
    return _uint(values[0])


def campaign_storage(root, root_fd):
    """Count allocated blocks and regular files in the pinned campaign tree."""
    supervisor._check_io()
    workspace._reject_submounts(root)
    _verify_campaign_directory(root, root_fd)
    mount = _mount_id(root_fd)
    blocks, count = _tree_usage(root_fd, mount)
    _verify_campaign_directory(root, root_fd)
    workspace._reject_submounts(root)
    return {'allocated_bytes': blocks * 512, 'file_count': count}


def _verify_campaign_directory(root, root_fd):
    with campaign_directory(root) as actual:
        if (_mount_id(actual) != _mount_id(root_fd) or
                not os.path.samestat(os.fstat(actual), os.fstat(root_fd))):
            raise InvalidMeasurement('Campaign directory changed')


def _tree_usage(fd, mount):
    blocks, files = os.fstat(fd).st_blocks, 0
    stack = [(fd, os.scandir(fd))]
    try:
        while stack:
            supervisor._check_io()
            directory, entries = stack[-1]
            entry = next(entries, None)
            if entry is None:
                _close_tree_frame(stack.pop(), fd)
                continue
            info = entry.stat(follow_symlinks=False)
            if stat.S_ISREG(info.st_mode) and info.st_nlink == 1:
                blocks += info.st_blocks
                files += 1
                continue
            if not stat.S_ISDIR(info.st_mode):
                raise InvalidMeasurement('Campaign contains a link or a special file')
            child = os.open(entry.name, _DIRECTORY_FLAGS, dir_fd=directory)
            try:
                actual = os.fstat(child)
                if _mount_id(child) != mount or not os.path.samestat(actual, info):
                    raise InvalidMeasurement('Campaign directory or mount changed')
                stack.append((child, os.scandir(child)))
            except BaseException:
                os.close(child)
                raise
            blocks += actual.st_blocks
    finally:
        while stack:
            _close_tree_frame(stack.pop(), fd)
    return blocks, files


def _close_tree_frame(frame, root_fd):
    directory, entries = frame
    entries.close()
    if directory != root_fd:
        os.close(directory)


def temporary_filesystem():
    with _absolute_directory(Path('/tmp')) as fd:
        return filesystem(fd)


def filesystem(path_or_fd):
    supervisor._check_io()
    info = os.fstatvfs(path_or_fd) if isinstance(path_or_fd, int) else os.statvfs(path_or_fd)
    if info.f_frsize <= 0 or not 0 <= info.f_bavail <= info.f_bfree <= info.f_blocks:
        raise InvalidMeasurement('Invalid filesystem capacity')
    return {
        'total_bytes': info.f_blocks * info.f_frsize,
        'used_bytes': (info.f_blocks - info.f_bfree) * info.f_frsize,
        'available_bytes': info.f_bavail * info.f_frsize,
    }
