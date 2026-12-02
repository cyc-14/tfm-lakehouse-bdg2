"""Synchronize real Linux process exits with the sampler's observation phases."""

from contextlib import contextmanager
import errno
import os
from pathlib import Path
import select
import subprocess
import sys

import pytest

from tfm_lakehouse import resource_linux as linux
from tfm_lakehouse import resource_sampler as sampler
from tfm_lakehouse import resource_supervisor as supervisor
from tfm_lakehouse import resource_watchdog as watchdog


_LEADER = """
import subprocess, sys
with subprocess.Popen([sys.executable, '-I', '-B', '-S', '-c', 'import sys; sys.stdin.read()'],
                      stdin=subprocess.PIPE, text=True) as child:
    print(child.pid, flush=True)
    sys.stdin.readline()
    child.stdin.close()
    print(child.wait(timeout=4), flush=True)
"""


def _line(stream):
    assert select.select([stream], [], [], 4)[0]
    return stream.readline().strip()


@contextmanager
def _session():
    with subprocess.Popen([sys.executable, '-I', '-B', '-S', '-c', _LEADER],
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          text=True, start_new_session=True) as proc:
        child = supervisor.read_process_identity(int(_line(proc.stdout)))
        root = supervisor.read_process_identity(proc.pid)
        assert child.parent_pid == root.pid and child.session_id == root.session_id == root.pid
        fd = None
        tracker = linux.ProcessTracker()

        def reap():
            proc.stdin.write('exit\n')
            proc.stdin.flush()
            assert _line(proc.stdout) == '0'

        try:
            fd = supervisor._optional_pidfd(root.pid)
            if fd is None:
                pytest.skip('Linux pidfd is required for the subprocess fixture')
            yield root, fd, child, tracker, reap
        finally:
            proc.stdin.close()
            try:
                assert proc.wait(timeout=5) == 0
            finally:
                tracker.close()
                if fd is not None:
                    os.close(fd)


@pytest.mark.parametrize('point,tracked,operation,confirmed,preserve', [
    ('acquisition', False, 'pidfd_acquisition', False, False),
    ('initial', False, 'initial_procfs', False, False),
    ('initial', True, 'initial_procfs', True, False),
    ('seal', False, 'measurement_revalidation', True, False),
    ('final', False, 'identity_revalidation', True, True),
    ('final', True, 'identity_revalidation', True, True),
])
def test_real_exit_in_member_observation(monkeypatch, point, tracked, operation, confirmed, preserve):
    with _session() as (root, root_fd, child, tracker, reap):
        previous = {}
        if tracked:
            previous, groups, failures = linux.processes(root, root_fd, {}, tracker)
            assert child in previous and child in groups and not failures

        original_open = supervisor._optional_pidfd
        original_read = supervisor._process_stat
        original_close = os.close
        child_fds, closed, calls = [], [], 0
        if tracked:
            child_fds.append(tracker.members[child.pid][1])

        def open_pidfd(pid):
            if pid == child.pid and point == 'acquisition':
                reap()
            fd = original_open(pid)
            if pid == child.pid:
                child_fds.append(fd)
            return fd

        def read_stat(pid):
            nonlocal calls
            if pid == child.pid:
                calls += 1
                expected = {'initial': 2, 'seal': 3, 'final': 4}.get(point)
                if calls == expected:
                    with Path(f'/proc/{pid}/stat').open('rb') as stream:
                        reap()
                        stream.read()  # The real kernel returns ESRCH on the retained procfs descriptor.
                    pytest.fail('A reaped process remained readable')
            return original_read(pid)

        def close(fd):
            if fd in child_fds:
                closed.append(fd)
            original_close(fd)

        with monkeypatch.context() as changes:
            changes.setattr(supervisor, '_optional_pidfd', open_pidfd)
            changes.setattr(supervisor, '_process_stat', read_stat)
            changes.setattr(os, 'close', close)
            observed, memberships, failures = linux.processes(root, root_fd, previous, tracker)
            records = tracker.events if preserve else failures
            record, = records
            assert record['operation'] == operation
            assert record['error'] == 'ProcessLookupError' and record['errno'] == errno.ESRCH
            assert record['identity']['start_ticks'] == child.start_ticks
            assert record['lifecycle'] == ('confirmed_exit' if confirmed else 'ambiguous')
            assert record['pidfd_acquired'] == (point != 'acquisition')
            assert record['pidfd_bound'] == confirmed
            assert record['pidfd_exited'] is (None if point == 'acquisition' else True)
            assert record['counters_complete'] == (point in ('seal', 'final'))
            assert record['membership_verified'] == (point in ('seal', 'final'))
            assert record['complete_while_live'] == preserve
            assert (child in observed) == (child in memberships) == preserve
            assert (not failures) == preserve

            if preserve:
                assert observed[child]['rss_bytes'] > 0 and observed[child]['cpu_ticks'] >= 0
                assert not closed and supervisor._pidfd_exited(tracker.members[child.pid][1])
                _, _, next_failures = linux.processes(root, root_fd, {child.pid: child}, tracker)
                assert not next_failures and child.pid not in tracker.members
                assert tracker.events == [{'pid': child.pid, 'start_ticks': child.start_ticks, 'kind': 'exited'}]
            if tracked and not preserve:
                assert not closed   # Still owned by the tracker until it is reconciled or closed.
            tracker.close()
        assert closed == child_fds


@pytest.mark.parametrize('fault,operation', [
    ('live_descriptor', 'identity_revalidation'),
    ('no_descriptor', 'identity_revalidation'),
    ('wrong_descriptor', 'pidfd_binding'),
    ('invalid_descriptor', 'initial_pidfd_poll'),
    ('permission', 'identity_revalidation'),
])
def test_ambiguous_member_evidence_fail_closed(monkeypatch, fault, operation):
    with _session() as (root, root_fd, child, tracker, reap):
        open_pidfd = supervisor._optional_pidfd
        recheck = linux._recheck_member
        rechecks = 0

        def acquire(pid):
            if pid != child.pid:
                return open_pidfd(pid)
            if fault == 'no_descriptor':
                return None
            if fault == 'wrong_descriptor':
                return os.dup(root_fd)
            if fault == 'invalid_descriptor':
                fd = open_pidfd(pid)
                os.close(fd)
                return fd
            return open_pidfd(pid)

        def verify(identity, fd):
            nonlocal rechecks
            if identity == child:
                rechecks += 1
                if fault == 'no_descriptor' or rechecks == 2:
                    if fault == 'permission':
                        reap()
                        raise PermissionError(errno.EACCES, 'injected inaccessible revalidation')
                    raise ProcessLookupError(errno.ESRCH, 'injected unverified visibility loss')
            return recheck(identity, fd)

        monkeypatch.setattr(supervisor, '_optional_pidfd', acquire)
        monkeypatch.setattr(linux, '_recheck_member', verify)
        observed, memberships, failures = linux.processes(root, root_fd, {}, tracker)
        assert child not in observed and child not in memberships
        failure = failures[0]
        assert failure['operation'] == operation and failure['lifecycle'] == 'ambiguous'
        assert failure['pidfd_acquired'] == (fault != 'no_descriptor')
        assert failure['pidfd_bound'] == (fault in ('live_descriptor', 'permission'))
        if fault == 'live_descriptor':
            assert failure['pidfd_exited'] is False
        elif fault == 'invalid_descriptor':
            assert failures[0]['errno'] == errno.EBADF
            assert [entry['operation'] for entry in failures] == ['initial_pidfd_poll', 'pidfd_close']
        assert not tracker.events


@pytest.mark.parametrize('missing', ['rss_bytes', 'cgroup_membership'])
def test_confirmed_exit_with_incomplete_measurement_invalidates_policy_inputs(monkeypatch, missing):
    with _session() as (root, root_fd, child, tracker, reap):
        raw_stat = supervisor._process_stat
        raw_membership = linux._membership
        raw_recheck = linux._recheck_member
        reads = 0

        def read(pid):
            nonlocal reads
            identity, fields = raw_stat(pid)
            if pid == child.pid:
                reads += 1
                if reads == 2 and missing == 'rss_bytes':
                    fields[21] = b'?'
            return identity, fields

        def membership(pid):
            if pid == child.pid and missing == 'cgroup_membership':
                raise PermissionError(errno.EACCES, 'injected inaccessible cgroup')
            return raw_membership(pid)

        def recheck(identity, fd):
            if identity == child:
                reap()
            return raw_recheck(identity, fd)

        monkeypatch.setattr(supervisor, '_process_stat', read)
        monkeypatch.setattr(linux, '_membership', membership)
        monkeypatch.setattr(linux, '_recheck_member', recheck)
        recorder = sampler.ResourceSampler(None, None, None)
        recorder.identity, recorder.pidfd, recorder.members = root, root_fd, tracker
        failures = []
        sample, groups = recorder._processes(failures)
        _, _, effective_memory = recorder._memory(groups, failures)
        assert sample['rss_bytes'] is None and effective_memory is None
        assert {failure['metric'] for failure in failures} == {missing, 'process_membership'}
        fault = failures[-1]
        assert fault['lifecycle'] == 'confirmed_exit' and not fault['complete_while_live']
        assert child not in groups
        departure, = tracker.events
        assert not departure['retained_measurements']


def test_zombie_identity_requires_original_descriptor_even_when_start_tick_matches(monkeypatch):
    identity = supervisor.ProcessIdentity(103, 1, 101, 101, 101)
    tracker = linux.ProcessTracker()
    monkeypatch.setattr(supervisor, '_pidfd_exited', lambda fd: fd is not None)
    monkeypatch.setattr(linux, '_pidfd_names', lambda fd, pid: fd == 43 and pid == identity.pid)
    closed = []
    monkeypatch.setattr(os, 'close', closed.append)
    for fd, confirmed in ((None, False), (42, False), (43, True)):
        tracker.members[identity.pid] = identity, fd
        failures = []
        assert tracker.inspect({identity.pid: identity}, {identity.pid: b'Z'}, failures) == {identity.pid}
        assert bool(failures) != confirmed
    tracker.close()
    assert closed == [42, 43]


def test_zero_exit_with_latched_invalid_measurement_is_not_supervised_success():
    report = {'collection_complete': True, 'unresolved_processes': [], 'payload_granted': True,
              'outcome_received': True, 'exit_code': 0,
              'first_stop': {'kind': 'monitoring', 'reason': 'invalid:rss_bytes'}}
    assert watchdog._status(report, {'stop_required': False}) == 'monitoring_failure'
