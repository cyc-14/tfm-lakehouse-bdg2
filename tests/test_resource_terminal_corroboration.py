"""Exercise terminal Linux thread-group leaders in the actual D46 sampler."""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import platform
import select
import subprocess
import sys
import threading
import time
from uuid import uuid4

import pytest

from tfm_lakehouse import resource_linux as linux
from tfm_lakehouse import resource_sampler as sampler
from tfm_lakehouse import resource_supervisor as supervisor
from tfm_lakehouse import scalability_workspace as workspace


# Raw SYS_exit terminates one Linux thread. The two bytes on stdin release
# the leader and the last thread independently; CDLL releases the Python GIL.
_THREADED_CHILD = """
import ctypes, os, threading
syscall = ctypes.CDLL(None).syscall
leader_released = threading.Event()
def worker():
    print(threading.get_native_id(), flush=True)
    leader_released.wait()
    os.read(0, 1)
    syscall(60, 0)
threading.Thread(target=worker).start()
os.read(0, 1)
leader_released.set()
syscall(60, 0)
"""

_DRIVE_CHILD = """
import json, os, select, subprocess, sys, time
from pathlib import Path

def run_child(directory, publish):
    def await_marker(name):
        deadline = time.monotonic() + 6
        while not (directory / name).is_file():
            if time.monotonic() >= deadline:
                raise TimeoutError(name)
            time.sleep(.002)

    with subprocess.Popen([sys.executable, '-I', '-B', '-S', '-c', CHILD],
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE) as child:
        try:
            if not select.select([child.stdout], [], [], 2)[0]:
                raise TimeoutError('No worker TID')
            publish('terminal-child.json', {'pid': child.pid, 'tid': int(child.stdout.readline())})
            for name in ('release-leader', 'release-worker'):
                await_marker(name)
                child.stdin.write(b'x')
                child.stdin.flush()
            await_marker('collect-child')
        finally:
            child.stdin.close()
            try:
                exit_code = child.wait(timeout=2)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait(timeout=2)
                raise
            publish('terminal-child-exit.json', {'pid': child.pid, 'exit_code': exit_code})
    if exit_code != 0:
        raise RuntimeError('Descendant did not exit normally')
"""

_CONTROLLER = f'CHILD = {_THREADED_CHILD!r}\n' + _DRIVE_CHILD
_BOOTSTRAP = _CONTROLLER + """
import runpy
from types import MappingProxyType
sys.path.insert(0, sys.argv.pop(1))
from tfm_lakehouse import resource_supervisor as supervisor

supervisor._BOOTSTRAP = sys.orig_argv[5]
registered = dict(supervisor._HANDLERS)
parameters, payload = registered['synthetic_probe_v1']

def probe(fd, config):
    directory = Path(config['root']) / 'evidence' / config['run_id']
    run_child(directory, lambda name, value: supervisor._write_record(fd, name, value))
    payload(fd, config)

registered['synthetic_probe_v1'] = (parameters, probe)
supervisor._HANDLERS = MappingProxyType(registered)
runpy.run_module(supervisor._CHILD_MODULE, run_name='__main__', alter_sys=True)
"""

pytestmark = pytest.mark.skipif(sys.platform != 'linux' or platform.machine() != 'x86_64'
                               or not hasattr(os, 'pidfd_open'), reason='Requires x86-64 Linux pidfds')


def _read(path):
    return json.loads(path.read_bytes())


def _await(read, timeout=.4):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if result := read():
            return result
        time.sleep(.001)
    pytest.fail('The real subprocess did not reach the synchronized observation')


def _make_terminal(directory, record, fd):
    (directory / 'release-leader').touch(exist_ok=False)
    pid, tid = record['pid'], record['tid']
    _await(lambda: supervisor._process_stat(pid)[1][0] == b'Z')
    assert supervisor._process_stat(tid)[1][0] in (b'R', b'S', b'D')
    assert not supervisor._pidfd_exited(fd) and linux._pidfd_names(fd, pid)


def _release_worker(directory, fd):
    (directory / 'release-worker').touch(exist_ok=False)
    wait = select.poll()
    wait.register(fd, select.POLLIN)
    events = wait.poll(300)
    assert events and events[0][1] & select.POLLIN


@contextmanager
def _session(directory):
    code = _CONTROLLER + """
directory = Path(sys.argv[1])
def publish(name, value):
    staged = directory / (name + '.tmp')
    staged.write_text(json.dumps(value), encoding='ascii')
    staged.rename(directory / name)
run_child(directory, publish)
"""
    with subprocess.Popen([sys.executable, '-I', '-B', '-S', '-c', code, str(directory)],
                          start_new_session=True) as proc:
        root_fd = os.pidfd_open(proc.pid)
        try:
            path = directory / 'terminal-child.json'
            record = _await(lambda: _read(path) if path.is_file() else None, timeout=3)
            yield supervisor.read_process_identity(proc.pid), root_fd, record
        finally:
            for marker in ('release-leader', 'release-worker', 'collect-child'):
                (directory / marker).touch()
            os.close(root_fd)
            assert proc.wait(timeout=4) == 0


@pytest.mark.parametrize('fault', ['expired', 'expires_during_confirmation', 'wrong_descriptor',
                                  'other_discovery_failure', 'identity_changes', 'rss', 'cgroup',
                                  'definitive_deadline', 'leader_lost'])
def test_terminal_transition_keeps_other_failures_and_original_deadline(tmp_path, monkeypatch, fault):
    with _session(tmp_path) as (root, root_fd, record):
        pid = record['pid']
        tracker = linux.ProcessTracker()
        recorder = sampler.ResourceSampler(None, None, None)
        recorder.identity, recorder.pidfd, recorder.members = root, root_fd, tracker
        recorder._processes(failures := [])
        assert not failures and pid in tracker.members
        tracked, member_fd = tracker.members[pid]
        member_fd_stat = os.fstat(member_fd)
        previous = recorder.previous.copy()
        _make_terminal(tmp_path, record, member_fd)
        started = 4_000_000_000
        clock = [started]
        deadline = started + sampler.PROCESS_INTERVAL_NS
        if fault == 'expired':
            clock[0] = deadline
        monkeypatch.setattr(linux.time, 'monotonic_ns', lambda: clock[0])
        confirm, scan = linux._exit_matches_procfs, linux._process_snapshot
        original_poll, raw_stat, original_groups = supervisor._pidfd_exited, supervisor._process_stat, linux._membership
        polls, passes, closed = [], [], []

        def watch_poll(fd):
            if fd == member_fd:
                polls.append(fd)
                if len(polls) == 2:
                    assert recorder.previous == previous and not closed
                    _release_worker(tmp_path, member_fd)
            return original_poll(fd)

        def snapshot(*args):
            passes.append(1)
            assert recorder.previous == previous and not closed
            observed = scan(*args)
            if fault == 'other_discovery_failure':
                observed[-1].append(linux.issue('process_membership', PermissionError('synthetic scan fault')))
            if fault == 'definitive_deadline' and len(passes) == 2:
                clock[0] = deadline
            return observed

        def confirm_exit(identity, fd):
            confirmed = confirm(identity, fd)
            if fault == 'expires_during_confirmation':
                clock[0] = deadline
            return confirmed

        def read_stat(who):
            if len(passes) == 2 and fault == 'leader_lost' and who == root.pid:
                raise ProcessLookupError('synthetic loss of the leader during rediscovery')
            current, fields = raw_stat(who)
            if len(passes) == 2 and fault == 'rss' and who == root.pid:
                fields[21] = b'?'
            if len(passes) == 2 and fault == 'identity_changes' and who == pid:
                # The same numerical PID must still be checked in the definitive scan.
                current = supervisor.ProcessIdentity(pid, tracked.start_ticks + 1, tracked.process_group,
                                                     tracked.parent_pid, tracked.session_id)
            return current, fields

        def membership(who):
            if fault == 'cgroup' and len(passes) == 2 and who == root.pid:
                raise PermissionError('synthetic cgroup fault')
            return original_groups(who)

        if fault == 'wrong_descriptor':
            monkeypatch.setattr(linux, '_pidfd_pids', lambda _: [str(root.pid)])
        original_close = os.close

        def close(fd):
            if fd == member_fd and os.path.samestat(member_fd_stat, os.fstat(fd)):
                closed.append(fd)
            original_close(fd)

        with monkeypatch.context() as patches:
            patches.setattr(supervisor, '_pidfd_exited', watch_poll)
            patches.setattr(supervisor, '_process_stat', read_stat)
            patches.setattr(linux, '_process_snapshot', snapshot)
            patches.setattr(linux, '_exit_matches_procfs', confirm_exit)
            patches.setattr(linux, '_membership', membership)
            patches.setattr(os, 'close', close)
            try:
                recorder.operation_started_ns = recorder.campaign_started_ns = started
                recorder.storage = ({
                    'started_monotonic_ns': started,
                    'campaign_tree': {'allocated_bytes': 0},
                    'campaign_filesystem': {'available_bytes': 64 * 1024**3},
                    'temporary_filesystem': {'used_bytes': 0, 'available_bytes': 64 * 1024**3},
                }, [])
                sample = recorder._observation(started, 'unused', 'periodic')
                terminal, = sample['terminal_observations']
                rescanned = fault in ('identity_changes', 'rss', 'cgroup', 'definitive_deadline', 'leader_lost')
                assert terminal['rediscovery_started'] == rescanned
                assert terminal['procfs_state'] == 'Z' and terminal['current_identity'] == terminal['retained_identity']
                assert len(passes) == (2 if rescanned else 1)
                assert len(polls) == (3 if rescanned else 2 if fault == 'expires_during_confirmation' else 1)
                assert (pid, tracked.start_ticks) not in recorder.previous
                assert all(item['identity']['pid'] != pid for item in (sample['processes'] or {}).get('members', ()))
                assert sample['assessment']['stop_required']
                if fault == 'definitive_deadline':
                    assert not sample['measurement_failures']
                    assert sample['policy_inputs']['rss_bytes'] > 0
                    assert sample['policy_inputs']['effective_memory_fraction'] > 0
                    assert 'process_sampling_interval' in sample['assessment']['stops']
                else:
                    assert sample['measurement_failures']
                    assert (sample['policy_inputs']['rss_bytes'] is None
                            or sample['policy_inputs']['effective_memory_fraction'] is None)
                if fault == 'leader_lost':
                    assert sample['processes'] is None
                assert closed == ([member_fd] if rescanned else [])
                if fault == 'wrong_descriptor':
                    assert terminal['lifecycle'] == 'ambiguous' and not terminal['pidfd_bound']
                    assert terminal['fdinfo_pids'] == [str(root.pid)]
                if fault == 'expires_during_confirmation':
                    assert terminal['lifecycle'] == 'confirmed_exit'
                    assert terminal['confirmation_monotonic_ns'] == deadline
            finally:
                tracker.close()
        assert closed == [member_fd]


@pytest.mark.integration
@pytest.mark.parametrize('transition', ['confirmed', 'pending'])
def test_supervised_terminal_corroboration(monkeypatch, transition):
    if os.environ.get('H0932_RUN_D46') != '1':
        pytest.skip('Use H0932_RUN_D46=1 on a host that supports D39 and D46')
    campaign = workspace.reserve_campaign('h0932-terminal-' + uuid4().hex, 'h0932-test')
    evidence = campaign.root / 'evidence' / transition
    index = os.environ.get('H0932_PROBE_INDEX')
    if index:
        with Path(index).open('a', encoding='utf-8') as stream:
            stream.write(json.dumps({'transition': transition, 'evidence': str(evidence)}) + '\n')
    scan, corroborate = linux._process_snapshot, linux.ProcessTracker._corroborate_terminal
    collect = sampler.ResourceSampler._processes
    state = {}

    def snapshot(root, previous, tracker, *args):
        if tracker is not None and not state.get('started') and (evidence / 'terminal-child.json').is_file():
            record = _read(evidence / 'terminal-child.json')
            if record['pid'] in tracker.members:
                identity, fd = tracker.members[record['pid']]
                assert previous[record['pid']] == identity
                _make_terminal(evidence, record, fd)
                state.update(started=True, fd=fd, pid=record['pid'], identity=identity, previous=previous.copy())
        if tracker is not None and state.get('confirming'):
            assert previous == state['previous'] and tracker.members[state['pid']][1] == state['fd']
            os.fstat(state['fd'])
            state['refreshed'] = True
        return scan(root, previous, tracker, *args)

    def recheck(tracker, fault, deadline_ns):
        if fault.get('pid') != state.get('pid') or fault.get('lifecycle') != 'terminal_leader_pending':
            return corroborate(tracker, fault, deadline_ns)
        assert threading.current_thread().name == 'd44-resource-process'
        if transition == 'confirmed':
            _release_worker(evidence, state['fd'])
        state['deadline_ns'] = deadline_ns
        state['confirming'] = corroborate(tracker, fault, deadline_ns)
        return state['confirming']

    def collect_members(owner, failures, **bounds):
        observed = collect(owner, failures, **bounds)
        if state.pop('confirming', False):
            assert state['refreshed'] and not failures and state['pid'] not in owner.members.members
            assert (state['pid'], state['identity'].start_ticks) not in owner.previous
            (evidence / 'collect-child').touch(exist_ok=False)
        return observed

    monkeypatch.setattr(supervisor, '_BOOTSTRAP', _BOOTSTRAP)
    monkeypatch.setattr(linux, '_process_snapshot', snapshot)
    monkeypatch.setattr(linux.ProcessTracker, '_corroborate_terminal', recheck)
    monkeypatch.setattr(sampler.ResourceSampler, '_processes', collect_members)
    result = supervisor.launch_supervised_workload(
        campaign, campaign.root / 'temp' / 'pytest-terminal', transition,
        handler='synthetic_probe_v1', parameters=supervisor.ProbeParameters(),
    )

    audit = result['watchdog']
    assert result['evidence_status'] == 'confirmed' and audit['collection_complete'] and audit['leader_reaped']
    assert audit['payload_granted'] and audit['unresolved_processes'] == []
    assert state['pid'] in {child['pid'] for child in audit['exited_descendants']}
    samples = [json.loads(line) for line in (evidence / 'resource-samples.jsonl').read_text().splitlines()]
    sample, = [entry for entry in samples if 'terminal_observations' in entry]
    terminal, = sample['terminal_observations']
    assert terminal['phase'] == sample['phase'] == 'periodic' and terminal['procfs_state'] == 'Z'
    assert terminal['current_identity'] == terminal['retained_identity']
    assert terminal['fdinfo_pids'] == [str(state['pid'])]
    assert terminal['original_pidfd'] == state['fd'] and terminal['pidfd_bound']
    assert not any(terminal[field] for field in ('counters_complete', 'membership_verified', 'cgroup_verified'))
    polls = terminal['pidfd_observations']
    assert [row['operation'] for row in polls] == ['inspection', 'corroboration']
    assert [row['ready'] for row in polls] == [False, transition == 'confirmed']
    assert (sample['monotonic_ns'] <= terminal['procfs_monotonic_ns'] <= polls[0]['monotonic_ns']
            <= polls[1]['monotonic_ns'] <= sample['finished_monotonic_ns'] < state['deadline_ns'])
    assert state['deadline_ns'] == sample['monotonic_ns'] + sampler.PROCESS_INTERVAL_NS
    if transition == 'confirmed':
        assert terminal['lifecycle'] == 'confirmed_exit' and terminal['rediscovery_started']
        assert result['status'] == 'supervised_success' and audit['first_stop'] is None
        assert audit['exit_code'] == 0 and audit['outcome_received']
        assert audit['signals'] == [] and _read(evidence / 'terminal-child-exit.json')['exit_code'] == 0
        assert sample['policy_inputs']['rss_bytes'] > 0 and sample['policy_inputs']['effective_memory_fraction'] > 0
        assert not sample['measurement_failures']
        assert result['resources']['final_process_sample_written'] and result['resources']['final_storage_sample_written']
        assert _read(evidence / 'completed.json') == result and not (evidence / 'failure.json').exists()
    else:
        assert terminal['lifecycle'] == 'terminal_leader_pending' and not terminal['rediscovery_started']
        assert result['status'] == 'monitoring_failure' and audit['first_stop']['reason'] == 'invalid:rss_bytes'
        assert sample['policy_inputs']['rss_bytes'] is None
        assert sample['policy_inputs']['effective_memory_fraction'] is None
        assert sample['measurement_failures'][0]['lifecycle'] == 'terminal_leader_pending'
        assert _read(evidence / 'failure.json') == result and not (evidence / 'completed.json').exists()
