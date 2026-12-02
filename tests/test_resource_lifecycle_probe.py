"""Exercise both lifecycle outcomes through the cooperative D46 launcher."""

import errno
import json
import os
from pathlib import Path
import threading
import time
from uuid import uuid4

import pytest

from tfm_lakehouse import resource_linux as linux
from tfm_lakehouse import resource_supervisor as supervisor
from tfm_lakehouse import scalability_workspace as workspace


# The test bootstrap adds one synchronized descendant to the existing probe.
# The production child still validates the ticket, command, grant and evidence.
_BOOTSTRAP = """
import os, runpy, subprocess, sys, time
from pathlib import Path
from types import MappingProxyType
sys.path.insert(0, sys.argv.pop(1))
from tfm_lakehouse import resource_supervisor as supervisor

supervisor._BOOTSTRAP = sys.orig_argv[5]
registered = dict(supervisor._HANDLERS)
parameters, payload = registered['synthetic_probe_v1']

def probe(fd, config):
    directory = Path(config['root']) / 'evidence' / config['run_id']
    with subprocess.Popen([sys.executable, '-I', '-B', '-S', '-c', 'import sys; sys.stdin.read()'],
                          stdin=subprocess.PIPE, text=True) as child:
        try:
            supervisor._write_record(fd, 'lifecycle-child.json', {'pid': child.pid})
            deadline = time.monotonic() + 6
            while not (directory / 'reap-requested').is_file():
                if time.monotonic() >= deadline:
                    raise RuntimeError('No synchronized sampler observation')
                time.sleep(.005)
        finally:
            child.stdin.close()
            exit_code = child.wait(timeout=2)
            supervisor._write_record(fd, 'lifecycle-exit.json', {'pid': child.pid, 'exit_code': exit_code})
    if exit_code != 0:
        raise RuntimeError('Descendant did not exit normally')
    payload(fd, config)

registered['synthetic_probe_v1'] = (parameters, probe)
supervisor._HANDLERS = MappingProxyType(registered)
runpy.run_module(supervisor._CHILD_MODULE, run_name='__main__', alter_sys=True)
"""


def _read(path):
    return json.loads(path.read_bytes())


@pytest.mark.integration
@pytest.mark.parametrize('point,success', [('identity_revalidation', True), ('pidfd_acquisition', False),
                                          ('measurement_revalidation', False)])
def test_d46_supervised_subprocess_lifecycle(monkeypatch, point, success):
    if os.environ.get('H0922_RUN_D46') != '1':
        pytest.skip('Use H0922_RUN_D46=1 on a host that supports D39 and D46')
    campaign = workspace.reserve_campaign('h0922-lifecycle-' + uuid4().hex, 'h0922-test')
    run = point.replace('_', '-')
    evidence = campaign.root / 'evidence' / run
    opener = supervisor._optional_pidfd
    revalidate = linux._recheck_member
    revalidations = 0
    triggered = False

    def is_child(pid):
        if threading.current_thread().name != 'd44-resource-process':
            return False
        try:
            return _read(evidence / 'lifecycle-child.json')['pid'] == pid
        except (FileNotFoundError, ValueError):
            return False

    def reap(pid):
        nonlocal triggered
        triggered = True
        (evidence / 'reap-requested').touch(exist_ok=False)
        deadline = time.monotonic() + .5
        while time.monotonic() < deadline:
            try:
                assert _read(evidence / 'lifecycle-exit.json') == {'pid': pid, 'exit_code': 0}
                return
            except (FileNotFoundError, ValueError):
                time.sleep(.002)
        raise AssertionError('The fixture did not reap the descendant within the sample window')

    def acquire(pid):
        if point == 'pidfd_acquisition' and not triggered and is_child(pid):
            reap(pid)
        return opener(pid)

    def verify(identity, fd):
        nonlocal revalidations
        if point != 'pidfd_acquisition' and not triggered and is_child(identity.pid):
            revalidations += 1
            required = 1 if point == 'measurement_revalidation' else 2
            if revalidations == required:
                reap(identity.pid)
        return revalidate(identity, fd)

    monkeypatch.setattr(supervisor, '_BOOTSTRAP', _BOOTSTRAP)
    monkeypatch.setattr(supervisor, '_optional_pidfd', acquire)
    monkeypatch.setattr(linux, '_recheck_member', verify)
    result = supervisor.launch_supervised_workload(
        campaign, campaign.root / 'temp' / 'pytest-lifecycle', run,
        handler='synthetic_probe_v1', parameters=supervisor.ProbeParameters(),
    )

    assert triggered, result
    assert result['status'] == ('supervised_success' if success else 'monitoring_failure')
    assert result['evidence_status'] == 'confirmed'
    audit = result['watchdog']
    assert audit['payload_granted'] and audit['leader_reaped'] and audit['collection_complete']
    assert audit['unresolved_processes'] == []
    samples = [json.loads(line) for line in (evidence / 'resource-samples.jsonl').read_bytes().splitlines()]
    pid = _read(evidence / 'lifecycle-exit.json')['pid']
    if success:
        assert audit['outcome_received'] and audit['exit_code'] == 0 and audit['first_stop'] is None
        assert audit['signals'] == [] and pid in {member['pid'] for member in audit['exited_descendants']}
        assert {'initial', 'periodic', 'final'} <= {entry['phase'] for entry in samples}
        assert result['resources']['final_process_sample_written'] and result['resources']['final_storage_sample_written']
        observation, = [sample for sample in samples if any(
            event['pid'] == pid and event.get('retained_measurements') is True
            for event in sample['processes']['membership_events'])]
        assert any(member['identity']['pid'] == pid for member in observation['processes']['members'])
        assert observation['policy_inputs']['rss_bytes'] > 0
        assert observation['policy_inputs']['effective_memory_fraction'] > 0
        assert not observation['measurement_failures']
        assert _read(evidence / 'completed.json') == result and not (evidence / 'failure.json').exists()
    else:
        assert audit['first_stop']['reason'] == 'invalid:rss_bytes'
        observation, = [sample for sample in samples if any(
            failure.get('pid') == pid for failure in sample['measurement_failures'])]
        fault, = [failure for failure in observation['measurement_failures'] if failure.get('pid') == pid]
        lifecycle, code = (('ambiguous', errno.ESRCH) if point == 'pidfd_acquisition'
                           else ('confirmed_exit', errno.ENOENT))
        assert (fault['operation'], fault['lifecycle'], fault['errno']) == (point, lifecycle, code)
        assert not fault['complete_while_live']
        assert observation['policy_inputs']['rss_bytes'] is None
        assert observation['policy_inputs']['effective_memory_fraction'] is None
        assert _read(evidence / 'failure.json') == result and not (evidence / 'completed.json').exists()
