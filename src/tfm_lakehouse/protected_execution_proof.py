"""Verify the independently collected safety and application evidence of an execution."""

import re
from pathlib import Path

from tfm_lakehouse import execution_manifest as manifest
from tfm_lakehouse import protected_execution_policy as policy
from tfm_lakehouse import resource_limits as limits
from tfm_lakehouse import resource_supervisor as supervisor


VERSION = 2
RECORD = 'protected-acceptance.json'
_NS = 10**9


def _validate(request, release, candidate, application, safety, execution_id, root):
    config = request['configuration']
    identity = safety['identity']
    ready = release['identity']
    invocation = identity['invocation_id']
    manifest.require(request['contract_version'] == policy.VERSION
                     and config['campaign_id'] == execution_id and config['root'] == str(root)
                     and config['handler'] == supervisor._EXECUTION_HANDLER
                     and config['execution']['profile'] == manifest.PROFILE
                     and config['execution']['source_sha256'] == candidate['dataset']['source_sha256']
                     and supervisor._digest(config['spark']) == candidate['environment']['spark_profile_sha256'],
                     'Protected request or candidate configuration differs')
    suffix = request['label'].removeprefix('Protected synthetic execution ')
    manifest.require(re.fullmatch('[a-f0-9]{32}', suffix) is not None
                     and re.fullmatch('[a-f0-9]{32}', invocation) is not None
                     and request['unit'] == f'tfm-execution-{suffix}.service'
                     and request['slice'] == f'system-tfmexecution{suffix}.slice'
                     and request['cgroup'] == f'/system.slice/{request["slice"]}/{request["unit"]}'
                     and all(identity[key] == request[key] for key in ('unit', 'slice', 'cgroup', 'uid'))
                     and request['uid'] not in (0, request['coordinator_uid'])
                     and all(policy.natural(identity[key]) and identity[key] > 0
                             for key in ('pid', 'uid', 'start_ticks', 'mount_namespace', 'tmp_device'))
                     and identity['start_ticks'] == release['start_ticks']
                     and identity['slice_invocation_id'] == release['slice_invocation_id']
                     and re.fullmatch('[a-f0-9]{32}', identity['slice_invocation_id'])
                     and release['memory_max'] == policy.MEMORY_MAX and release['swap_max'] == 0
                     and all(identity[key] == ready[key] for key in
                             ('pid', 'uid', 'invocation_id', 'cgroup', 'tmp_device', 'mount_namespace', 'tmp_filesystem'))
                     and ready['control_protection_verified'] is True
                     and ready['request_sha256'] == supervisor._digest(request),
                     'Protected unit, invocation or release evidence differs')
    manifest.require(supervisor._same(application, {
        'contract_version': 1, 'execution_id': execution_id, 'request_sha256': supervisor._digest(request),
        'invocation_id': invocation, 'candidate_sha256': supervisor._digest(candidate), 'gateway_exit_code': 0,
    }), 'Application failed or belongs to a different protected execution')
    manifest.require(supervisor._same(safety['isolation'], {
        'verified': True, 'empty': True, 'manager_exit': 0, 'units_removed': True, 'bridge_removed': True,
    }), 'Protected isolation or cleanup evidence is incomplete')
    manifest.require(supervisor._same(safety['exit'], {
        'InvocationID': invocation, 'Result': 'success', 'ExecMainPID': str(identity['pid']),
        'ExecMainCode': '1', 'ExecMainStatus': '0', 'MainPID': '0', 'SubState': 'exited',
    }), 'Manager did not confirm successful application exit')
    baseline, terminal = safety['baseline'], safety['terminal']
    manifest.require(baseline['identity'] == terminal['identity'] == release['slice']
                     and release['workload'] != release['slice']
                     and all(entry['cgroup_events']['populated'] == entry['pids_current'] == 0
                             for entry in (baseline, terminal)), 'Protected cgroup is not externally empty')
    policy.check_accounting(baseline, terminal)
    policy.check_memory(safety['admission'], admission=True)
    memory_scopes = ['host', '/system.slice', f'/system.slice/{request["slice"]}', 'workload']
    manifest.require([entry['scope'] for entry in safety['admission']] == memory_scopes,
                     'Complete ancestor memory evidence is required')
    timing = safety['timing']
    start, end, campaign, released = (timing[key] for key in
                                      ('start_ns', 'end_ns', 'campaign_start_ns', 'released_ns'))
    manifest.require(all(policy.natural(value) for value in (start, end, campaign, released))
                     and campaign <= start <= released < end and released == release['released_ns']
                     and end - start < limits.OPERATION_STOP_SECONDS * _NS
                     and end - campaign < limits.CAMPAIGN_STOP_SECONDS * _NS,
                     'Protected deadline evidence differs')
    observations, storage = safety['observations'], safety['storage']
    for items, max_gap in ((observations, 2 * _NS), (storage, 10 * _NS)):
        stamps = [item['monotonic_ns'] for item in items]
        manifest.require(stamps and all(policy.natural(stamp) and released <= stamp <= end for stamp in stamps)
                         and stamps[0] - released <= max_gap
                         and end - stamps[-1] <= max_gap
                         and all(0 <= b - a <= max_gap for a, b in zip(stamps, stamps[1:])),
                         'Mandatory sampling evidence is missing or late')
    manifest.require(storage[-1]['monotonic_ns'] == end
                     and abs(storage[0]['monotonic_ns'] - observations[0]['monotonic_ns']) <= 2 * _NS,
                     'Initial or terminal storage checkpoint is missing')
    for sample in observations:
        manifest.require([entry['scope'] for entry in sample['scopes']] == memory_scopes
                         and sample['warning'] is policy.check_memory(sample['scopes']),
                         'Memory warning evidence differs')
    for sample in storage:
        policy.Storage(**{key: sample[key] for key in policy.Storage.__annotations__}).verify()
    return policy.metric_records(safety['rss'], terminal['memory_peak'], end - start)


def make_record(root, request, release, candidate, application, safety):
    metrics = _validate(request, release, candidate, application, safety, candidate['execution_id'], root)
    return {'contract_version': policy.VERSION, 'execution_id': candidate['execution_id'],
            'request_sha256': supervisor._digest(request), 'release_sha256': supervisor._digest(release),
            'application': application, 'safety': safety, 'metrics': metrics}


def accepted_record(root, execution_id, evidence):
    """Reconstruct acceptance from canonical evidence and the exact retained data."""
    manifest.require(not (evidence / 'failure.json').exists(), 'Protected execution failed')
    try:
        request, request_sha = manifest.read_record(evidence / 'protected-request.json')
        release, release_sha = manifest.read_record(evidence / 'release.json')
        candidate, candidate_sha = manifest.read_record(evidence / manifest.VERIFIED)
        proof, proof_sha = manifest.read_record(evidence / RECORD)
        manifest.validate(candidate, execution_id, accepted=False)
        manifest.require(Path(request['configuration']['root']) == root
                         and proof['request_sha256'] == request_sha and proof['release_sha256'] == release_sha,
                         'Protected request or release hash differs')
        expected = make_record(root, request, release, candidate, proof['application'], proof['safety'])
        manifest.require(supervisor._same(proof, expected), 'Protected acceptance proof differs')
        manifest.verify_retained(root, execution_id, candidate)
    except (OSError, KeyError, ValueError, TypeError, IndexError, AttributeError,
            supervisor.SupervisorError) as exc:
        raise manifest.ExecutionError(f'Protected execution evidence rejected: {exc}') from exc
    return dict(candidate, contract_version=VERSION, status='accepted', acceptance={
        'integrity': {'status': 'verified', 'candidate_sha256': candidate_sha},
        'operational_safety': {'status': 'verified', 'policy_version': policy.VERSION,
                               'proof_sha256': proof_sha},
        'metric_validity': proof['metrics'],
    })
