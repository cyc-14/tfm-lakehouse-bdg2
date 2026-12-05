"""Versioned safety policy for the protected synthetic execution profile."""

from dataclasses import dataclass

from tfm_lakehouse import resource_limits as limits
from tfm_lakehouse.resource_supervisor import SupervisorError


GIB = 1024**3
VERSION = 1
MEMORY_MAX = 5 * GIB
MEMORY_SWAP_MAX = 0
ADMISSION_MARGIN = GIB
WARNING_PERCENT = 70
STOP_PERCENT = 80
MEMORY_EVENTS = ('max', 'oom', 'oom_kill', 'oom_group_kill')
SWAP_EVENTS = ('max', 'fail')


def require(condition, message):
    if not condition:
        raise SupervisorError(message)


def natural(value):
    return type(value) is int and value >= 0


def check_memory(scopes, *, admission=False, memory_max=MEMORY_MAX):
    """Assess Linux VM, workload and every finite cgroup ancestor independently."""
    require(isinstance(scopes, list) and len(scopes) >= 2, 'Memory scope evidence is incomplete')
    names = [entry['scope'] for entry in scopes]
    require(len(names) == len(set(names)) and names[0] == 'host' and names[-1] == 'workload'
            and scopes[0]['limit'] is not None and scopes[-1]['limit'] == memory_max,
            'Invalid memory scopes or workload limit')
    warning = False
    for entry in scopes:
        used, limit = entry['used'], entry['limit']
        require(natural(used) and (limit is None or natural(limit)), 'Unavailable memory observation')
        if limit is None:
            continue
        if admission and entry['scope'] != 'workload':
            used += memory_max + ADMISSION_MARGIN
        require(used * 100 < STOP_PERCENT * limit, f'Effective memory limit reached: {entry["scope"]}')
        warning |= used * 100 >= WARNING_PERCENT * limit
    return warning


@dataclass(frozen=True)
class Storage:
    campaign_bytes: int
    campaign_free_bytes: int
    tmp_bytes: int
    tmp_free_bytes: int

    def verify(self):
        require(all(natural(value) for value in vars(self).values()), 'Invalid storage evidence')
        sample = limits.ResourceSample(None, self.tmp_bytes, self.campaign_bytes, None, None, None,
                                       self.campaign_free_bytes, self.tmp_free_bytes)
        stop = limits.assess(sample, storage_only=True).stops
        require(not stop, f'Mandatory storage limit reached: {stop}')


def check_accounting(before, after, *, memory_max=MEMORY_MAX):
    for sample in (before, after):
        require(sample['memory_max'] == memory_max and sample['swap_max'] == MEMORY_SWAP_MAX
                and sample['swap_current'] == 0 and natural(sample['memory_current'])
                and natural(sample['memory_peak']) and sample['memory_current'] <= sample['memory_peak'],
                'Missing or incompatible cgroup accounting')
        for field, names in (('memory_events', MEMORY_EVENTS), ('swap_events', SWAP_EVENTS)):
            require(all(natural(sample[field].get(name)) for name in names),
                    f'Missing mandatory cgroup counters: {field}')
    for field, names in (('memory_events', MEMORY_EVENTS), ('swap_events', SWAP_EVENTS)):
        require(all(after[field][name] == before[field][name] == 0 for name in names),
                f'Cgroup resource intervention: {field}')
    require(after['memory_peak'] >= before['memory_peak']
            and after['memory_peak'] * 100 < STOP_PERCENT * memory_max,
            'Workload charged-memory peak reached the effective limit')


def metric_records(rss, peak, elapsed):
    """Describe only metrics actually observed under this policy."""
    require(all(natural(value) for value in (peak, elapsed)), 'Invalid terminal metric')
    require(isinstance(rss, list) and all(natural(value) for value in rss), 'Invalid auxiliary RSS')
    return {
        'charged_memory_peak': {
            'definition': 'Hierarchical peak bytes charged to the exclusive workload slice',
            'unit': 'bytes', 'source': 'cgroup v2 slice memory.peak', 'coverage': 'entire slice lifetime',
            'status': 'valid', 'reason': None, 'eligible': True, 'value': peak,
        },
        'elapsed_time': {
            'definition': 'Coordinator elapsed time from managed launch through terminal accounting',
            'unit': 'ns', 'source': 'Linux monotonic clock', 'coverage': 'managed operation',
            'status': 'valid', 'reason': None, 'eligible': True, 'value': elapsed,
        },
        'sampled_process_rss': {
            'definition': 'Maximum sampled sum of process RSS; shared pages can contribute repeatedly',
            'unit': 'bytes', 'source': 'cgroup.procs and procfs', 'coverage': {'samples': len(rss)},
            'status': 'partial' if rss else 'unavailable',
            'reason': 'Periodic observations cannot establish complete process coverage',
            'eligible': False, 'value': max(rss, default=None),
        },
    }
