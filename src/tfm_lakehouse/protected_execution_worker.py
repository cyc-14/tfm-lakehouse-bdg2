"""Entrypoint of the unprivileged, system-managed Spark workload."""

import errno
import os
from pathlib import Path
import socket
import sys

from tfm_lakehouse import execution_publication as execution
from tfm_lakehouse import resource_supervisor as supervisor
from tfm_lakehouse import scalability_workspace as workspace


def main(request_path):
    if not sys.flags.isolated or not sys.flags.no_site or 'TFM_REAL_CONFIG' in os.environ:
        raise supervisor.SupervisorError('Invalid protected workload environment')
    with supervisor._directory(Path(request_path).parent) as fd:
        request = supervisor._read_record(fd, Path(request_path).name)
    config = request['configuration']
    root = Path(config['root'])
    invocation = os.environ.get('INVOCATION_ID')
    pid = os.getpid()
    membership = Path('/proc/self/cgroup').read_text().strip()
    status = dict(line.split(':', 1) for line in Path('/proc/self/status').read_text().splitlines())
    if (os.geteuid() != request['uid'] or os.geteuid() in (0, request['coordinator_uid'])
            or membership != '0::' + request['cgroup'] or not invocation
            or int(status['CapEff'].strip(), 16) != 0 or status['NoNewPrivs'].strip() != '1'
            or not os.statvfs('/sys/fs/cgroup').f_flag & os.ST_RDONLY):
        raise supervisor.SupervisorError('Protected workload identity differs')
    for path in ('/run/systemd/private', '/run/dbus/system_bus_socket',
                 f"/run/user/{request['coordinator_uid']}/bus",
                 f"/run/user/{request['coordinator_uid']}/systemd/private"):
        with socket.socket(socket.AF_UNIX) as channel:
            channel.settimeout(0.5)
            if channel.connect_ex(path) not in (errno.ENOENT, errno.EPERM, errno.EACCES):
                raise supervisor.SupervisorError('Protected workload management socket is reachable')
    with workspace.worker_view(root, request['mounts']):
        from tfm_lakehouse import resource_spark

        campaign = workspace.authorize_campaign(config['campaign_id'], config['owner_id'])
        if (campaign.root != root or execution.plan(campaign, config['run_id']) != config['execution']
                or resource_spark.spark_profile(root, 'workload') != config['spark']):
            raise supervisor.SupervisorError('Protected workload inputs differ')
        scratch = root / 'evidence' / 'workload'
        ready = {
            'request_sha256': supervisor._digest(request), 'pid': pid, 'uid': os.geteuid(),
            'invocation_id': invocation, 'cgroup': request['cgroup'],
            'tmp_device': os.stat('/tmp').st_dev,
            'tmp_filesystem': os.statvfs('/tmp').f_fsid,
            'control_protection_verified': True,
            'mount_namespace': os.stat('/proc/self/ns/mnt').st_ino,
        }
        with supervisor._directory(scratch) as fd:
            supervisor._write_record(fd, 'ready-staging.json', ready)
            os.rename('ready-staging.json', 'ready.json', src_dir_fd=fd, dst_dir_fd=fd)
            os.fsync(fd)
            grant = sys.stdin.buffer.readline(128)
            if grant != supervisor._digest(ready).encode() + b'\n':
                raise supervisor.SupervisorError('Missing protected workload release')
            os.environ.update(SPARK_LOCAL_IP='127.0.0.1', PYTHONDONTWRITEBYTECODE='1')
            _, gateway, spark_session, command = resource_spark._load_spark()
            event_log = Path(config['spark']['event_log'])
            event_log.mkdir(mode=0o700)
            owned = []
            failure = None
            try:
                with resource_spark._owned_gateway(gateway, owned, command):
                    with spark_session('tfm-protected-synthetic-execution', master=config['spark']['master'],
                                       campaign=campaign, event_log=event_log) as spark:
                        candidate = execution._build_candidate(spark, campaign, config)
            except BaseException as exc:
                failure = exc
            finally:
                if owned:
                    failure = resource_spark._close_gateway(owned[0], failure)
            if failure is not None:
                raise failure
            if len(owned) != 1 or owned[0].returncode != 0:
                raise supervisor.SupervisorError('Protected Spark gateway did not close successfully')
            supervisor._write_record(fd, 'candidate.json', candidate)
            supervisor._write_record(fd, 'application.json', {
                'contract_version': 1, 'execution_id': campaign.campaign_id,
                'request_sha256': supervisor._digest(request), 'invocation_id': invocation,
                'candidate_sha256': supervisor._digest(candidate), 'gateway_exit_code': 0,
            })
