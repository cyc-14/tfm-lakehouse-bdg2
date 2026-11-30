"""One exact real Gold grant over the accepted H06 snapshot."""

from contextvars import ContextVar
import hashlib
import json
import os
from pathlib import Path
import shutil

from tfm_lakehouse import resource_supervisor as supervisor
from tfm_lakehouse import scalability_workspace as workspace
from tfm_lakehouse.gold.analytics import END, METHODOLOGY, START
from tfm_lakehouse.silver import real_silver_boundary as shared
from tfm_lakehouse.silver import real_silver_continuation as silver
from tfm_lakehouse.silver import real_silver_preflight as preflight
from tfm_lakehouse.silver.weather_integrity import weather_tree_fingerprint

RUN = 'gold-v1-' + shared.BRONZE_RUN
OWNER = 'analytical-gold'
GRANT = 'gold-execution.json'
OUTPUT = preflight._ROOT / 'data/lakehouse/real/gold' / RUN
EVIDENCE = preflight._ROOT / 'data/checks/real-gold' / RUN
TABLES = ('energy_periods', 'energy_profiles', 'weather_observations', 'weather_coverage')
ACCEPTANCE = silver.EVIDENCE / 'integrated-acceptance.json'
INVENTORY = silver.EVIDENCE / 'SHA256SUMS.acceptance'
INVENTORY_SHA = '23860949d274232d6b4384b6481b4e81f64f565be43db36111fa7f04099905ce'
_ACTIVE = ContextVar('real_gold_parent_grant', default=None)
require = shared._require


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _accepted_inputs(mount):
    inventory = silver._read(INVENTORY, mount=mount)
    require(_sha(inventory) == INVENTORY_SHA, 'H06 acceptance inventory differs')
    pins = dict((path, sha) for sha, path in (line.split('  ', 1) for line in inventory.decode().splitlines()))
    acceptance = silver._read(ACCEPTANCE, mount=mount)
    require(pins[str(ACCEPTANCE)] == _sha(acceptance), 'H06 integrated acceptance differs')
    accepted = json.loads(acceptance)
    require(accepted['status'] == 'passed' and accepted['bronze_inputs_unchanged'],
            'H06 integrated status differs')
    request, historical, electrical, _, _ = silver._electrical(mount)
    require(electrical == accepted['electrical'] and request.bronze_run_id == shared.BRONZE_RUN,
            'H06 electrical identity differs')
    products = {}
    predecessor_records = {}
    for stage in silver.STAGES:
        record = silver._dependency(stage, mount)
        require(record['authorization_sha256'] == accepted['grants'][stage]
                and record['supervision_sha256'] == pins[record['supervision_evidence']],
                'H06 predecessor grant or terminal evidence differs')
        predecessor_records[stage] = record['supervision_sha256']
        products.update(record['products'])
    require(products == accepted['publications_and_captures'], 'H06 predecessor identities differ')
    return request, historical, {'electrical': electrical, **products}, predecessor_records


def authorization(campaign):
    """Build the grant from exact retained publications and the current executable."""
    root = workspace._lexical_root(campaign.root)
    require(root.name == campaign.campaign_id == RUN and campaign.owner_id == OWNER,
            'Gold campaign identity differs')
    mount = shared._mount(campaign)
    request, historical, inputs, predecessors = _accepted_inputs(mount)
    for path in (OUTPUT, EVIDENCE):
        require(preflight._excluded(path.parent.relative_to(preflight._ROOT))
                and preflight._excluded(path.relative_to(preflight._ROOT)),
                'Gold destination is not excluded from Git')
        with shared.checked_directory(path.parent, mount):
            pass
        workspace._reject_submounts(path.parent)
    from tfm_lakehouse.resource_spark import spark_profile

    grant = {
        'authorization': 'execute_gold_once', 'stage': 'gold', 'mode': 'real',
        'run': RUN, 'owner_id': OWNER, 'handler': supervisor._REAL_GOLD_HANDLER,
        'module': supervisor._CHILD_MODULE, 'executable': supervisor._interpreter(),
        'methodology': METHODOLOGY, 'study_period': [str(START), str(END)],
        'coverage_reference_percent': 95, 'cohort': historical['cohort'],
        'acceptance_inventory': str(INVENTORY), 'acceptance_inventory_sha256': INVENTORY_SHA,
        'bronze_binding_sha256': supervisor._digest(historical['request']),
        'bronze': historical['request'], 'inputs': inputs, 'predecessor_sha256': predecessors,
        'products': {'gold': str(OUTPUT)}, 'evidence': str(EVIDENCE),
        'tables': {name: str(OUTPUT / name / 'table') for name in TABLES},
        'root': str(root), 'mount_id': mount, 'supervisor_evidence': str(root / 'evidence' / RUN),
        'temporary': str(root / 'temp'), 'spark_local': str(root / 'spark-local'),
        'spark_conf': str(root / 'spark-conf'), 'basetemp': str(root / 'temp' / ('pytest-' + RUN)),
        'runtime_sha256': supervisor._digest(shared.runtime_inventory(campaign)),
        'spark_profile_sha256': supervisor._digest(spark_profile(root, RUN)),
        'effects': ['read_exact_silver_publications_and_captures', 'attest_pinned_bronze_and_source_files',
                    'write_exclusive_gold_publication_and_evidence', 'write_isolated_spark_and_supervisor_files',
                    'discard_process_output_to_dev_null'],
    }
    return request, grant


def _load(campaign, digest):
    require(isinstance(digest, str) and preflight._SHA.fullmatch(digest), 'Gold grant SHA-256 is required')
    mount = shared._mount(campaign)
    raw = silver._read(campaign.root / 'spark-conf' / GRANT, mount=mount)
    require(_sha(raw) == digest, 'Gold grant SHA-256 differs')
    request, grant = authorization(campaign)
    require(raw == supervisor._encode(grant), 'Gold grant differs from the current authorized configuration')
    return request, grant


def configure(campaign, basetemp, run, parameters, reservations):
    digest = parameters.approval_sha256
    require(reservations is not None or _ACTIVE.get() == digest, 'Explicit Gold activation is required')
    _, grant = _load(campaign, digest)
    require(str(basetemp) == grant['basetemp'] and run == RUN, 'Gold run or temporary path differs')
    if reservations is not None:
        require(reservations == shared.destination_identities(grant, grant['mount_id']),
                'Gold destinations moved')
    return {'mode': 'real', 'stage': 'gold', 'approval_sha256': digest,
            'products': grant['products'], 'evidence': grant['evidence'], 'reservations': reservations}


def verify_inputs(request, grant):
    """Attest sources and the retained Silver trees without executing upstream transformations."""
    preflight.verify_real_silver_inputs(request, authorized=request)
    mount = grant['mount_id']
    for item in grant['inputs'].values():
        path = Path(item['path'])
        workspace._reject_submounts(path)
        with shared.checked_directory(path, mount) as fd:
            identity = shared._identity(fd)
            require(weather_tree_fingerprint(path) == item['physical_tree_sha256'],
                    'Gold input physical tree differs')
        with shared.checked_directory(path, mount) as fd:
            require(shared._identity(fd) == identity, 'Gold input folder moved')
        workspace._reject_submounts(path)


def reserve(campaign, binding, run):
    _, grant = _load(campaign, binding['approval_sha256'])
    require(run == RUN and grant['products'] == binding['products'] and grant['evidence'] == binding['evidence'],
            'Gold reservation differs from grant')
    return shared._reserve_destinations(
        grant, binding['approval_sha256'], run, grant['mount_id'], handler=supervisor._REAL_GOLD_HANDLER,
    )


def prepare(campaign, evidence_fd, configuration):
    """Validate the child grant and restrict writes before the JVM can start."""
    from tfm_lakehouse.silver.real_silver_workload import _verify_grant

    _verify_grant(campaign, evidence_fd, configuration, handler=supervisor._REAL_GOLD_HANDLER)
    binding = configuration['real_gold']
    request, grant = _load(campaign, binding['approval_sha256'])
    require(supervisor._digest(configuration['spark']) == grant['spark_profile_sha256'],
            'Effective Spark profile differs')
    verify_inputs(request, grant)
    shared.protect_writes(campaign, grant, binding)
    return request, grant


def create_authorization():
    """Initialize a fresh private workspace and retain the one-shot Gold grant."""
    with shared.linux._absolute_directory(preflight._ROOT) as fd:
        mount = shared.linux._mount_id(fd)
    _, _, _, _ = _accepted_inputs(mount)
    for path in (OUTPUT.parent, EVIDENCE.parent):
        require(preflight._excluded(path.relative_to(preflight._ROOT)), 'Gold root is not excluded from Git')
        with shared.checked_directory(path.parent, mount) as fd:
            try:
                os.mkdir(path.name, mode=0o700, dir_fd=fd)
                os.fsync(fd)
            except FileExistsError:
                pass
        with shared.checked_directory(path, mount):
            pass
    campaign = workspace.reserve_campaign(RUN, OWNER)
    jars = campaign.root / 'ivy' / 'jars'
    jars.mkdir(mode=0o700)
    reference = workspace.SCALABILITY_ROOT / silver._stage_id('weather') / 'ivy' / 'jars'
    config = silver._read(silver.EVIDENCE / 'weather-configuration.json', mount=mount)
    require(_sha(config) == '0ce66397fb6e5dd01bfc809d888e59e9cd358133f393e7cd3d98792f6316cdd9',
            'Accepted offline Spark configuration differs')
    fingerprints = json.loads(config)['spark']['jars_sha256']
    from tfm_lakehouse.resource_spark import _digest_jar
    with shared.checked_directory(reference, mount):
        for name in workspace.CAMPAIGN_JARS:
            fingerprint = _digest_jar(reference / name)
            require(fingerprint == fingerprints[name], 'Accepted offline JAR differs')
            with (reference / name).open('rb') as source, (jars / name).open('xb') as destination:
                shutil.copyfileobj(source, destination)
            require(_digest_jar(jars / name) == fingerprint, 'Offline JAR copy differs')
    _, grant = authorization(campaign)
    with shared.checked_directory(campaign.root / 'spark-conf', mount) as fd:
        supervisor._write_record(fd, GRANT, grant)
    return campaign.root / 'spark-conf' / GRANT, supervisor._digest(grant)


def launch(digest):
    """Activate the exact grant through the registered parent entry point."""
    root = workspace.SCALABILITY_ROOT / RUN
    expected = str(root / 'spark-conf' / GRANT)
    require(os.environ.get('TFM_REAL_CONFIG') == expected, 'TFM_REAL_CONFIG must name the exact Gold grant')
    del os.environ['TFM_REAL_CONFIG']
    token = _ACTIVE.set(digest)
    try:
        campaign = workspace.authorize_campaign(RUN, OWNER)
        request, grant = _load(campaign, digest)
        verify_inputs(request, grant)
        return supervisor.launch_supervised_workload(
            campaign, root / 'temp' / ('pytest-' + RUN), RUN, handler=supervisor._REAL_GOLD_HANDLER,
            parameters=supervisor.RealGoldParameters(digest),
        )
    finally:
        _ACTIVE.reset(token)
        os.environ['TFM_REAL_CONFIG'] = expected
