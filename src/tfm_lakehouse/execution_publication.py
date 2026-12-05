"""Supervised publication and explicit historical selection of complete executions."""

from contextlib import contextmanager, ExitStack
from dataclasses import asdict
import os
from pathlib import Path
import sys

from tfm_lakehouse import execution_manifest as manifest
from tfm_lakehouse import resource_supervisor as supervisor
from tfm_lakehouse import scalability_workspace as workspace
from tfm_lakehouse.gold import synthetic as gold
from tfm_lakehouse.ingestion import historical_snapshot as bronze
from tfm_lakehouse.ingestion.bronze import run_bronze
from tfm_lakehouse.silver import contextual_publication, historical_publication as history
from tfm_lakehouse.silver import silver_iqr_publication as iqr
from tfm_lakehouse.silver import silver_synthetic_publication as silver
from tfm_lakehouse.silver import weather_capture, weather_publication

_RUN = 'h09-execution'


def plan(campaign, run_id, *, prepared_gold=False):
    """Build the same compact binding in the launcher and the authorized child."""
    manifest.require(run_id == _RUN, 'Invalid H09 supervisor run identifier')
    root = campaign.root
    config = manifest.config_for(root)
    workspace.validate_synthetic_config(root, config)
    gold_path = root / 'gold'
    fresh_gold = (gold_path.is_dir() and not any(gold_path.iterdir())
                  if prepared_gold or workspace.protected_view(root)
                  else not os.path.lexists(gold_path))
    manifest.require(not os.path.lexists(config.namespace) and fresh_gold,
                     'Execution destination is already used')
    manifest.require(all(not os.path.lexists(root / namespace / campaign.campaign_id)
                         for namespace in manifest.NAMESPACES.values()),
                     'Silver execution destination is already used')
    return {'profile': manifest.PROFILE, 'source_sha256': {
        name: supervisor._source(path)['sha256'] for name, path in config.sources.items()}}


def _verify_grant(campaign, evidence_fd, configuration):
    ticket = supervisor._read_record(evidence_fd, 'launch.json')['ticket']
    digest = supervisor._digest(ticket)
    directory = Path(os.readlink(f'/proc/self/fd/{evidence_fd}'))
    identity = asdict(supervisor.read_process_identity(os.getpid()))
    manifest.require(sys.flags.isolated == 1 and sys.flags.no_site == 1
                     and supervisor._ACTIVE_CHILD_GRANT.get() == digest
                     and directory == campaign.root / 'evidence' / _RUN
                     and configuration['handler'] == supervisor._EXECUTION_HANDLER
                     and supervisor._same(ticket['configuration'], configuration)
                     and supervisor._read_record(evidence_fd, 'child-identity.json') == {
                         'supervision': 'D46', 'identity': identity, 'ticket_sha256': digest},
                     'Execution requires the exact supervised child grant')


def execute(spark, campaign, evidence_fd, configuration):
    """Run inside the existing Spark supervisor and leave only a verified candidate."""
    _verify_grant(campaign, evidence_fd, configuration)
    record = _build_candidate(spark, campaign, configuration)
    supervisor._write_record(evidence_fd, manifest.VERIFIED, record)
    supervisor._write_record(evidence_fd, manifest.PROOF, {
        'execution_id': campaign.campaign_id, 'verified_sha256': supervisor._digest(record)})


def _build_candidate(spark, campaign, configuration, *, prepared_gold=False):
    """Produce the same data products after the caller verifies its launch grant."""
    root, execution_id = campaign.root, campaign.campaign_id
    plan_binding = configuration['execution']
    manifest.require(plan(campaign, configuration['run_id'], prepared_gold=prepared_gold) == plan_binding,
                     'Execution source or destination differs from the authorized plan')
    config = manifest.config_for(root)
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    outcome = run_bronze(spark, config)
    digest = bronze._file_sha256(Path(outcome['report_path']))
    selected = bronze.capture_bronze_identity(spark, config, outcome['run_id'], digest)
    manifest.require(plan_binding['source_sha256'] == {
        name: table['commit_metadata']['source_sha256'] for name, table in selected['tables'].items()},
        'Bronze differs from the authorized source')
    silver.publish_synthetic_silver(spark, config, outcome['run_id'], execution_id, root)
    contextual_publication.publish_synthetic_contextual(spark, config, execution_id, execution_id, root)
    weather_capture.create_synthetic_weather_capture(spark, config, execution_id, execution_id, execution_id,
                                                     execution_id, execution_id, root)
    weather_publication.publish_synthetic_weather(spark, config, execution_id, execution_id, execution_id, root)
    historical = history.capture_synthetic_publication_identity(spark, config, 'weather', execution_id, root, selected)
    historical_sha = bronze.identity_sha256(historical)
    with history.open_historical_synthetic_publication(spark, config, root, historical, historical_sha) as (_, weather):
        products = manifest.products_from_records(root, execution_id, historical, include_gold=False)
        gold._publish_weather(spark, campaign, weather, manifest.parents(products, ('weather',)),
                              prepared_destination=prepared_gold)

    record = {
        'manifest_schema': 'tfm-execution-manifest', 'contract_version': manifest.VERSION,
        'execution_id': execution_id, 'data_kind': 'synthetic', 'profile': manifest.PROFILE,
        'status': 'verified', 'history': {'identity': historical, 'sha256': historical_sha},
        'dataset': {'reference': config.dataset_reference, 'source_sha256': plan_binding['source_sha256']},
        'environment': {'spark_version': spark.version, 'spark_profile_sha256': supervisor._digest(configuration['spark']),
                        'sql_timezone': spark.conf.get('spark.sql.session.timeZone'),
                        'timezone_resources_sha256': bronze.identity_sha256(historical['timezone_evidence']),
                        'reproducibility': 'sealed-read-only'},
        'products': manifest.products_from_records(root, execution_id, historical),
    }
    manifest.validate(record, execution_id, accepted=False)
    manifest.verify_retained(root, execution_id, record)
    return record


def verify_result(evidence_fd, result):
    """After the child exits, corroborate the candidate in the D46 evidence phase."""
    config = result['configuration']
    root, execution_id = Path(config['root']), config['campaign_id']
    proof = supervisor._read_record(evidence_fd, manifest.PROOF)
    record, digest = manifest.read_record(root / 'evidence' / _RUN / manifest.VERIFIED)
    manifest.validate(record, execution_id, accepted=False)
    manifest.require(proof == {'execution_id': execution_id, 'verified_sha256': digest}
                     and config['handler'] == supervisor._EXECUTION_HANDLER and config['run_id'] == _RUN
                     and record['dataset']['source_sha256'] == config['execution']['source_sha256']
                     and record['environment']['spark_profile_sha256'] == supervisor._digest(config['spark']),
                     'Verified candidate differs from the supervised execution')
    manifest.verify_retained(root, execution_id, record)
    return proof


def _confirmed(root, execution_id):
    evidence = root / 'evidence' / _RUN
    try:
        completed, completed_sha = manifest.read_record(evidence / 'completed.json')
        watchdog, watchdog_sha = manifest.read_record(evidence / 'watchdog.json')
    except manifest.ExecutionError as exc:
        raise manifest.ExecutionError('Required supervised completion is unavailable') from exc
    config = completed.get('configuration', {})
    report = completed.get('watchdog', {})
    manifest.require(completed_sha == watchdog_sha
                     and not os.path.lexists(evidence / 'failure.json')
                     and completed.get('status') == watchdog.get('status') == 'supervised_success'
                     and completed.get('evidence_status') == 'confirmed'
                     and report.get('exit_code') == 0 and report.get('collection_complete') is True
                     and report.get('payload_granted') is True and report.get('outcome_received') is True
                     and report.get('first_stop') is None and report.get('unresolved_processes') == []
                     and config.get('campaign_id') == execution_id and config.get('root') == str(root)
                     and config.get('run_id') == _RUN and config.get('handler') == supervisor._EXECUTION_HANDLER,
                     'Required supervised completion differs')
    return completed, completed_sha


def _accepted_record(root, execution_id, launched=None):
    completed, completed_sha = _confirmed(root, execution_id)
    if launched is not None:
        manifest.require(supervisor._same(launched, completed), 'Returned supervision differs from retained evidence')
    with supervisor._directory(root / 'evidence' / _RUN) as fd:
        proof = verify_result(fd, completed)
    manifest.require(completed.get('execution') == proof, 'Supervisor did not confirm the candidate')
    candidate, digest = manifest.read_record(root / 'evidence' / _RUN / manifest.VERIFIED)
    manifest.require(digest == proof['verified_sha256'], 'Verified candidate changed during selection')
    return dict(candidate, status='accepted', supervision={
        'completed_sha256': completed_sha, 'verified_sha256': digest})


def _publish(evidence, record):
    """Promote once. A crash before rename leaves only a staging directory."""
    # The exclusive staging directory is the publication reservation. A second
    # caller cannot stage, and rename cannot replace a non-empty accepted dir.
    with supervisor._directory(evidence) as fd:
        manifest.require(not os.path.lexists(evidence / 'accepted'), 'Execution is already accepted')
        try:
            os.mkdir('acceptance-staging', mode=0o700, dir_fd=fd)
        except FileExistsError as exc:
            raise manifest.ExecutionError('Execution acceptance was already reserved') from exc
        with supervisor._directory(evidence / 'acceptance-staging') as staged:
            supervisor._write_record(staged, 'manifest.json', record)
        manifest.require(not os.path.lexists(evidence / 'accepted'), 'Execution is already accepted')
        os.rename('acceptance-staging', 'accepted', src_dir_fd=fd, dst_dir_fd=fd)
        try:
            os.fsync(fd)
        except OSError as exc:
            raise manifest.ExecutionError('Acceptance is visible but directory durability was not confirmed') from exc


def _launch_protected(campaign, workload_user):
    from tfm_lakehouse import protected_execution_proof as protected
    from tfm_lakehouse import protected_execution_systemd as systemd
    from tfm_lakehouse import resource_spark

    root = campaign.root
    configuration = supervisor._configuration(
        campaign, root / 'temp' / 'pytest-protected-execution', _RUN,
        supervisor._EXECUTION_HANDLER, supervisor.ExecutionParameters())
    configuration['spark'] = resource_spark.spark_profile(root, 'workload')
    evidence = supervisor.reserve_evidence(campaign, _RUN)
    with supervisor._directory(evidence) as fd:
        try:
            request, safety = systemd.run(campaign, evidence, configuration, workload_user)
            scratch = root / 'evidence' / 'workload'
            candidate, _ = manifest.read_record(scratch / 'candidate.json')
            application, _ = manifest.read_record(scratch / 'application.json')
            release, _ = manifest.read_record(evidence / 'release.json')
            manifest.validate(candidate, campaign.campaign_id, accepted=False)
            proof = protected.make_record(root, request, release, candidate, application, safety)
            supervisor._write_record(fd, manifest.VERIFIED, candidate)
            supervisor._write_record(fd, protected.RECORD, proof)
            record = protected.accepted_record(root, campaign.campaign_id, evidence)
            manifest.validate(record, campaign.campaign_id, accepted=True)
        except BaseException as error:
            try:
                supervisor._write_record(fd, 'failure.json', {
                    'status': 'protected_execution_failed', 'type': type(error).__name__,
                    'message': str(error)[:2000],
                    'notes': getattr(error, '__notes__', []),
                })
            except BaseException as secondary:
                supervisor._note(error, 'Could not retain protected execution failure', secondary)
            raise
    _publish(evidence, record)
    return supervisor._digest(record)


def launch_execution(campaign: workspace.Campaign, *, workload_user: str | None = None) -> str:
    """Publish a managed execution or use the existing session protocol for legacy callers."""
    if workload_user is not None:
        return _launch_protected(campaign, workload_user)
    launched = supervisor.launch_supervised_workload(
        campaign, campaign.root / 'temp' / 'pytest-h09-execution', _RUN,
        handler=supervisor._EXECUTION_HANDLER, parameters=supervisor.ExecutionParameters(),
    )
    manifest.require(launched['status'] == 'supervised_success' and launched['evidence_status'] == 'confirmed',
                     f'Execution failed under supervision: {launched["status"]}')
    root, execution_id = campaign.root, campaign.campaign_id
    accepted = _accepted_record(root, execution_id, launched)
    manifest.validate(accepted, execution_id, accepted=True)
    _publish(root / 'evidence' / _RUN, accepted)
    return supervisor._digest(accepted)


def _reconstruct(root, execution_id, version):
    if version == manifest.LOCAL_VERSION:
        from tfm_lakehouse import local_execution

        return local_execution.accepted_record(root, execution_id, root / 'evidence' / _RUN)
    if version == 2:
        from tfm_lakehouse import protected_execution_proof as protected

        return protected.accepted_record(root, execution_id, root / 'evidence' / _RUN)
    return _accepted_record(root, execution_id)


def _select(execution_id, owner_id, expected_sha256):
    manifest.require(manifest._hash(expected_sha256), 'A trusted manifest SHA-256 is required')
    try:
        root = workspace.authorize_campaign(execution_id, owner_id).root
    except (OSError, workspace.WorkspaceError) as exc:
        raise manifest.ExecutionError('Selected execution workspace is unavailable') from exc
    path = root / 'evidence' / _RUN / manifest.ACCEPTED
    accepted, digest = manifest.read_record(path)
    manifest.require(digest == expected_sha256, 'Accepted execution manifest SHA-256 differs')
    manifest.validate(accepted, execution_id, accepted=True)
    try:
        manifest.require(digest == supervisor._digest(_reconstruct(root, execution_id, accepted['contract_version'])),
                         'Accepted manifest differs from supervised completion')
    except (OSError, KeyError, TypeError, ValueError, iqr.IQRPublicationError, bronze.SnapshotError) as exc:
        raise manifest.ExecutionError('Required execution dependency is missing or differs') from exc
    return root, path, accepted


def _frame(spark, root, execution_id, role, product):
    pin = product['identity']
    folder = manifest._folder(root, role, execution_id)
    target = folder / 'table'
    intent = iqr._read(folder / 'intent.json')
    verifier = iqr._commit if role == 'electrical' else weather_capture._commit
    commit = verifier(spark, target, intent)
    manifest.require(all(commit[key] == pin[key] for key in ('delta_table_id', 'delta_version', 'commit_sha256')),
                     f'Historical execution Delta identity differs for {role}')
    frame = spark.read.format('delta').option('versionAsOf', pin['delta_version']).load(str(target))
    manifest.require(bronze.identity_sha256(frame.schema.jsonValue()) == pin['schema_sha256']
                     and frame.count() == pin['output_rows'], f'Historical schema or count differs for {role}')
    return frame


@contextmanager
def open_execution(spark, execution_id: str, owner_id: str, expected_sha256: str):
    """Select explicitly; evaluate Spark actions on the yielded frames inside the block."""
    root, path, accepted = _select(execution_id, owner_id, expected_sha256)
    pinned = accepted['history']
    config = manifest.config_for(root)
    with ExitStack() as locks:
        try:
            _, weather = locks.enter_context(history.open_historical_synthetic_publication(
                spark, config, root, pinned['identity'], pinned['sha256']))
            source = locks.enter_context(bronze.open_historical_bronze(spark, config, pinned['identity']['bronze']))
            frames = {f'bronze_{name}': frame for name, frame in source.items()}
            for role, product in accepted['products'].items():
                if role not in frames:
                    frames[role] = weather if role == 'weather' else _frame(spark, root, execution_id, role, product)
        except (OSError, KeyError, TypeError, ValueError, iqr.IQRPublicationError, bronze.SnapshotError) as exc:
            raise manifest.ExecutionError('Required execution table cannot be materialized') from exc
        yield accepted, frames
        manifest.require(manifest.read_record(path)[1] == expected_sha256, 'Accepted manifest changed during use')
        manifest.require(supervisor._digest(_reconstruct(root, execution_id, accepted['contract_version'])) ==
                         expected_sha256,
                         'Execution dependencies changed during use')
