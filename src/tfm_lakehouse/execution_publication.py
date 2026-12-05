"""Supervised publication and explicit historical selection of complete executions."""

from contextlib import contextmanager, ExitStack
from dataclasses import asdict
from io import TextIOWrapper
import json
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


def plan(campaign, run_id, *, prepared_gold=False, bronze_min_partitions=1):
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
    result = {'profile': manifest.PROFILE, 'source_sha256': {
        name: supervisor._source(path)['sha256'] for name, path in config.sources.items()}}
    if bronze_min_partitions != 1:
        manifest.require(type(bronze_min_partitions) is int and bronze_min_partitions == 2,
                         'Invalid synthetic Bronze partition minimum')
        result['bronze_min_partitions'] = bronze_min_partitions
    return result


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
    partitions = plan_binding.get('bronze_min_partitions', 1)
    manifest.require(plan(campaign, configuration['run_id'], prepared_gold=prepared_gold,
                          bronze_min_partitions=partitions) == plan_binding,
                     'Execution source or destination differs from the authorized plan')
    config = manifest.config_for(root)
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    options = {} if partitions == 1 else {'minimum_write_partitions': partitions}
    outcome = run_bronze(spark, config, **options)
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


def _build_real_candidate(spark, campaign, request):
    """Produce real products inside a worker with a verified local request."""
    from tfm_lakehouse.comparison.bdg2_comparison import APPROVED_BUILDINGS
    from tfm_lakehouse.gold import analytics, workload as gold_workload
    from tfm_lakehouse.silver import contextual_identity, real_silver_integrated as integrated
    from tfm_lakehouse.silver import real_silver_workload as real
    from tfm_lakehouse.silver.silver_electricity_integrated import transform_selected_electricity

    manifest.require(campaign.profile == 'real' and request['policy'] == manifest.REAL_POLICY,
                     'Real products require a verified real execution request')
    root, run_id = workspace.validate_authorized_campaign(campaign), campaign.campaign_id
    binding = request['execution']
    config = manifest.real_config(root, binding['sources'])
    london = Path(binding['london'])
    resolve_zone = contextual_identity.historical_zone(london)
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    outcome = run_bronze(spark, config)
    digest = bronze._file_sha256(Path(outcome['report_path']))
    selected, report = bronze._inspect(config, outcome['run_id'], digest)
    manifest.require(binding['source_sha256'] == {
        name: table['commit_metadata']['source_sha256'] for name, table in selected['tables'].items()},
        'Real Bronze differs from the authorized source inventory')
    items = {item['name']: item for item in report['tables']}
    historical = {'bronze': selected, 'sources': binding['sources'],
                  'timezone_evidence': contextual_identity.historical_zone_records(london)}
    products = manifest._bronze_products(historical)
    for role, product in products.items():
        manifest.require(product['identity']['output_rows'] == manifest.REAL_ROWS[role],
                         f'Unexpected real Bronze cardinality for {role}')

    capture_roles = {'context-capture': 'contextual_capture', 'weather-capture': 'weather_capture'}
    paths = {name: manifest.real_folder(root, run_id, capture_roles.get(name, name))
             for name in ('electrical', 'iqr', 'context-capture', 'contextual', 'weather-capture', 'weather')}
    for folder in paths.values():
        folder.mkdir(mode=0o700)
    diagnostics_path = root / 'evidence' / 'workload'
    stage_products = {}

    def diagnostics(name, value):
        normalized = json.loads(json.dumps(value, default=str, allow_nan=False))
        silver._exclusive_json(diagnostics_path / f'{name}.json', normalized)

    def dependencies(role):
        for parent in manifest.REAL_GRAPH[role]:
            if parent not in products:
                products[parent] = manifest.real_product(root, run_id, parent, products)
        return manifest.parents(products, manifest.REAL_GRAPH[role])

    def product_intent(name, **parents):
        role = capture_roles.get(name, name)
        return {'publication_id': paths[name].name, 'real_profile': 'real',
                'bronze_binding_sha256': bronze.identity_sha256(selected),
                'silver': electrical_id, 'dependencies': dependencies(role), **parents}

    def lineage(name):
        item = items[name]
        return item['source_uri'], item['source_sha256'], config.data_kind, config.dataset_reference

    with bronze.open_pinned_bronze(spark, config, selected) as frames:
        real._verify_cohort(frames['metadata'], items['metadata'], lineage('metadata'), APPROVED_BUILDINGS)
        item = items['electricity']
        frame = transform_selected_electricity(frames['electricity'],
                                               selection={'run_id': report['run_id'], 'tables': [item]})
        witness = root / 'temp' / 'electrical-expected.jsonl'
        with bronze._regular(config.electricity) as raw, witness.open('x', encoding='utf-8') as out:
            source = TextIOWrapper(raw, encoding='utf-8-sig', newline='')
            try:
                counts = real._write_expected(source, out, APPROVED_BUILDINGS, lineage('electricity'),
                                              report['run_id'], item['delta_version'], item['table_path'], real=True)
            finally:
                source.detach()
        manifest.require(counts['wide_rows'] == item['output_rows'], 'Electrical CSV and Bronze counts differ')
        schema = ', '.join(f'{name} {dtype}' for name, dtype in real._SCHEMA)
        expected = spark.read.schema(schema).option('mode', 'FAILFAST').json(witness.as_uri())
        intent = {'publication_id': paths['electrical'].name, 'source_run_id': report['run_id'],
                  'manifest_sha256': digest, 'source_tables': selected['tables'],
                  'source_manifest_sha256': binding['inventory_sha256'],
                  'dependencies': dependencies('electrical'), 'transform_version': real.boundary.TRANSFORM,
                  'input_rows': counts['wide_rows'], 'output_rows': counts['positions'],
                  'profile': {'identity': real.boundary.PROFILE, 'data_kind': 'real',
                              'buildings': list(APPROVED_BUILDINGS)}}
        published = silver._persist_publication(spark, paths['electrical'], frame, intent,
                                                 expected=expected, reserved=True)
        electrical, electrical_id = integrated._read_electrical(spark, paths['electrical'], intent, published)
        diagnostics('electrical-quality', integrated._records(integrated.summarize_electricity_quality(electrical), 16))
        limits, classifications = integrated._publish_iqr(
            spark, electrical, electrical_id, paths, stage_products, binding['approval_sha256'], diagnostics,
            dependencies=dependencies('iqr'))
        context = integrated._publish_context(spark, electrical, frames['metadata'], paths, stage_products,
                                              product_intent, diagnostics, resolve=resolve_zone,
                                              expected_rows=manifest.REAL_ROWS['contextual'])
        manifest.require(stage_products['context-capture']['timezone_evidence'] == historical['timezone_evidence'],
                         'Worker timezone resources differ from the historical profile')
        weather = integrated.publish_weather(spark, electrical, context, frames['weather'], items['weather'],
                                             lineage('weather'), paths, stage_products, product_intent, diagnostics,
                                             manifest.REAL_ROWS['weather'], record_counts=True)
        buildings = analytics.building_context(context)
        gold_workload._input_contract(electrical, limits, buildings, {'cohort': APPROVED_BUILDINGS})
        gold_markers = {}

        def publish(role, frame):
            folder = manifest.real_folder(root, run_id, role)
            intent = gold.intent_for(run_id, role, dependencies(role), frame.schema.jsonValue())
            actual, marker = gold._publish(spark, folder, frame, intent)
            gold_markers[role] = marker
            # Coverage uses the committed observations before the paired reconciliation completes.
            products[role] = manifest.real_product(root, run_id, role, products, finalized=False)
            return actual

        def complete(role):
            marker = gold_markers[role]
            manifest.require(marker['output_rows'] == manifest.REAL_ROWS[role], f'Real Gold count differs for {role}')
            silver._exclusive_json(manifest.real_folder(root, run_id, role) / 'completed.json',
                                   dict(marker, status='reconciled'))

        gold_workload.publish_products(spark, electrical, limits, buildings, weather, publish, complete,
                                        lambda periods: gold_workload.verify_iqr_counts(periods, classifications))
        contextual_identity.historical_zone(london)

    record = {
        'manifest_schema': 'tfm-execution-manifest', 'contract_version': manifest.LOCAL_VERSION,
        'execution_id': run_id, 'data_kind': 'real', 'profile': manifest.REAL_PROFILE, 'status': 'verified',
        'history': {'identity': historical, 'sha256': bronze.identity_sha256(historical)},
        'dataset': {'reference': config.dataset_reference, 'source_sha256': binding['source_sha256'],
                    'inventory_sha256': binding['inventory_sha256']},
        'environment': {'spark_version': spark.version, 'spark_profile_sha256': supervisor._digest(request['spark']),
                        'sql_timezone': spark.conf.get('spark.sql.session.timeZone'),
                        'timezone_resources_sha256': bronze.identity_sha256(historical['timezone_evidence']),
                        'reproducibility': 'sealed-read-only'},
        'products': manifest.real_products_from_records(root, run_id, historical),
    }
    manifest.validate(record, run_id, accepted=False)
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


def _select(execution_id, owner_id, expected_sha256, *, profile='synthetic'):
    manifest.require(manifest._hash(expected_sha256), 'A trusted manifest SHA-256 is required')
    try:
        options = {} if profile == 'synthetic' else {'profile': profile}
        root = workspace.authorize_campaign(execution_id, owner_id, **options).root
    except (OSError, workspace.WorkspaceError) as exc:
        raise manifest.ExecutionError('Selected execution workspace is unavailable') from exc
    path = root / 'evidence' / _RUN / manifest.ACCEPTED
    accepted, digest = manifest.read_record(path)
    manifest.require(digest == expected_sha256, 'Accepted execution manifest SHA-256 differs')
    manifest.validate(accepted, execution_id, accepted=True)
    manifest.require(accepted['data_kind'] == profile, 'Accepted execution profile differs')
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


def _real_frame(spark, root, execution_id, role, product):
    pin = product['identity']
    target = manifest.real_table(root, execution_id, role)
    intent = iqr._read(target.parent / 'intent.json')
    commit_reader = iqr._commit if role == 'iqr' else weather_capture._commit
    commit = commit_reader(spark, target, intent)
    manifest.require(all(commit[key] == pin[key] for key in ('delta_table_id', 'delta_version', 'commit_sha256')),
                     f'Real execution Delta identity differs for {role}')
    frame = spark.read.format('delta').option('versionAsOf', pin['delta_version']).load(str(target))
    manifest.require(bronze.identity_sha256(frame.schema.jsonValue()) == pin['schema_sha256']
                     and frame.count() == pin['output_rows'], f'Real execution schema or count differs for {role}')
    return frame


@contextmanager
def open_execution(spark, execution_id: str, owner_id: str, expected_sha256: str, *, profile='synthetic', roles=None):
    """Select explicitly; evaluate Spark actions on the yielded frames inside the block."""
    root, path, accepted = _select(execution_id, owner_id, expected_sha256, profile=profile)
    pinned = accepted['history']
    requested = tuple(accepted['products']) if roles is None else tuple(roles)
    manifest.require(len(set(requested)) == len(requested) and set(requested) <= accepted['products'].keys(),
                     'Unknown or repeated execution product')
    with ExitStack() as locks:
        try:
            if profile == 'real':
                frames = {}
                if any(role.startswith('bronze_') for role in requested):
                    config = manifest.real_config(root, pinned['identity']['sources'])
                    sources = locks.enter_context(bronze.open_pinned_bronze(spark, config, pinned['identity']['bronze']))
                    frames.update({f'bronze_{name}': frame for name, frame in sources.items()})
                for role in requested:
                    if role not in frames:
                        frames[role] = _real_frame(spark, root, execution_id, role, accepted['products'][role])
            else:
                config = manifest.config_for(root)
                _, weather = locks.enter_context(history.open_historical_synthetic_publication(
                    spark, config, root, pinned['identity'], pinned['sha256']))
                source = locks.enter_context(bronze.open_historical_bronze(spark, config, pinned['identity']['bronze']))
                frames = {f'bronze_{name}': frame for name, frame in source.items()}
                for role in requested:
                    if role not in frames:
                        frames[role] = (weather if role == 'weather'
                                        else _frame(spark, root, execution_id, role, accepted['products'][role]))
        except (OSError, KeyError, TypeError, ValueError, iqr.IQRPublicationError, bronze.SnapshotError) as exc:
            raise manifest.ExecutionError('Required execution table cannot be materialized') from exc
        yield accepted, {role: frames[role] for role in requested}
        manifest.require(manifest.read_record(path)[1] == expected_sha256, 'Accepted manifest changed during use')
        manifest.require(supervisor._digest(_reconstruct(root, execution_id, accepted['contract_version'])) ==
                         expected_sha256,
                         'Execution dependencies changed during use')
