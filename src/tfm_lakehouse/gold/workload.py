"""Publish and attest Gold from the exact accepted real Silver versions."""

import json
import os
from pathlib import Path
from time import monotonic

from pyspark import StorageLevel
from pyspark.sql import functions as F

from tfm_lakehouse import resource_supervisor as supervisor
from tfm_lakehouse.gold import analytics as gold
from tfm_lakehouse.gold import boundary, reconciliation
from tfm_lakehouse.silver import real_silver_boundary as shared
from tfm_lakehouse.silver import real_silver_continuation as silver
from tfm_lakehouse.silver import real_silver_integrated as integrated
from tfm_lakehouse.silver import silver_iqr_publication as iqr
from tfm_lakehouse.silver import silver_synthetic_publication as publication
from tfm_lakehouse.silver import weather_capture
from tfm_lakehouse.silver.weather_integrity import weather_tree_fingerprint

_REQUIRE = boundary.require


def _jsonable(value):
    return json.loads(json.dumps(value, default=str, allow_nan=False))


def _read_json(path, mount, limit=128 * 1024):
    return json.loads(silver._read(path, limit, mount=mount))


def _physical_schema(schema):
    value = schema.jsonValue()
    for field in value['fields']:
        field['nullable'] = True
    return value


def _read_silver(spark, grant):
    mount = grant['mount_id']
    inputs = grant['inputs']
    request, _, electrical_pin, intent, completed = silver._electrical(mount)
    _REQUIRE(inputs['electrical'] == electrical_pin, 'Electrical Silver no longer matches the grant')
    electrical, identity = integrated._read_electrical(spark, request.output, intent, completed)
    context = silver._read_context(spark, inputs, mount)

    def read(name, commit_reader):
        pin = inputs[name]
        table = Path(pin['path'])
        intent = _read_json(table.parent / 'intent.json', mount)
        completed = _read_json(table.parent / 'completed.json', mount)
        commit = commit_reader(spark, table, intent)
        _REQUIRE(all(commit[key] == pin[key] == completed[key]
                     for key in ('delta_table_id', 'delta_version', 'commit_sha256')),
                 f'Accepted Silver {name} commit differs')
        result = spark.read.format('delta').option('versionAsOf', pin['delta_version']).load(str(table))
        schema = completed.get('schema')
        if schema is None:
            schema = intent['logical_schema']
            for field in schema['fields']:
                field['nullable'] = True
        _REQUIRE(result.schema.jsonValue() == schema, f'Accepted Silver {name} schema differs')
        return result, intent

    limits, iqr_intent = read('iqr', iqr._commit)
    weather, weather_intent = read('weather', weather_capture._commit)
    _REQUIRE(iqr_intent['silver'] == identity and iqr_intent['buildings'] == grant['cohort']
             and iqr_intent['method_version'] == iqr.IQR_METHOD,
             'IQR does not refer to the granted electrical snapshot')
    # Enriched intents retain the full parent and capture identities.
    for name in ('contextual', 'weather'):
        path = Path(inputs[name]['path'])
        evidence = _read_json(path.parent / 'intent.json', mount)
        _REQUIRE(evidence['silver'] == identity, f'{name} does not refer to granted electrical Silver')
    for parent, key in (('contextual', 'contextual'), ('weather-capture', 'capture')):
        _REQUIRE(all(weather_intent[key].get(k) == v for k, v in inputs[parent].items()),
                 f'Weather lineage differs for {parent}')
    return electrical, limits, context, weather


def _input_contract(electrical, limits, buildings, grant):
    values = F.col('electricity_value_numeric')
    status = F.col('value_parse_status')
    finite = status == 'finite'
    date, second = F.col('nominal_date'), F.col('nominal_second_of_day')
    gold.fail_if(
        electrical, ~F.coalesce(
            date.between(gold.START, gold.END) & second.between(0, 82800) & (second % 3600 == 0)
            & (F.col('timestamp_parse_status') == 'valid_nominal')
            & finite.eqNullSafe(values.isNotNull())
            & status.isNotNull() & F.col('is_missing').isNotNull()
            & (~finite | F.expr(f'try_cast(electricity_value_numeric AS {gold.SUM_INPUT})').isNotNull()),
            F.lit(False),
        ), 'Electrical input is outside the nominal grid or exact Gold decimal capacity',
    )
    keys = electrical.groupBy(*gold.KEY).count()
    gold.fail_if(keys, F.col('count') != 1, 'Electrical Silver contains repeated nominal positions')
    for frame, predicate, expected in (
        (electrical, F.lit(True), gold.HOURS),
        (buildings, F.col('site_id').isNotNull(), 1),
        (limits, F.col('iqr_accepted') & F.col('lower_limit').isNotNull() & F.col('upper_limit').isNotNull(), 1),
    ):
        rows = frame.groupBy('building_id').agg(F.count('*').alias('rows'),
                                                gold.count_if(predicate).alias('valid')).limit(17).collect()
        _REQUIRE({row.building_id for row in rows} == set(grant['cohort'])
                 and all(row.rows == row.valid == expected for row in rows),
                 'Electrical nominal grid, context or IQR population differs')


def _publish(spark, target, frame, grant, grant_sha):
    folder = target.parent
    folder.mkdir(mode=0o700)
    intent = {
        'publication_id': f'{boundary.RUN}/{folder.name}', 'methodology': gold.METHODOLOGY,
        'grant_sha256': grant_sha, 'runtime_sha256': grant['runtime_sha256'],
        'spark_profile_sha256': grant['spark_profile_sha256'],
        'study_period': grant['study_period'], 'coverage_reference_percent': grant['coverage_reference_percent'],
        'cohort': grant['cohort'], 'bronze_binding_sha256': grant['bronze_binding_sha256'],
        'silver_dependencies': {
            name: {key: value[key] for key in ('path', 'delta_version', 'physical_tree_sha256')} |
            {'delta_table_id': value.get('delta_table_id', value.get('delta_uuid'))}
            for name, value in grant['inputs'].items()
        },
        'logical_schema': frame.schema.jsonValue(),
    }
    publication._exclusive_json(folder / 'intent.json', intent)
    (frame.write.format('delta').mode('errorifexists')
     .option('userMetadata', iqr._canonical(intent)).save(str(target)))
    commit = weather_capture._commit(spark, target, intent)
    actual = spark.read.format('delta').option('versionAsOf', commit['delta_version']).load(str(target))
    _REQUIRE(actual.schema.jsonValue() == _physical_schema(frame.schema), 'Published Gold schema differs')
    return actual, integrated._identity(folder, intent, commit) | {'schema': actual.schema.jsonValue()}


def _verify_iqr_counts(periods, mount):
    path = Path(silver._targets('iqr')[1]) / 'iqr-results.json'
    raw = silver._read(path, mount=mount)
    _REQUIRE(boundary._sha(raw) == '66efeb5ce2cbe597a7b14f56dff555d1ac4878f5f67f4b66715e613f0509db6f',
             'Accepted IQR side counts differ')
    verify_iqr_counts(periods, json.loads(raw)['classification_counts'])


def verify_iqr_counts(periods, classifications):
    counts = {(row['building_id'], row['side']): row['count']
              for row in classifications}
    rows = (periods.where("scope = 'building' AND granularity = 'study'")
            .select('building_id', 'lower_outliers', 'upper_outliers', 'eligible_without_outliers').limit(17).collect())
    for row in rows:
        for side, field in (('lower', 'lower_outliers'), ('upper', 'upper_outliers'),
                            ('inside', 'eligible_without_outliers')):
            _REQUIRE(row[field] == counts.get((row.building_id, side), 0), 'Gold accepted IQR counts differ')


def _records(frame, limit, *order):
    if order:
        frame = frame.orderBy(*order)
    return _jsonable(integrated._records(frame, limit))


def _summaries(periods, profiles, observations, diagnostics):
    metrics = ('observed_kwh', 'intensity_kwh_m2', 'eligible_positions', 'expected_positions',
               'coverage_status', 'zero_positions', 'negative_positions', 'negative_kwh',
               'lower_outliers', 'upper_outliers', 'without_outliers_kwh',
               'eligible_without_outliers', 'excluded_kwh', 'absolute_difference_kwh', 'relative_difference')
    dimensions = ('scope', 'site_id', 'building_id', 'period_start')
    annual = periods.where("granularity IN ('year', 'study')")
    monthly = periods.where("granularity = 'month'")
    daily = periods.where("granularity = 'day'")
    daily_summaries = daily.groupBy('scope', 'site_id', 'building_id',
                                   F.year('period_start').alias('year')).agg(
        F.count('*').alias('days'),
        gold.count_if(F.col('coverage_status') == 'complete').alias('complete_days'),
        gold.count_if(F.col('coverage_status') == 'no_eligible').alias('days_without_eligible'),
        gold.count_if(~F.col('reference_eligible')).alias('days_below_reference'),
        F.min('observed_kwh').alias('min_daily_observed_kwh'),
        F.max('observed_kwh').alias('max_daily_observed_kwh'),
        F.min('coverage').alias('min_day_coverage'),
    )
    profile_columns = (
        'building_id', 'site_id', *gold.PROFILE, 'expected_positions', 'eligible_positions', 'coverage',
        'mean_hourly_kwh', 'min_hourly_kwh', 'max_hourly_kwh', 'zero_positions', 'outlier_positions',
    )
    pairs = observations.select(
        'site_id', 'weather_timestamp_original',
        F.explode(F.array(*[
            F.when(F.col(f'weather_{name}_paired').isNotNull(), F.lit(name))
            for name in gold.WEATHER_UNITS
        ])).alias('variable'),
    ).where('variable IS NOT NULL').groupBy('variable').agg(
        F.count('*').alias('pairs'),
        F.countDistinct('site_id', 'weather_timestamp_original').alias('distinct_site_weather_keys'),
    )
    return {
        'year_and_study': _records(annual.select(*dimensions, 'granularity', 'floor_area_m2',
                                                  'selected_buildings', 'contributing_buildings', *metrics),
                                   63, 'scope', 'site_id', 'building_id', 'granularity', 'period_start'),
        'month': _records(monthly.select(*dimensions, *metrics), 504, *dimensions),
        'daily_by_year': _records(daily_summaries, 42, 'scope', 'site_id', 'building_id', 'year'),
        'daily_cohort': _records(daily.where("scope = 'cohort'").select('period_start', *metrics), 731, 'period_start'),
        'profiles': _records(profiles.select(*profile_columns), 3376, 'building_id', *gold.PROFILE),
        'weather_study_by_building': _records(diagnostics.where('month_start IS NULL'), 128, 'building_id', 'variable'),
        'weather_site_keys': _records(pairs, 8, 'variable'),
        'weather_study_totals': _records(diagnostics.where('month_start IS NULL').groupBy('variable', 'unit').agg(
            *[F.sum(name).alias(name) for name in ('eligible_electrical', 'valid_pairs', 'unpaired_electrical',
                                                  'associated_variable_unavailable', 'missing_association',
                                                  'rejected_association', 'potential_special_codes')]
        ), 8, 'variable'),
    }


def publish_products(spark, electrical, limits, buildings, weather, publish, complete, verify_iqr):
    """Compute and reconcile all four products using the caller's publication paths."""
    tables = {}
    with publication._release_on_exit() as release:
        positions = gold.electrical_positions(electrical, limits, buildings, gold.calendar(spark))
        # Two products share the exact same classified grid within this session.
        release.append(('Gold positions unpersist', positions.unpersist))
        positions.persist(StorageLevel.DISK_ONLY)
        tables['energy_periods'] = publish('energy_periods', gold.energy_periods(positions))
        tables['energy_profiles'] = publish('energy_profiles', gold.energy_profiles(positions))
        positions.unpersist(blocking=True)
        reference = reconciliation.electrical_reference(electrical, limits)
        release.append(('Gold reference unpersist', reference.unpersist))
        reference.persist(StorageLevel.DISK_ONLY)
        reconciliation.verify_electrical(tables['energy_periods'], tables['energy_profiles'], reference, buildings)
        verify_iqr(tables['energy_periods'])
        reference.unpersist(blocking=True)
        for name in ('energy_periods', 'energy_profiles'):
            complete(name)

    tables['weather_observations'] = publish('weather_observations', gold.weather_observations(weather))
    tables['weather_coverage'] = publish('weather_coverage', gold.weather_coverage(tables['weather_observations']))
    reconciliation.verify_weather(tables['weather_observations'], tables['weather_coverage'], weather)
    for name in ('weather_observations', 'weather_coverage'):
        complete(name)


def execute(spark, campaign, evidence_fd, configuration, prepared):
    """Run one Spark session with publication, exact re-reads and reconciliation."""
    from tfm_lakehouse.silver.real_silver_workload import _verify_grant

    _verify_grant(campaign, evidence_fd, configuration, handler=supervisor._REAL_GOLD_HANDLER)
    request, grant = prepared
    started = monotonic()
    mount = grant['mount_id']
    guard = configuration['real_gold']
    digest = guard['approval_sha256']
    _REQUIRE(boundary._load(campaign, digest) == prepared
             and shared.destination_identities(grant, mount) == guard['reservations'],
             'Gold grant or reservation changed before processing')
    evidence = Path(grant['evidence'])
    with shared.checked_directory(evidence, mount) as fd:
        supervisor._write_record(fd, 'authorization.json', grant)
    electrical, limits, context, weather = _read_silver(spark, grant)
    buildings = gold.building_context(context)
    _input_contract(electrical, limits, buildings, grant)
    inputs_seconds = monotonic() - started
    tables = {}
    identities = {}
    times = {}

    def publish(name, frame):
        begin = monotonic()
        tables[name], identities[name] = _publish(spark, Path(grant['tables'][name]), frame, grant, digest)
        times[name] = monotonic() - begin
        return tables[name]

    expected_counts = dict(zip(boundary.TABLES, (15918, 3376, 280704, 3200), strict=True))

    def complete(name):
        count = tables[name].count()
        _REQUIRE(count == expected_counts[name], f'Gold {name} group cardinality differs')
        identities[name]['rows'] = count
        identities[name]['status'] = 'reconciled'
        publication._exclusive_json(Path(grant['tables'][name]).parent / 'completed.json', identities[name])

    publish_products(spark, electrical, limits, buildings, weather, publish, complete,
                     lambda periods: _verify_iqr_counts(periods, mount))

    summaries = _summaries(*(tables[name] for name in boundary.TABLES))
    boundary.verify_inputs(request, grant)
    _REQUIRE(boundary._load(campaign, digest) == prepared
             and shared.destination_identities(grant, mount) == guard['reservations'],
             'Gold terminal inputs, configuration or destinations differ')
    for item in identities.values():
        _REQUIRE(weather_tree_fingerprint(Path(item['path'])) == item['physical_tree_sha256'],
                 'Gold table tree changed before completion')
    with shared.checked_directory(evidence, mount) as fd:
        supervisor._write_record(fd, 'analytical-results.json', summaries)
        supervisor._write_record(fd, 'publication-manifest.json', {
            'status': 'reconciled', 'methodology': gold.METHODOLOGY, 'grant_sha256': digest,
            'silver_and_bronze_unchanged': True, 'products': identities,
            'input_verification_seconds': inputs_seconds, 'publication_seconds': times,
            'workload_seconds': monotonic() - started,
        })
    fingerprint = {name: integrated._evidence_hash(evidence / name) for name in
                   ('authorization.json', 'analytical-results.json', 'publication-manifest.json')}
    supervisor._write_record(evidence_fd, 'gold-proof.json', {'status': 'reconciled', 'files': fingerprint})


def verify_result(evidence_fd, record):
    """Verify the child's durable evidence after the supervised process exits."""
    binding = record['configuration']['real_gold']
    evidence = Path(binding['evidence'])
    proof = supervisor._read_record(evidence_fd, 'gold-proof.json')
    names = {'authorization.json', 'analytical-results.json', 'publication-manifest.json'}
    _REQUIRE(proof['status'] == 'reconciled' and set(proof['files']) == names, 'Gold proof is incomplete')
    _REQUIRE(proof['files']['authorization.json'] == binding['approval_sha256'], 'Gold grant proof differs')
    mount = binding['reservations']['evidence'][0]
    with shared.checked_directory(evidence, mount) as fd:
        _REQUIRE(shared._identity(fd) == binding['reservations']['evidence'], 'Gold evidence destination moved')
    _REQUIRE(all(integrated._evidence_hash(evidence / name) == digest
                 for name, digest in proof['files'].items()), 'Gold evidence SHA-256 differs')
    manifest = _read_json(evidence / 'publication-manifest.json', mount)
    _REQUIRE(manifest['status'] == 'reconciled' and manifest['silver_and_bronze_unchanged']
             and manifest['grant_sha256'] == binding['approval_sha256']
             and set(manifest['products']) == set(boundary.TABLES), 'Gold manifest is incomplete')
    with shared.checked_directory(Path(binding['products']['gold']), mount) as fd:
        _REQUIRE(shared._identity(fd) == binding['reservations']['gold'], 'Gold publication destination moved')
    for name, product in manifest['products'].items():
        target = Path(binding['products']['gold']) / name / 'table'
        _REQUIRE(str(target) == product['path'] and product['delta_version'] == 0
                 and product['status'] == 'reconciled', 'Gold product identity differs')
        _REQUIRE(supervisor._digest(_read_json(target.parent / 'intent.json', mount)) == product['intent_sha256']
                 and _read_json(target.parent / 'completed.json', mount) == product
                 and integrated._evidence_hash(target / '_delta_log/00000000000000000000.json') ==
                 product['commit_sha256'], 'Gold terminal product evidence differs')
    return proof
