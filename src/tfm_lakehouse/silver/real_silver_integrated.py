"""Publish the remaining real Silver products within the cooperative grant."""
from datetime import date
from fractions import Fraction
import hashlib
import json
import os
from pathlib import Path
from time import monotonic

from pyspark import StorageLevel
from pyspark.sql import functions as F

from tfm_lakehouse import resource_supervisor as supervisor
from tfm_lakehouse.bronze_calibration import _delta_storage
from tfm_lakehouse.silver import contextual_capture, contextual_identity
from tfm_lakehouse.silver import real_silver_boundary as boundary
from tfm_lakehouse.silver import silver_iqr as method, silver_iqr_publication as iqr
from tfm_lakehouse.silver import silver_synthetic_publication as publication
from tfm_lakehouse.silver import weather_capture, weather_enrichment, weather_quality
from tfm_lakehouse.silver.metadata_enrichment import enrich_verified_metadata
from tfm_lakehouse.silver.real_silver_workload import _read_exact, _verify_grant, _LINEAGE
from tfm_lakehouse.silver.silver_quality import summarize_electricity_quality
from tfm_lakehouse.silver.weather_integrity import weather_tree_fingerprint

_REQUIRE = boundary._require


def _oracle(group):
    building, positions = group
    if len(positions) > 17544:
        raise ValueError('IQR oracle exceeds the pinned hourly population')
    eligible = [(Fraction(value), day, second) for value, state, temporal, day, second in positions
                if state == 'finite' and temporal == 'valid_nominal'
                and date(2016, 1, 1) <= day <= date(2017, 12, 31)]
    values = sorted(value for value, _, _ in eligible)
    n = len(values)
    grid = len({(day, second) for _, day, second in eligible if second % 3600 == 0})
    off_grid = sum(second % 3600 != 0 for _, _, second in eligible)
    result = dict(eligible_observation_count=n, covered_nominal_hours=grid,
                  off_grid_observation_count=off_grid, iqr_accepted=n >= 16667 and grid >= 16667,
                  valid_observation_coverage_accepted=n >= 16667,
                  nominal_hour_coverage_accepted=grid >= 16667)
    if n < 4:
        return building, result | dict.fromkeys((*iqr._DECIMAL_FIELDS, 'iqr_outlier_count',
                                                 'iqr_evaluable_count', 'iqr_zero_spread'))
    quartiles = []
    for numerator in (1, 3):
        idx, fraction = divmod(numerator * (n - 1), 4)
        quartiles.append(values[idx] if fraction == 0 else
                         (values[idx] * (4 - fraction) + values[idx + 1] * fraction) / 4)
    q1, q3 = quartiles
    spread = q3 - q1
    lower, upper = q1 - spread * Fraction(3, 2), q3 + spread * Fraction(3, 2)
    below, above = sum(value < lower for value in values), sum(value > upper for value in values)
    result.update(zip(iqr._DECIMAL_FIELDS, (q1, q3, spread, lower, upper), strict=True))
    result.update(iqr_evaluable_count=n, iqr_outlier_count=below + above, iqr_zero_spread=spread == 0)
    return building, result


def _verify_iqr(electrical, summary):
    projected = electrical.select('building_id', 'electricity_value_numeric', 'value_parse_status',
                                  'timestamp_parse_status', 'nominal_date', 'nominal_second_of_day')
    _REQUIRE(not projected.groupBy('building_id').count().where('count > 17544').limit(1).count(),
             'Electrical positions exceed the IQR oracle bound')
    oracle = dict(projected.rdd.map(lambda row: (row[0], tuple(row[1:])))
                  .groupByKey(2).map(_oracle).take(17))
    records = iqr._records(summary)
    _REQUIRE(set(oracle) == {row['building_id'] for row in records}, 'Independent IQR buildings differ')
    for row in records:
        for key, expected in oracle[row['building_id']].items():
            value = row[key]
            if key in iqr._DECIMAL_FIELDS and value is not None:
                value = Fraction(value)
            _REQUIRE(value == expected, f'Independent IQR verification differs for {key}')

    limits = {key: (item['lower_limit'], item['upper_limit']) for key, item in oracle.items()}

    @F.udf('struct<flag:boolean,status:string,side:string>')
    def classify(building, value, numeric, temporal, day):
        lower, upper = limits[building]
        if numeric != 'finite':
            return None, 'numeric_not_eligible', None
        if temporal != 'valid_nominal':
            return None, 'invalid_nominal_timestamp', None
        if not date(2016, 1, 1) <= day <= date(2017, 12, 31):
            return None, 'outside_study_period', None
        if lower is None:
            return None, 'insufficient_population', None
        ratio = Fraction(value)
        side = 'lower' if ratio < lower else 'upper' if ratio > upper else 'inside'
        return side != 'inside', 'evaluated', side

    annotated = method._annotate(electrical, summary).withColumn(
        '__independent', classify('building_id', 'electricity_value_numeric', 'value_parse_status',
                                  'timestamp_parse_status', 'nominal_date'))
    _REQUIRE(not annotated.where(
        ~F.col('is_iqr_outlier').eqNullSafe(F.col('__independent.flag')) |
        ~F.col('iqr_evaluation_status').eqNullSafe(F.col('__independent.status'))).limit(1).count(),
        'Independent IQR observation classification differs')
    sides = _records(annotated.groupBy('building_id', F.col('__independent.side').alias('side')).count(), 64)
    return records, sides


def _records(frame, limit):
    rows = frame.limit(limit + 1).collect()
    _REQUIRE(len(rows) <= limit, 'Diagnostic exceeded its verified aggregate bound')
    return [row.asDict(recursive=True) for row in rows]


def _identity(folder, intent, commit):
    return {'publication_id': intent['publication_id'], 'path': str(folder / 'table'),
            'intent_sha256': supervisor._digest(intent), **commit,
            'physical_tree_sha256': weather_tree_fingerprint(folder / 'table')}


def _evidence_hash(path):
    """Hash one retained artifact with a fixed upper bound."""
    with publication._open_regular(path, os.O_RDONLY) as handle:
        remaining = 16 * 1024**2
        digest = hashlib.sha256()
        while block := handle.read(min(65536, remaining + 1)):
            supervisor._check_io()
            remaining -= len(block)
            _REQUIRE(remaining >= 0, 'Integrated Silver evidence exceeds its bound')
            digest.update(block)
        return digest.hexdigest()


def _persist(spark, folder, frame, intent, parent_frames=(), *, verify_capture=None, expected_rows=None):
    """Reserve one commit, then read and check its exact historical version."""
    _REQUIRE(not any(folder.iterdir()), 'Reserved Silver product is not empty')
    intent = intent | {'logical_schema': frame.schema.jsonValue()}
    publication._exclusive_json(folder / 'intent.json', intent)
    target = folder / 'table'
    (frame.write.format('delta').mode('errorifexists')
     .option('userMetadata', iqr._canonical(intent)).save(str(target)))
    commit = weather_capture._commit(spark, target, intent)
    physical = spark.read.format('delta').option('versionAsOf', 0).load(str(target))
    schema = frame.schema.jsonValue()
    for field in schema['fields']:
        field['nullable'] = True
    _REQUIRE(physical.schema.jsonValue() == schema, 'Committed Silver schema differs')
    weather_capture._same_multiset(physical, frame)
    for parent in parent_frames:
        weather_capture._same_multiset(physical.select(*parent.columns), parent)
    identity = _identity(folder, intent, commit)
    if expected_rows is not None:
        _REQUIRE(physical.count() == expected_rows, 'Reconciled product cardinality differs')
        identity.update(output_rows=expected_rows, status='reconciled', schema=physical.schema.jsonValue())
    if verify_capture is not None:
        identity.update(verify_capture(physical))
    publication._exclusive_json(folder / 'completed.json', identity)
    return physical, identity


def _read_electrical(spark, folder, intent, published):
    commit = weather_capture._commit(spark, folder / 'table', intent)
    _REQUIRE(commit['delta_table_id'] == published['delta_table_id'] and
             commit['delta_version'] == published['delta_version'], 'Electrical parent identity differs')
    electrical = spark.read.format('delta').option('versionAsOf', 0).load(str(folder / 'table'))
    _REQUIRE(electrical.schema.jsonValue() == published['schema'], 'Electrical parent schema differs')
    return electrical, published | _identity(folder, intent, commit)


def _timezone_evidence(captured):
    status, resource, digest = contextual_capture._FIELDS
    _REQUIRE(not captured.where(
        ~F.col('metadata_timezone_status').isin('missing_row', 'missing_column') &
        ~F.col('metadata_timezone_status').eqNullSafe(F.col(status))).limit(1).count(),
        'Controlled timezone status differs')
    observed = captured.select('metadata_timezone', F.col(status).alias('status'),
                               F.col(resource).alias('resource'), F.col(digest).alias('sha256')).distinct()
    rows = observed.limit(17).collect()
    _REQUIRE(len(rows) <= 16, 'Timezone evidence exceeds its verified aggregate bound')
    return {'timezone_evidence': contextual_identity._merge_zone_evidence(rows)}


def execute_products(spark, campaign, evidence_fd, configuration, metadata, weather_pin,
                     electrical_intent, proof, confirm):
    """Execute the remaining products sequentially in the verified electrical JVM."""
    _verify_grant(campaign, evidence_fd, configuration)
    binding = configuration['real_silver']
    _, grant = boundary.load_execution(campaign, binding['approval_sha256'], binding['integrated_sha256'])
    _REQUIRE(grant['products'] == binding['products'] and
             boundary.destination_identities(grant, boundary._mount(campaign)) == binding['reservations'],
             'Integrated Silver authorization or reservations changed')
    electrical_folder = Path(grant['publication'])
    paths = {name: Path(value) for name, value in grant['products'].items()}
    evidence = Path(grant['evidence'])
    durations, products = {}, {}
    annexes = {}
    electrical, identity = _read_electrical(spark, electrical_folder, electrical_intent, proof)
    start = monotonic()

    def product_intent(name, **parents):
        return {'publication_id': paths[name].name, 'real_profile': grant['mode'],
                'grant_sha256': binding['integrated_sha256'],
                'bronze_binding_sha256': electrical_intent['input_binding_sha256'],
                'silver': identity, **parents}

    def diagnostics(name, value):
        # Decimal diagnostics retain exact text in JSON.
        serializable = json.loads(json.dumps(value, default=str, allow_nan=False))
        file = evidence / (name + '.json')
        publication._exclusive_json(file, serializable)
        annexes[file.name] = _evidence_hash(file)

    diagnostics('electrical-quality', _records(summarize_electricity_quality(electrical), 16))
    _publish_iqr(spark, electrical, identity, paths, products, binding['integrated_sha256'], diagnostics)
    durations['iqr_seconds'] = monotonic() - start

    start = monotonic()
    context = _publish_context(spark, electrical, metadata, paths, products, product_intent, diagnostics)
    durations['contextual_seconds'] = monotonic() - start

    start = monotonic()
    _publish_weather(spark, electrical, context, weather_pin, paths, products, product_intent, diagnostics,
                     proof['output_rows'])
    durations['weather_seconds'] = monotonic() - start
    confirm()
    _REQUIRE(weather_tree_fingerprint(electrical_folder / 'table') == identity['physical_tree_sha256'],
             'Electrical parent changed during integrated verification')
    for product in products.values():
        path = Path(product['path'])
        _REQUIRE(weather_tree_fingerprint(path) == product['physical_tree_sha256'],
                 'Published Silver tree changed during integrated verification')
    summary = {'status': 'passed', 'grant_sha256': binding['integrated_sha256'],
               'products': {name: {k: value[k] for k in ('path', 'delta_table_id', 'delta_version',
                                                         'commit_sha256', 'physical_tree_sha256')}
                            for name, value in products.items()},
               'durations': durations,
               'diagnostics_sha256': dict(annexes),
               'product_evidence_sha256': {
                   name: {file: _evidence_hash(paths[name] / file) for file in ('intent.json', 'completed.json')}
                   for name in products},
               'storage': {name: _delta_storage(Path(value['path'])) for name, value in products.items()},
               'electrical_output_rows': proof['output_rows']}
    diagnostics('integrated-proof', summary)
    supervisor._write_record(evidence_fd, 'integrated-silver.json', summary)



def _publish_iqr(spark, electrical, identity, paths, products, grant_sha, diagnostics, *, dependencies=None):
    with publication._release_on_exit() as release:
        summary = method.summarize_electricity_iqr(electrical)
        release.append(('IQR summary unpersist', summary.unpersist))
        summary.persist(StorageLevel.DISK_ONLY)
        records, sides = _verify_iqr(electrical, summary)
        intent = iqr._intent(identity, paths['iqr'].name, records)
        intent['grant_sha256'] = grant_sha
        if dependencies is not None:
            intent['dependencies'] = dependencies
        output = iqr._publication_frame(summary, intent)
        publication._exclusive_json(paths['iqr'] / 'intent.json', intent)
        target = paths['iqr'] / 'silver_iqr_limits'
        (output.write.format('delta').mode('errorifexists')
         .option('userMetadata', iqr._canonical(intent)).save(str(target)))
        completed, actual = iqr._verify_output(spark, target, output, intent)
        products['iqr'] = {'publication_id': paths['iqr'].name,
                           'delta_table_id': completed['delta_table_id'], 'delta_version': completed['delta_version'],
                           'commit_sha256': completed['commit_sha256'], 'path': str(target),
                           'physical_tree_sha256': weather_tree_fingerprint(target)}
        publication._exclusive_json(paths['iqr'] / 'completed.json', completed)
        diagnostics('iqr-results', {'limits': records, 'classification_counts': sides})
        return actual, sides


def _publish_context(spark, electrical, metadata, paths, products, product_intent, diagnostics, *,
                     resolve=None, expected_rows=None):
    options = {} if resolve is None else {'resolve_status': lambda name: resolve(name)[0]}
    view = enrich_verified_metadata(electrical, metadata, **options)
    measured = contextual_capture.measure_timezones(view, **({} if resolve is None else {'resolve': resolve}))
    captured, products['context-capture'] = _persist(
        spark, paths['context-capture'], measured,
        product_intent('context-capture', enrichment=contextual_identity.ENRICHMENT_VERSION), (electrical,),
        verify_capture=_timezone_evidence, expected_rows=expected_rows)
    context, products['contextual'] = _persist(
        spark, paths['contextual'], captured.select(*view.columns),
        product_intent('contextual', capture=products['context-capture'],
                       enrichment=contextual_identity.ENRICHMENT_VERSION), (electrical,), expected_rows=expected_rows)
    columns = [column for column in context.columns if column.startswith('metadata_')]
    diagnostics('contextual-quality', _records(context.groupBy('building_id', *columns).count(), 16))
    return context


def _publish_weather(spark, electrical, context, weather_pin, paths, products,
                     product_intent, diagnostics, expected_rows):
    item, path, lineage = weather_pin
    weather = _read_exact(spark, item, path)
    return publish_weather(spark, electrical, context, weather, item, lineage, paths,
                           products, product_intent, diagnostics, expected_rows)


def publish_weather(spark, electrical, context, weather, item, lineage, paths, products,
                    product_intent, diagnostics, expected_rows, *, record_counts=False):
    bad = F.lit(False)
    for name, value in zip(_LINEAGE, lineage, strict=True):
        bad = bad | ~F.col(name).eqNullSafe(F.lit(value))
    _REQUIRE(weather.count() == item['output_rows'] and not weather.where(bad).limit(1).count(),
             'Pinned Bronze weather cardinality or lineage differs')
    expected = weather_enrichment._associate(context, weather, bounded_candidates=True)
    with publication._release_on_exit() as release:
        release.append(('Weather association unpersist', expected.unpersist))
        expected.persist(StorageLevel.DISK_ONLY)
        captured, products['weather-capture'] = _persist(
            spark, paths['weather-capture'], expected,
            product_intent('weather-capture', contextual=products['contextual'],
                           association=weather_enrichment.ASSOCIATION_POLICY), (context,),
            expected_rows=expected_rows if record_counts else None)
    weather_silver, products['weather'] = _persist(
        spark, paths['weather'], captured, product_intent(
            'weather', contextual=products['contextual'], capture=products['weather-capture']), (context, electrical),
        expected_rows=expected_rows if record_counts else None)
    _REQUIRE(weather_silver.count() == expected_rows, 'Final electrical cardinality differs')
    reports = {
        'coverage': _records(weather_quality._coverage(weather_silver), 500),
        'variables': _records(weather_quality._variables(weather_silver), 4000),
        'sensitivity': _records(weather_quality._sensitivity(context, weather, bounded_candidates=True), 2000),
        'offset_distribution': _records(
            weather_silver.groupBy('weather_association_status', 'weather_offset_seconds').count(), 10810),
    }
    diagnostics('weather-quality', reports)
    return weather_silver

def verify_products(fd, binding):
    record = supervisor._read_record(fd, 'integrated-silver.json')
    with boundary.checked_directory(Path(binding['evidence']), binding['reservations']['evidence'][0]) as proof_fd:
        _REQUIRE(supervisor._read_record(proof_fd, 'integrated-proof.json') == record,
                 'Integrated Silver proof differs')
    _REQUIRE(record['status'] == 'passed' and record['grant_sha256'] == binding['integrated_sha256']
             and record.get('stage') == binding.get('stage')
             and set(record['products']) == set(binding['products']), 'Integrated Silver products are incomplete')
    expected_annexes = (set(binding['annexes']) if 'stage' in binding else
                        {'electrical-quality.json', 'iqr-results.json', 'contextual-quality.json',
                         'weather-quality.json'})
    _REQUIRE(set(record['diagnostics_sha256']) == expected_annexes, 'Integrated diagnostics are incomplete')
    for file in expected_annexes:
        _REQUIRE(_evidence_hash(Path(binding['evidence']) / file) == record['diagnostics_sha256'][file],
                 'Integrated Silver diagnostic changed')
    for name, value in record['products'].items():
        folder = Path(binding['products'][name])
        _REQUIRE(Path(value['path']).parent == folder and value['delta_version'] == 0,
                 'Integrated Silver output identity differs')
        with boundary.checked_directory(folder, binding['reservations'][name][0]) as folder_fd:
            _REQUIRE(boundary._identity(folder_fd) == binding['reservations'][name],
                     'Integrated Silver output reservation changed')
        with publication._open_regular(Path(value['path']) / '_delta_log' / '00000000000000000000.json',
                                       0) as commit:
            data = commit.read(128 * 1024 + 1)
        _REQUIRE(0 < len(data) <= 128 * 1024 and hashlib.sha256(data).hexdigest() == value['commit_sha256'],
                 'Integrated Silver terminal commit differs')
        for file in ('intent.json', 'completed.json'):
            _REQUIRE(_evidence_hash(folder / file) == record['product_evidence_sha256'][name][file],
                     'Integrated Silver terminal publication evidence differs')
    return record
