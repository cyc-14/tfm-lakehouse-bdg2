"""Publish the two H09 weather products from one pinned synthetic input."""

from tfm_lakehouse import scalability_workspace as workspace
from tfm_lakehouse.gold import analytics, reconciliation
from tfm_lakehouse.gold.workload import _physical_schema
from tfm_lakehouse.ingestion.historical_snapshot import identity_sha256
from tfm_lakehouse.silver import silver_iqr_publication as iqr
from tfm_lakehouse.silver import silver_synthetic_publication as silver
from tfm_lakehouse.silver import weather_capture
from tfm_lakehouse.silver.weather_integrity import weather_tree_fingerprint

PRODUCTS = ('weather_observations', 'weather_coverage')
RECONCILIATION = 'h07-weather-silver-pairing-and-coverage-v1'


def intent_for(execution_id, name, dependencies, logical_schema):
    return {'execution_id': execution_id, 'publication_id': f'{execution_id}/{name}',
            'methodology': analytics.METHODOLOGY, 'dependencies': dependencies,
            'logical_schema': logical_schema}


def binding(marker, intent):
    keys = ('publication_id', 'delta_table_id', 'delta_version', 'commit_sha256',
            'output_rows', 'physical_tree_sha256')
    return {**{key: marker[key] for key in keys}, 'schema_sha256': identity_sha256(marker['schema']),
            'intent_sha256': identity_sha256(intent)}


def _publish(spark, folder, frame, intent):
    folder.mkdir(mode=0o700)
    silver._exclusive_json(folder / 'intent.json', intent)
    target = folder / 'table'
    (frame.write.format('delta').mode('errorifexists')
     .option('userMetadata', iqr._canonical(intent)).save(str(target)))
    commit = weather_capture._commit(spark, target, intent)
    actual = spark.read.format('delta').option('versionAsOf', commit['delta_version']).load(str(target))
    iqr._require(actual.schema.jsonValue() == _physical_schema(frame.schema), 'Synthetic Gold schema differs')
    return actual, {**commit, 'publication_id': intent['publication_id'],
                    'schema': actual.schema.jsonValue(), 'output_rows': actual.count(),
                    'physical_tree_sha256': weather_tree_fingerprint(target)}


def _publish_weather(spark, campaign, source, dependencies, *, prepared_destination=False):
    """Re-read observations from Delta for coverage, and reconcile both before sealing."""
    destination = workspace.validate_authorized_campaign(campaign) / 'gold'
    execution_id = campaign.campaign_id
    if prepared_destination or workspace.protected_view(campaign.root):
        iqr._require(destination.is_dir() and not any(destination.iterdir()),
                     'Reserved Gold mount contains existing products')
    else:
        destination.mkdir(mode=0o700)
    observations, coverage = PRODUCTS
    output = analytics.weather_observations(source)
    intent = intent_for(execution_id, observations, dependencies, output.schema.jsonValue())
    observed, marker = _publish(spark, destination / observations, output, intent)

    output = analytics.weather_coverage(observed)
    parent = {observations: identity_sha256(binding(marker, intent))}
    intent = intent_for(execution_id, coverage, parent, output.schema.jsonValue())
    diagnostic, diagnostics = _publish(spark, destination / coverage, output, intent)

    reconciliation.verify_weather(observed, diagnostic, source)
    for name, result in ((observations, marker), (coverage, diagnostics)):
        folder = destination / name
        iqr._require(result['output_rows'] > 0 and result['physical_tree_sha256'] ==
                     weather_tree_fingerprint(folder / 'table'), 'Synthetic Gold output changed or is empty')
        silver._exclusive_json(folder / 'completed.json', dict(result, reconciliation=RECONCILIATION))
