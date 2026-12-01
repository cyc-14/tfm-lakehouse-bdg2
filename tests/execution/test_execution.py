"""Verify one fresh supervised H09 chain and explicit historical selection."""

from copy import deepcopy
import os
from pathlib import Path
from shutil import copyfile
from uuid import uuid4

import pytest

from tfm_lakehouse import execution_manifest as manifest
from tfm_lakehouse import execution_publication as execution
from tfm_lakehouse import resource_supervisor as supervisor
from tfm_lakehouse import scalability_workspace as workspace
from tfm_lakehouse.comparison.bdg2_comparison import APPROVED_BUILDINGS
from tfm_lakehouse.gold import analytics, synthetic as gold
from tfm_lakehouse.ingestion import historical_snapshot as bronze
from tfm_lakehouse.ingestion.bronze import run_bronze
from tfm_lakehouse.spark import spark_session


@pytest.fixture
def offline_jars():
    value = os.environ.get('H092_OFFLINE_JARS')
    if not value:
        pytest.skip('Specify H092_OFFLINE_JARS for the supervised synthetic H09 profile')
    return Path(value)


def _campaign(offline_jars, *, invalid=False):
    campaign = workspace.reserve_campaign('h09-synthetic-' + uuid4().hex, 'h09-test')
    jars = campaign.root / 'ivy' / 'jars'
    jars.mkdir()
    for jar in workspace.CAMPAIGN_JARS:
        copyfile(offline_jars / jar, jars / jar)
    config = manifest.config_for(campaign.root)
    config.electricity.write_text(
        'timestamp,' + ','.join(APPROVED_BUILDINGS) + '\n'
        '2016-01-01 12:00:00,' + ','.join(['1'] * len(APPROVED_BUILDINGS)) + '\n')
    config.metadata.write_text('building_id,site_id,timezone\n' +
                               '\n'.join(f'{name},S,Invented/Label' for name in APPROVED_BUILDINGS) + '\n')
    config.weather.write_text('site_id,timestamp,airTemperature\n' +
                              ('' if invalid else 'S,2016-01-01 12:00:00,12\n'))
    return campaign, config


@pytest.mark.integration
def test_complete_supervised_delta_execution_and_explicit_historical_read(offline_jars, monkeypatch):
    campaign, config = _campaign(offline_jars)
    execution_id = campaign.campaign_id
    digest = execution.launch_execution(campaign)
    evidence = campaign.root / 'evidence' / 'h09-execution'
    accepted = evidence / manifest.ACCEPTED
    sealed = accepted.read_bytes()
    record, recorded_digest = manifest.read_record(accepted)
    assert recorded_digest == digest
    assert len(record['products']) == 10
    products = record['products']
    observations = products['weather_observations']['identity']
    coverage = products['weather_coverage']
    assert coverage['dependencies'] == {'weather_observations': bronze.identity_sha256(observations)}
    assert coverage['reconciliation']['inputs'] == manifest.parents(products, ('weather',))
    with pytest.raises(manifest.ExecutionError, match='SHA-256 differs'):
        execution._select(execution_id, campaign.owner_id, 'f' * 64)
    with pytest.raises(supervisor.SupervisorError, match='already used'):
        execution.launch_execution(campaign)
    with pytest.raises(manifest.ExecutionError, match='already accepted'):
        execution._publish(evidence, record)
    assert accepted.read_bytes() == sealed

    candidate, _ = manifest.read_record(evidence / manifest.VERIFIED)
    wrong = deepcopy(candidate)
    wrong['products']['weather_coverage']['identity']['delta_table_id'] = str(uuid4())
    manifest.validate(wrong, execution_id, accepted=False)
    with pytest.raises(manifest.ExecutionError, match='product identity differs'):
        manifest.verify_retained(campaign.root, execution_id, wrong)

    # A separate synthetic attempt fails in Bronze and leaves isolated evidence.
    later, _ = _campaign(offline_jars, invalid=True)
    with pytest.raises(supervisor.SupervisorError):
        execution.launch_execution(later)
    failed = later.root / 'evidence' / 'h09-execution'
    assert (failed / 'failure.json').is_file()
    assert not (failed / manifest.ACCEPTED).exists()
    assert not (failed / manifest.VERIFIED).exists()
    assert accepted.read_bytes() == sealed

    with spark_session('h09-execution-history', campaign=campaign) as spark:
        config.weather.write_text('site_id,timestamp,airTemperature\nS,2016-01-01 12:00:00,99\n')
        advance = run_bronze(spark, config)
        assert {item['delta_version'] for item in advance['tables']} == {1}
        with execution.open_execution(spark, execution_id, campaign.owner_id, digest) as (selected, frames):
            assert selected == record and frames.keys() == products.keys()
            assert frames['bronze_weather'].select('airTemperature').first().airTemperature == '12'
            rows = frames['weather_observations'].select('weather_airTemperature_paired').collect()
            assert len(rows) == 16 and {str(row[0]) for row in rows} == {'12.000000000000000000'}
            air = frames['weather_coverage'].where("variable = 'airTemperature'")
            assert {(row.valid_pairs, row.eligible_electrical, row.paired_coverage)
                    for row in air.collect()} == {(1, 1, 1.0)}

            partial, _ = _campaign(offline_jars)

            def no_coverage(_):
                raise RuntimeError('injected required coverage failure')

            with monkeypatch.context() as fault:
                fault.setattr(analytics, 'weather_coverage', no_coverage)
                with pytest.raises(RuntimeError, match='coverage failure'):
                    gold._publish_weather(spark, partial, frames['weather'], manifest.parents(products, ('weather',)))
            gold_root = partial.root / 'gold'
            exposed = gold_root / 'weather_observations' / 'table'
            assert spark.read.format('delta').option('versionAsOf', 0).load(str(exposed)).count() == 16
            assert not (gold_root / 'weather_observations' / 'completed.json').exists()
            assert not (gold_root / 'weather_coverage').exists()
            assert not (partial.root / 'evidence' / 'h09-execution' / manifest.ACCEPTED).exists()
    assert accepted.read_bytes() == sealed


def _manifest():
    digest = 'a' * 64
    history = {'identity_version': 1, 'kind': 'weather', 'publication_id': 'run',
               'bronze': {'publication_id': 'bronze-id'}, 'products': {}, 'timezone_evidence': []}
    products = {}
    for name in manifest.GRAPH:
        is_bronze = name.startswith('bronze_')
        storage = ('manifest_sha256', 'snapshot_sha256') if is_bronze else (
            'physical_tree_sha256', 'intent_sha256')
        publication_id = 'bronze-id' if is_bronze else 'run'
        if name in ('weather_observations', 'weather_coverage'):
            publication_id = f'run/{name}'
        pin = {'publication_id': publication_id, 'delta_table_id': str(uuid4()), 'delta_version': 0,
               'output_rows': 1, 'schema_sha256': digest, 'commit_sha256': digest,
               **dict.fromkeys(storage, digest)}
        products[name] = manifest._entry(products, name, pin, digest)
    return {
        'manifest_schema': 'tfm-execution-manifest', 'contract_version': 1, 'execution_id': 'run',
        'status': 'accepted', 'data_kind': 'synthetic', 'profile': manifest.PROFILE,
        'dataset': {'reference': manifest.DATASET, 'source_sha256': dict.fromkeys(manifest.SOURCES, digest)},
        'environment': {'spark_version': '3.5.7', 'spark_profile_sha256': digest, 'sql_timezone': 'UTC',
                        'timezone_resources_sha256': digest, 'reproducibility': 'sealed-read-only'},
        'products': products, 'history': {'identity': history, 'sha256': bronze.identity_sha256(history)},
        'supervision': {'verified_sha256': digest, 'completed_sha256': digest},
    }


@pytest.mark.unit
@pytest.mark.parametrize('defect, message', [
    ('omitted', 'Mandatory'), ('version', 'UUID, version'), ('uuid', 'UUID, version'),
    ('contract', 'Incompatible contract'), ('schema', 'Incompatible execution'),
    ('historical', 'Incompatible historical'),
    ('parent', 'Direct dependencies'), ('generation', 'mixed execution'),
    ('reconciliation', 'Reconciliation'), ('completion', 'Missing execution completion'),
])
def test_manifest_rejects_incomplete_or_incompatible_execution(defect, message):
    record = _manifest()
    manifest.validate(record, 'run', accepted=True)
    products = record['products']
    item = products['weather_coverage']
    if defect == 'omitted':
        products.pop('weather_observations')
    elif defect == 'version':
        item['identity']['delta_version'] = 1
    elif defect == 'uuid':
        item['identity']['delta_table_id'] = 'uuid'
    elif defect == 'contract':
        item['contracts'] = ['incompatible']
    elif defect == 'schema':
        record['contract_version'] = True
    elif defect == 'historical':
        record['history']['identity']['bronze'] = None
        record['history']['sha256'] = bronze.identity_sha256(record['history']['identity'])
    elif defect == 'parent':
        item['dependencies'] = manifest.parents(products, ('weather',))
    elif defect == 'generation':
        item['identity']['publication_id'] = 'other/weather_coverage'
    elif defect == 'reconciliation':
        item['reconciliation'] = {}
    elif defect == 'completion':
        record['supervision'].pop('completed_sha256')
    with pytest.raises(manifest.ExecutionError, match=message):
        manifest.validate(record, 'run', accepted=True)


@pytest.mark.unit
@pytest.mark.parametrize('raw', [b'{"execution_id":', b'{"a":1,"a":2}', b'[]', b'{"x":NaN}'])
def test_execution_rejects_truncated_or_malformed_json(tmp_path, raw):
    record = tmp_path / 'manifest.json'
    record.write_bytes(raw)
    with pytest.raises(manifest.ExecutionError, match='Invalid or unavailable'):
        manifest.read_record(record)


@pytest.mark.unit
def test_interrupted_promotion_never_exposes_partial_manifest(tmp_path, monkeypatch):
    record = _manifest()

    def interrupt(*args, **kwargs):
        raise OSError('injected before promotion')

    monkeypatch.setattr(execution.os, 'rename', interrupt)
    with pytest.raises(OSError, match='injected'):
        execution._publish(tmp_path, record)
    assert not (tmp_path / manifest.ACCEPTED).exists()
    assert (tmp_path / 'acceptance-staging' / 'manifest.json').is_file()
    with pytest.raises(manifest.ExecutionError, match='already reserved'):
        execution._publish(tmp_path, record)


@pytest.mark.unit
def test_failed_directory_sync_preserves_visible_manifest(tmp_path, monkeypatch):
    record = _manifest()
    sync = execution.os.fsync

    def fail_after_promotion(fd):
        if (tmp_path / manifest.ACCEPTED).exists():
            raise OSError('injected after promotion')
        sync(fd)

    monkeypatch.setattr(execution.os, 'fsync', fail_after_promotion)
    with pytest.raises(manifest.ExecutionError, match='visible but directory durability'):
        execution._publish(tmp_path, record)
    assert manifest.read_record(tmp_path / manifest.ACCEPTED)[0] == record
    with pytest.raises(manifest.ExecutionError, match='already accepted'):
        execution._publish(tmp_path, record)


@pytest.mark.unit
def test_missing_supervisor_completion_cannot_be_accepted(tmp_path):
    with pytest.raises(manifest.ExecutionError, match='supervised completion is unavailable'):
        execution._accepted_record(tmp_path, 'run')
