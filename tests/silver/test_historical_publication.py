"""Keep reconciled synthetic context and weather readable after Bronze advances."""

from copy import deepcopy
import hashlib
from pathlib import Path

import pytest

from tfm_lakehouse.comparison.bdg2_comparison import APPROVED_BUILDINGS
from tfm_lakehouse.config import BronzeConfig
from tfm_lakehouse.ingestion.bronze import run_bronze
from tfm_lakehouse.ingestion.historical_snapshot import capture_bronze_identity, identity_sha256
from tfm_lakehouse.silver import contextual_identity, contextual_publication, contextual_reader
from tfm_lakehouse.silver import historical_publication as historical
from tfm_lakehouse.silver import silver_iqr_publication as iqr
from tfm_lakehouse.silver import silver_synthetic_publication as silver
from tfm_lakehouse.silver import weather_capture, weather_publication, weather_reader
from tfm_lakehouse.silver.weather_integrity import weather_tree_fingerprint


@pytest.mark.unit
def test_classifies_effective_timezone_resource_drift(monkeypatch):
    record = [{"timezone": "Invented/Label", "status": "unknown", "resource": None, "sha256": None}]
    assert historical.compare_timezone_resources(None)["status"] == "historical_environment_unavailable"
    assert historical.compare_timezone_resources(record)["status"] == "matched_recorded_resources"
    monkeypatch.setattr(contextual_identity, "_controlled_zone", lambda name: ("valid", "tzdata:" + name, "a" * 64))
    result = historical.compare_timezone_resources(record)
    assert result["status"] == "drift"
    assert result["differences"][0]["current"]["sha256"] == "a" * 64
    assert record[0]["status"] == "unknown"


@pytest.mark.integration
def test_context_and_weather_recover_exact_snapshots_after_bronze_advances(spark, tmp_path, monkeypatch):
    raw = tmp_path / "raw"
    raw.mkdir()
    electricity, metadata, weather = (raw / name for name in ("electricity.csv", "metadata.csv", "weather.csv"))
    electricity.write_text("timestamp," + ",".join(APPROVED_BUILDINGS) + "\n" +
                           ("2016-01-01 12:30:00," + ",".join(["1"] * 16) + "\n") * 2)
    metadata.write_text("building_id,site_id,timezone\n" +
                        "\n".join(f"{name},S,Invented/Label" for name in APPROVED_BUILDINGS) + "\n")
    weather.write_text("site_id,timestamp,airTemperature\nS,2016-01-01 12:00:00,12\n")
    config = BronzeConfig(raw, tmp_path / "bronze", electricity, metadata, "synthetic", "invented", weather=weather)
    run = run_bronze(spark, config)
    digest = hashlib.sha256(Path(run["report_path"]).read_bytes()).hexdigest()
    bronze = capture_bronze_identity(spark, config, run["run_id"], digest)
    silver.publish_synthetic_silver(spark, config, run["run_id"], "silver", tmp_path)
    context_marker = contextual_publication.publish_synthetic_contextual(
        spark, config, "silver", "context", tmp_path,
    )
    weather_capture.create_synthetic_weather_capture(spark, config, "silver", "context", "weather",
                                                    "capture", "owner", tmp_path)
    weather_marker = weather_publication.publish_synthetic_weather(
        spark, config, "capture", "owner", "weather", tmp_path,
    )
    before = weather_tree_fingerprint(tmp_path)
    context = historical.capture_synthetic_publication_identity(spark, config, "contextual", "context", tmp_path, bronze)
    meteo = historical.capture_synthetic_publication_identity(spark, config, "weather", "weather", tmp_path, bronze)
    assert weather_tree_fingerprint(tmp_path) == before

    metadata.write_text(metadata.read_text().replace(",S,", ",NEW,"))
    weather.write_text("site_id,timestamp,airTemperature\nS,2016-01-01 12:00:00,21\n")
    advanced = run_bronze(spark, config)
    assert {item["delta_version"] for item in advanced["tables"]} == {1}
    with pytest.raises(iqr.IQRPublicationError, match="differs"):
        contextual_reader.read_synthetic_contextual(spark, config, "context", tmp_path)
    with pytest.raises(iqr.IQRPublicationError, match="Weather source changed"):
        weather_reader.read_synthetic_weather(spark, config, "weather", tmp_path)

    newer = capture_bronze_identity(spark, config, advanced["run_id"],
                                   hashlib.sha256(Path(advanced["report_path"]).read_bytes()).hexdigest())
    wrong = deepcopy(context)
    wrong["bronze"] = newer
    with pytest.raises(iqr.IQRPublicationError, match="parent differs"):
        with historical.open_historical_synthetic_publication(spark, config, tmp_path, wrong, identity_sha256(wrong)):
            pytest.fail("Unrelated Bronze parent admitted")

    # The current driver resolves the label differently. Sealed data must not
    # depend on either the legacy enrichment or the current resolver.
    monkeypatch.setattr(contextual_identity, "_controlled_zone", lambda name: ("valid", "tzdata:" + name, "a" * 64))
    assert historical.compare_timezone_resources(context["timezone_evidence"])["status"] == "drift"

    def forbidden(*args, **kwargs):
        pytest.fail("Historical read rebuilt an enrichment")

    monkeypatch.setattr(contextual_reader, "read_synthetic_contextual", forbidden)
    monkeypatch.setattr(weather_reader, "read_synthetic_weather", forbidden)
    frozen = weather_tree_fingerprint(tmp_path)
    with historical.open_historical_synthetic_publication(spark, config, tmp_path, context, identity_sha256(context)) as (
        evidence, frame,
    ):
        rows = frame.select("metadata_site_id", "metadata_timezone_status").collect()
        assert evidence == context_marker and len(rows) == 32
        assert {(r.metadata_site_id, r.metadata_timezone_status) for r in rows} == {("S", "unknown")}
    with historical.open_historical_synthetic_publication(spark, config, tmp_path, meteo, identity_sha256(meteo)) as (
        evidence, frame,
    ):
        rows = frame.select("weather_airTemperature_numeric", "metadata_site_id").collect()
        assert evidence == weather_marker and len(rows) == 32
        assert {(str(r.weather_airTemperature_numeric), r.metadata_site_id) for r in rows} == {
            ("12.000000000000000000", "S"),
        }
    assert weather_tree_fingerprint(tmp_path) == frozen

    with pytest.raises(iqr.IQRPublicationError, match="SHA-256"):
        with historical.open_historical_synthetic_publication(spark, config, tmp_path, meteo, "0" * 64):
            pytest.fail("Untrusted publication seal admitted")
    folder = tmp_path / "weather-captures" / "capture"
    held = tmp_path / "held-capture"
    folder.rename(held)
    try:
        with pytest.raises(iqr.IQRPublicationError, match="unavailable"):
            with historical.open_historical_synthetic_publication(spark, config, tmp_path, meteo,
                                                                  identity_sha256(meteo)):
                pytest.fail("Missing weather capture admitted")
    finally:
        held.rename(folder)
