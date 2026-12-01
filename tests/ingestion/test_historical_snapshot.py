"""Read exact, retained Bronze versions over real synthetic Delta commits."""

from collections import Counter
from contextlib import contextmanager
import hashlib
import json
from pathlib import Path

import pytest

from test_bronze import config  # noqa: F401
from tfm_lakehouse.ingestion import bronze
from tfm_lakehouse.ingestion.bronze import run_bronze
from tfm_lakehouse.ingestion.historical_snapshot import (
    capture_bronze_identity, open_historical_bronze,
)
from tfm_lakehouse.ingestion.snapshot import SnapshotError, read_bronze_snapshot

pytestmark = pytest.mark.integration


def _capture(spark, config, run):
    sha = hashlib.sha256(Path(run["report_path"]).read_bytes()).hexdigest()
    return capture_bronze_identity(spark, config, run["run_id"], sha)


@contextmanager
def _replace_bytes(path, value):
    original = path.read_bytes()
    path.write_bytes(value)
    try:
        yield
    finally:
        path.write_bytes(original)


def test_historical_bronze_reads_v1_after_v2(spark, config, monkeypatch):
    monkeypatch.setattr(bronze, "_write_partition_count", lambda info: min(info.rows, 2))
    run_bronze(spark, config)
    retained = run_bronze(spark, config)
    identity = _capture(spark, config, retained)
    source = config.electricity.read_text().rstrip("\n")
    config.electricity.write_text(f"{source}\n{source.splitlines()[-1]}\n")
    advanced = run_bronze(spark, config)
    assert read_bronze_snapshot(spark, config)[0]["run_id"] == advanced["run_id"]
    electrical = identity["tables"]["electricity"]
    assert electrical["delta_version"] == 1 and len(electrical["log_files"]) == 2
    assert len(electrical["data_files"]) == 2 and electrical["commit_sha256"] in electrical["log_files"].values()
    (Path(electrical["table_path"]) / "_delta_log/00000000000000000001.json").touch()
    reference = (spark.read.format("delta").option("versionAsOf", 1)
                 .load(str(config.table_path("electricity"))).collect())
    with open_historical_bronze(spark, config, identity) as frames:
        rows = frames["electricity"].collect()
        assert len(rows) == retained["tables"][0]["output_rows"]
        assert Counter(rows) == Counter(reference)
        assert len(frames["metadata"].collect()) == retained["tables"][1]["output_rows"]
    assert advanced["tables"][0]["delta_version"] == 2
    assert advanced["tables"][0]["output_rows"] == retained["tables"][0]["output_rows"] + 1


def test_rejects_manifest_missing_log_and_altered_data(spark, config):
    run = run_bronze(spark, config)
    expected = _capture(spark, config, run)
    report_path = Path(expected["manifest_path"])
    with _replace_bytes(report_path, report_path.read_bytes() + b"\n"):
        with pytest.raises(SnapshotError, match="manifest SHA"):
            with open_historical_bronze(spark, config, expected):
                pytest.fail("Changed manifest admitted")
    invalid = json.loads(report_path.read_bytes())
    invalid["run_id"] = "not-the-filename"
    raw = json.dumps(invalid).encode()
    with _replace_bytes(report_path, raw):
        with pytest.raises(SnapshotError, match="manifest identity"):
            capture_bronze_identity(spark, config, run["run_id"], hashlib.sha256(raw).hexdigest())
    table = expected["tables"]["electricity"]
    folder = Path(table["table_path"])
    log = folder / next(iter(table["log_files"]))
    data = folder / next(iter(table["data_files"]))
    for dependency in (log, data):
        held = dependency.with_name("held-" + dependency.name)
        dependency.rename(held)
        try:
            with pytest.raises(SnapshotError, match="unavailable"):
                with open_historical_bronze(spark, config, expected):
                    pytest.fail("Missing dependency admitted")
        finally:
            held.rename(dependency)
    with _replace_bytes(log, log.read_bytes().rstrip(b"\n") + b" \n"):
        with pytest.raises(SnapshotError, match="fingerprint"):
            with open_historical_bronze(spark, config, expected):
                pytest.fail("Altered required log admitted")
    with _replace_bytes(data, data.read_bytes() + b"changed"):
        with pytest.raises(SnapshotError, match="fingerprint"):
            with open_historical_bronze(spark, config, expected):
                pytest.fail("Altered data admitted")
    # Materialize before the post-read check. Mutation during the caller's block is visible.
    original = data.read_bytes()
    try:
        with pytest.raises(SnapshotError, match="fingerprint"):
            with open_historical_bronze(spark, config, expected) as frames:
                assert frames["electricity"].collect()
                data.write_bytes(original + b"changed during read")
    finally:
        data.write_bytes(original)


def test_rejects_recreated_delta_table_with_same_h02_metadata(spark, config):
    run = run_bronze(spark, config)
    expected = _capture(spark, config, run)
    part = expected["tables"]["electricity"]
    table = Path(part["table_path"])
    held = table.with_name("held-electricity")
    table.rename(held)
    frame = spark.read.parquet(*[str(held / name) for name in part["data_files"]])
    (frame.write.format("delta").mode("errorifexists")
     .option("userMetadata", json.dumps(part["commit_metadata"], sort_keys=True)).save(str(table)))
    try:
        with pytest.raises(SnapshotError, match="UUID"):
            with open_historical_bronze(spark, config, expected):
                pytest.fail("Different UUID admitted")
    finally:
        table.rename(table.with_name("substitute"))
        held.rename(table)
