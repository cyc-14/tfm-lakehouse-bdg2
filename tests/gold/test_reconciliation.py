from datetime import date
from decimal import Decimal
from types import SimpleNamespace

from pyspark.sql import functions as F
import pytest

from tfm_lakehouse.gold import analytics as gold, boundary, reconciliation, workload
from tfm_lakehouse.resource_supervisor import SupervisorError


def test_gold_requires_explicit_parent_grant(monkeypatch):
    monkeypatch.setenv("TFM_REAL_CONFIG", "/example/gold-execution.json")
    with pytest.raises(SupervisorError, match="Explicit Gold activation"):
        boundary.configure(None, None, boundary.RUN, SimpleNamespace(approval_sha256="a" * 64), None)


def test_published_gold_reconciles_directly_with_silver(spark, tmp_path):
    slots = gold.calendar(spark)
    values = (F.when(F.col("nominal_date") == date(2016, 2, 29), F.lit(3))
              .when(F.col("nominal_second_of_day") == 0, F.lit(0)).otherwise(F.lit(1)))
    electrical = slots.select(
        F.lit("test-building").alias("building_id"), "*",
        values.cast(gold.ENERGY).alias("electricity_value_numeric"),
        F.lit("finite").alias("value_parse_status"), F.lit("valid_nominal").alias("timestamp_parse_status"),
        F.lit(False).alias("is_missing"),
    )
    limits = spark.createDataFrame(
        [("test-building", "0", "2", True)],
        "building_id string, lower_limit string, upper_limit string, iqr_accepted boolean",
    )
    buildings = spark.createDataFrame(
        [("test-building", "test-site", "present", True, Decimal("10"), "valid", "GMT", "valid")],
        "building_id string, site_id string, metadata_site_id_status string, metadata_available boolean, "
        "floor_area_m2 decimal(38,18), metadata_sqm_status string, metadata_timezone string, "
        "metadata_timezone_status string",
    )
    positions = gold.electrical_positions(electrical, limits, buildings, slots)
    profiles = gold.energy_profiles(positions)
    target = tmp_path / "periods" / "table"
    grant = {
        "runtime_sha256": "a" * 64, "spark_profile_sha256": "b" * 64, "study_period": [str(gold.START), str(gold.END)],
        "coverage_reference_percent": 95, "cohort": ["test-building"], "bronze_binding_sha256": "c" * 64,
        "inputs": {},
    }
    periods, identity = workload._publish(spark, target, gold.energy_periods(positions), grant, "d" * 64)
    assert identity["delta_version"] == 0 and identity["delta_table_id"]
    assert identity["schema"] == periods.schema.jsonValue()
    reference = reconciliation.electrical_reference(electrical, limits)
    reconciliation.verify_electrical(periods, profiles, reference, buildings)
    leap = periods.where("scope = 'building' AND granularity = 'day' AND period_start = DATE '2016-02-29'").first()
    assert leap.observed_kwh == Decimal(72) and leap.upper_outliers == 24 and leap.without_outliers_kwh is None
    with pytest.raises(FileExistsError):
        workload._publish(spark, target, gold.energy_periods(positions), grant, "e" * 64)
