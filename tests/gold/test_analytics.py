from datetime import date
from decimal import Decimal

from pyspark.sql import functions as F
import pytest

from tfm_lakehouse.gold import analytics as gold, reconciliation


def test_iqr_exact_thresholds_and_coverage_boundary(spark):
    assert gold.iqr_side(Decimal("1.000000000000000001"), "-2", "1.0000000000000000009") == "upper"
    frame = spark.createDataFrame([(19, 20), (1899, 2000), (0, 24), (24, 24)],
                                  "eligible_positions long, expected_positions long")
    rows = {r.eligible_positions: r for r in gold.coverage_metrics(frame).collect()}
    assert rows[19].coverage_status == "incomplete_at_reference" and rows[19].reference_eligible
    assert rows[1899].coverage_status == "incomplete_below_reference" and not rows[1899].reference_eligible
    assert rows[0].coverage_status == "no_eligible"
    assert rows[24].coverage_status == "complete"


def test_periods_and_profiles_with_nominal_slots(spark):
    before, leap, after = date(2016, 2, 28), date(2016, 2, 29), date(2016, 3, 1)
    readings = [
        ("A", before, 0, "finite", False, Decimal("0"), "valid_nominal"),
        ("A", before, 3600, "finite", False, Decimal("-2.000000000000000001"), "valid_nominal"),
        ("A", leap, 0, "finite", False, Decimal("7.000000000000000002"), "valid_nominal"),
        ("A", leap, 3600, "missing_null", True, None, "valid_nominal"),
        ("A", after, 0, "invalid_syntax", False, None, "valid_nominal"),
        ("B", before, 0, "finite", False, Decimal("2"), "valid_nominal"),
    ]
    electrical = spark.createDataFrame(
        readings, "building_id string, nominal_date date, nominal_second_of_day int, value_parse_status string, "
        "is_missing boolean, electricity_value_numeric decimal(38,18), timestamp_parse_status string",
    )
    context = spark.createDataFrame(
        [("A", "S", "present", True, Decimal("10"), "valid", "GMT", "valid"),
         ("B", "S", "present", True, Decimal("0"), "zero", "GMT", "valid")],
        "building_id string, metadata_site_id string, metadata_site_id_status string, metadata_available boolean, "
        "metadata_sqm_numeric decimal(38,18), metadata_sqm_status string, "
        "metadata_timezone string, metadata_timezone_status string",
    )
    limits = spark.createDataFrame([("A", "-2", "6", True), ("B", "0", "6", True)],
                                   "building_id string, lower_limit string, upper_limit string, iqr_accepted boolean")
    positions = gold.electrical_positions(electrical, limits, gold.building_context(context),
                                          gold.calendar(spark, before, after))
    periods = gold.energy_periods(positions, before, after)
    rows = {(r.scope, r.building_id, r.granularity, r.period_start): r for r in periods.collect()}
    study = rows["building", "A", "study", before]
    assert (study.eligible_positions, study.expected_positions, study.missing_positions, study.absent_positions,
            study.invalid_positions) == (3, 72, 68, 67, 1)
    assert (study.zero_positions, study.negative_positions, study.lower_outliers, study.upper_outliers) == (1, 1, 1, 1)
    assert study.observed_kwh == study.excluded_kwh == study.absolute_difference_kwh == Decimal("5.000000000000000001")
    assert study.without_outliers_kwh == Decimal("0") and study.eligible_without_outliers == 1
    assert study.intensity_kwh_m2 == pytest.approx(0.5, rel=1e-12)
    assert rows["building", "B", "study", before].intensity_kwh_m2 is None
    empty = rows["building", "A", "day", after]
    assert empty.observed_kwh is None and empty.reference_eligible is False
    assert rows["site", None, "study", before].observed_kwh == Decimal("7.000000000000000001")
    feb = rows["building", "A", "month", date(2016, 2, 1)]
    assert feb.expected_positions == 48 and feb.period_end == leap and feb.observed_kwh == study.observed_kwh
    assert rows["building", "A", "year", date(2016, 1, 1)].observed_kwh == feb.observed_kwh
    # Unequal hour populations mean this is not the arithmetic mean of daily means.
    profile = gold.energy_profiles(positions).where("building_id = 'A' and profile = 'hour' and hour = 0").first()
    assert profile.expected_positions == 3 and profile.eligible_positions == 2
    assert profile.mean_hourly_kwh == pytest.approx(3.5, rel=1e-12)
    annual = gold.calendar(spark).groupBy(F.year("nominal_date").alias("year")).count()
    assert {row.year: row["count"] for row in annual.collect()} == {2016: 8784, 2017: 8760}


def test_weather_pairs_keep_repeated_keys_and_quality(spark):
    base = spark.createDataFrame([
        ("A", "associated_unique", "finite", Decimal("3"), "finite", False),
        ("B", "associated_unique", "finite", Decimal("4"), "finite", False),
        ("A", "duplicate_conflicting", "finite", Decimal("5"), "not_associated", False),
        ("A", "missing_observation", "finite", Decimal("2"), "not_associated", False),
        ("A", "associated_unique", "missing_null", None, "finite", False),
        ("A", "associated_unique", "finite", Decimal("2"), "finite", True),
    ], "building_id string, weather_association_status string, value_parse_status string, "
       "electricity_value_numeric decimal(38,18), weather_status string, special boolean")
    common = [
        F.lit(date(2016, 1, 1)).alias("nominal_date"), F.lit(0).alias("nominal_second_of_day"),
        F.lit("2016-01-01 00:00:00").alias("timestamp_original"),
        F.lit("2016-01-01 00:00:00").alias("weather_timestamp_original"), F.lit("S").alias("metadata_site_id"),
        F.lit("valid_nominal").alias("timestamp_parse_status"),
        F.lit("exact").alias("weather_match_type"), F.lit(0).alias("weather_offset_seconds"),
        F.lit(0).alias("weather_distance_seconds"), F.lit(1).alias("weather_key_row_count"),
        F.lit(None).cast("string").alias("weather_duplicate_kind"),
    ]
    fields = []
    for name in gold.WEATHER_UNITS:
        prefix = f"weather_{name}"
        fields.extend((F.col("weather_status").alias(prefix + "_status"),
                       F.col("special").alias(prefix + "_potential_special_code"),
                       F.lit(1).cast(gold.ENERGY).alias(prefix + "_numeric")))
    source = base.select("*", *common, *fields)
    rows = gold.weather_observations(source)
    pairs = rows.where("weather_airTemperature_paired IS NOT NULL")
    assert pairs.count() == 2
    assert pairs.select("site_id", "weather_timestamp_original").distinct().count() == 1
    coverage = gold.weather_coverage(rows)
    reconciliation.verify_weather(rows, coverage, source)
    diagnostic = coverage.where("month_start IS NULL AND building_id = 'A'")
    reduced = {row.variable: row for row in diagnostic.collect()}
    air = reduced["airTemperature"]
    assert (air.eligible_electrical, air.valid_pairs, air.unpaired_electrical,
            air.missing_association, air.rejected_association, air.potential_special_codes) == (4, 1, 3, 1, 1, 1)
    assert reduced["windDirection"].mean_paired_value is None
