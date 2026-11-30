"""Distributed reconciliation of the published Gold grains against Silver."""

from fractions import Fraction

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import IntegerType

from tfm_lakehouse.gold import analytics as gold


def same_rows(actual: DataFrame, expected: DataFrame, message: str) -> None:
    result = actual.exceptAll(expected).unionByName(expected.exceptAll(actual))
    gold.fail_if(result, F.lit(True), message)


def _side(value, lower, upper):
    if value is None:
        return None
    reading = Fraction(value)
    return int(reading > Fraction(upper)) - int(reading < Fraction(lower))


_reference_side = F.udf(_side, IntegerType())


def electrical_reference(electrical: DataFrame, limits: DataFrame) -> DataFrame:
    """Use rational comparisons independently of the Gold Decimal classifier."""
    source = electrical.select(
        *gold.KEY, "is_missing", "value_parse_status",
        F.when(F.col("value_parse_status") == "finite", F.col("electricity_value_numeric")).alias("value"),
    )
    return source.join(F.broadcast(limits.select("building_id", "lower_limit", "upper_limit")), "building_id").select(
        *source.columns, _reference_side("value", "lower_limit", "upper_limit").alias("side"),
    )


def _expected_columns():
    return """
        COUNT(*) AS expected_positions,
        COUNT(value) AS eligible_positions,
        COUNT_IF(is_missing) AS missing_positions,
        CAST(0 AS BIGINT) AS absent_positions,
        COUNT_IF(NOT is_missing AND value_parse_status <> 'finite') AS invalid_positions,
        COUNT_IF(value = 0) AS zero_positions,
        COUNT_IF(value < 0) AS negative_positions,
        COUNT(side) AS iqr_evaluable_positions,
        COUNT_IF(side = -1) AS lower_outliers,
        COUNT_IF(side = 1) AS upper_outliers,
        COUNT_IF(side = 0) AS eligible_without_outliers,
        SUM(value) AS observed_kwh,
        SUM(value) FILTER (WHERE side = 0) AS without_outliers_kwh,
        CASE WHEN COUNT(value) > 0 THEN COALESCE(SUM(value) FILTER (WHERE side <> 0), 0) END AS excluded_kwh,
        CASE WHEN COUNT(value) > 0 THEN COALESCE(SUM(value) FILTER (WHERE value < 0), 0) END AS negative_kwh,
        MIN(value) AS min_hourly_kwh,
        MAX(value) AS max_hourly_kwh
    """


_METRICS = (*gold.COUNTS, *gold.SUMS, "min_hourly_kwh", "max_hourly_kwh")


def verify_electrical(periods: DataFrame, profiles: DataFrame, reference: DataFrame, buildings: DataFrame) -> None:
    sp = periods.sparkSession
    timed = reference.join(buildings.select("building_id", "site_id"), "building_id").selectExpr(
        "*", "TRUNC(nominal_date, 'month') AS month_start", "TRUNC(nominal_date, 'year') AS year_start",
        "CAST(nominal_second_of_day DIV 3600 AS INT) AS hour",
        "PMOD(DAYOFWEEK(nominal_date) + 5, 7) + 1 AS iso_weekday",
        "MONTH(nominal_date) AS month_of_year",
    )
    timed.createOrReplaceTempView("gold_source_reference")
    # Grouping sets reduce Silver directly at each reference grain and distinguish
    # a real building's site dimension from totals obtained by omitting it.
    time_keys = ("nominal_date", "month_start", "year_start")
    member_keys = (("building_id", "site_id"), ("site_id",), ())
    groups = ", ".join(
        "(" + ", ".join((*members, *time)) + ")"
        for members in member_keys for time in (*((key,) for key in time_keys), ())
    )
    expected_periods = sp.sql(f"""
        SELECT CASE WHEN GROUPING(building_id) = 0 THEN 'building'
                    WHEN GROUPING(site_id) = 0 THEN 'site' ELSE 'cohort' END AS scope,
               building_id, site_id,
               CASE WHEN GROUPING(nominal_date) = 0 THEN 'day' WHEN GROUPING(month_start) = 0 THEN 'month'
                    WHEN GROUPING(year_start) = 0 THEN 'year' ELSE 'study' END AS granularity,
               COALESCE(nominal_date, month_start, year_start, DATE '2016-01-01') AS period_start,
               COUNT(DISTINCT building_id) AS selected_buildings,
               COUNT(DISTINCT CASE WHEN value IS NOT NULL THEN building_id END) AS contributing_buildings,
               {_expected_columns()}
        FROM gold_source_reference GROUP BY GROUPING SETS ({groups})
    """)
    same_rows(periods.select(*expected_periods.columns), expected_periods,
              "Gold period key, electrical count or exact energy differs from Silver")

    expected_profiles = sp.sql(f"""
        SELECT building_id, site_id,
               CASE WHEN GROUPING(hour) = 0 AND GROUPING(iso_weekday) = 0 THEN 'hour_weekday'
                    WHEN GROUPING(hour) = 0 THEN 'hour' WHEN GROUPING(iso_weekday) = 0 THEN 'weekday'
                    ELSE 'month_of_year' END AS profile,
               hour, iso_weekday, month_of_year, {_expected_columns()}
        FROM gold_source_reference
        GROUP BY building_id, site_id, GROUPING SETS ((hour), (iso_weekday), (month_of_year), (hour, iso_weekday))
    """)
    same_rows(profiles.select(*expected_profiles.columns), expected_profiles,
              "Gold profile key, electrical count or exact energy differs from Silver")

    # Independent calendar formula and explicit coverage/intensity checks.
    expected_hours = (F.datediff("period_end", "period_start") + 1) * 24 * F.col("selected_buildings")
    bad_period = F.col("expected_positions") != expected_hours
    bad_period |= ~F.col("period_end").eqNullSafe(
        F.when(F.col("granularity") == "day", F.col("period_start"))
        .when(F.col("granularity") == "month", F.last_day("period_start"))
        .when(F.col("granularity") == "year", F.add_months("period_start", 12) - F.expr("INTERVAL 1 DAY"))
        .otherwise(F.lit(gold.END))
    )
    gold.fail_if(periods, bad_period, "Gold period does not match nominal calendar")
    metadata = buildings.select("building_id", *gold.DIMENSIONS)
    for frame in (periods.where("scope = 'building'"), profiles):
        actual = frame.select("building_id", *gold.DIMENSIONS).distinct()
        same_rows(actual, metadata, "Gold building context differs from verified dimensions")
    for frame in (periods, profiles):
        n = F.col("eligible_positions")
        expected = F.col("expected_positions")
        kwh = F.col("observed_kwh")
        status = (F.when(n == expected, "complete").when(n == 0, "no_eligible")
                  .when(n >= F.ceil(expected.cast("decimal(14,0)") * F.lit("0.95").cast("decimal(2,2)")),
                        "incomplete_at_reference").otherwise("incomplete_below_reference"))
        expected_difference = F.when(F.col("without_outliers_kwh").isNotNull(), F.abs("excluded_kwh"))
        bad = (~F.col("coverage_status").eqNullSafe(status)
               | ~F.col("reference_eligible").eqNullSafe(status.isin("complete", "incomplete_at_reference"))
               | ~F.col("coverage").eqNullSafe(n / expected)
               | ~F.col("mean_hourly_kwh").eqNullSafe(F.try_divide(kwh.cast("double"), n))
               | ~F.col("absolute_difference_kwh").eqNullSafe(expected_difference)
               | ~F.col("relative_difference").eqNullSafe(
                   F.try_divide(expected_difference.cast("double"), F.abs(kwh).cast("double")))
               | (F.col("outlier_positions") != F.col("lower_outliers") + F.col("upper_outliers")))
        gold.fail_if(frame, bad, "Gold derived electrical metrics differ")
    intensity = F.try_divide(F.col("observed_kwh").cast("double"), F.col("floor_area_m2").cast("double"))
    gold.fail_if(periods, ~F.col("intensity_kwh_m2").eqNullSafe(intensity),
                 "Gold observed intensity differs")

    # Reconcile the additive components across daily, monthly, annual and
    # study grains without adding across scopes or overlapping periods.
    members = ("scope", "building_id", "site_id")
    for child, parent in (("day", "month"), ("month", "year"), ("year", "study")):
        bucket = (F.lit(gold.START) if parent == "study" else F.trunc("period_start", parent))
        lower = periods.where(F.col("granularity") == child).withColumn("period_start", bucket)
        upper = periods.where(F.col("granularity") == parent)
        rolled = gold.rollup(lower, (*members, "period_start"))
        cols = (*members, "period_start", *_METRICS)
        same_rows(upper.select(*cols), rolled.select(*cols), f"Gold {child} to {parent} totals differ")
    sp.catalog.dropTempView("gold_source_reference")


def verify_weather(observations: DataFrame, diagnostics: DataFrame, weather: DataFrame) -> None:
    """Check paired values and classification by explicit Silver formulas."""
    valid_electrical = F.when(F.col("value_parse_status") == "finite", F.col("electricity_value_numeric"))
    columns = [
        *gold.KEY, "timestamp_original", F.col("metadata_site_id").alias("site_id"),
        valid_electrical.alias("eligible_kwh"), "value_parse_status", *gold.ASSOCIATION,
    ]
    for name in gold.WEATHER_UNITS:
        prefix = "weather_" + name
        columns.extend((
            prefix + "_status", prefix + "_potential_special_code", prefix + "_numeric",
            F.expr(f"""CASE WHEN value_parse_status = 'finite'
                        AND weather_association_status = 'associated_unique'
                        AND {prefix}_status = 'finite' AND {prefix}_potential_special_code = false
                        THEN {prefix}_numeric END""").alias(prefix + "_paired"),
        ))
    expected = weather.select(*columns)
    same_rows(observations, expected, "Gold weather observations differ from exact Silver pairing")

    expected.createOrReplaceTempView("gold_weather_reference")
    # STACK provides a distinct verification path for the per-variable reduction.
    expressions = ", ".join(
        f"'{name}', '{unit}', weather_{name}_paired, weather_{name}_potential_special_code"
        for name, unit in gold.WEATHER_UNITS.items()
    )
    reference = weather.sparkSession.sql(f"""
        WITH pairs AS (
            SELECT building_id, site_id, TRUNC(nominal_date, 'month') AS month_start,
                   eligible_kwh, weather_association_status AS association, weather_timestamp_original,
                   STACK(8, {expressions}) AS (variable, unit, value, special)
            FROM gold_weather_reference
        )
        SELECT building_id, site_id, month_start, variable, unit,
               COUNT(*) AS nominal_positions,
               COUNT_IF(association = 'associated_unique') AS associated_positions,
               COUNT(eligible_kwh) AS eligible_electrical, COUNT(value) AS valid_pairs,
               COUNT_IF(eligible_kwh IS NOT NULL AND value IS NULL) AS unpaired_electrical,
               COUNT_IF(eligible_kwh IS NOT NULL AND association = 'associated_unique' AND value IS NULL)
                   AS associated_variable_unavailable,
               COUNT_IF(eligible_kwh IS NOT NULL AND association = 'associated_unique' AND special)
                   AS potential_special_codes,
               COUNT_IF(eligible_kwh IS NOT NULL AND association = 'missing_observation') AS missing_association,
               COUNT_IF(eligible_kwh IS NOT NULL AND association NOT IN ('associated_unique', 'missing_observation'))
                   AS rejected_association,
               COUNT(DISTINCT CASE WHEN value IS NOT NULL THEN weather_timestamp_original END) AS distinct_weather_keys,
               MIN(value) AS min_paired_value, MAX(value) AS max_paired_value,
               AVG(CASE WHEN variable <> 'windDirection' THEN CAST(value AS DOUBLE) END) AS mean_paired_value,
               AVG(CASE WHEN value IS NOT NULL THEN CAST(eligible_kwh AS DOUBLE) END) AS paired_mean_hourly_kwh
        FROM pairs GROUP BY building_id, site_id, variable, unit, GROUPING SETS ((month_start), ())
    """)
    # Reduction order can differ for double-only descriptive ratios/means.
    metrics = ["mean_paired_value", "paired_mean_hourly_kwh"]
    exact = [name for name in reference.columns if name not in metrics]
    same_rows(diagnostics.select(*exact), reference.select(*exact),
              "Gold weather denominator, pairing diagnostics or extrema differ")
    keys = ("month_start", "building_id", "site_id", "variable")
    left, right = diagnostics.alias("a"), reference.alias("b")
    condition = F.lit(True)
    for key in keys:
        condition &= F.col(f"a.{key}").eqNullSafe(F.col(f"b.{key}"))
    bad = ~F.col("a.paired_coverage").eqNullSafe(F.try_divide("b.valid_pairs", "b.eligible_electrical"))
    for name in metrics:
        a, b = F.col(f"a.{name}"), F.col(f"b.{name}")
        bad |= (a.isNull() != b.isNull()) | (F.abs(a - b) > F.greatest(F.abs(b), F.lit(1.0)) * 1e-12)
    gold.fail_if(left.join(right, condition), bad, "Gold weather mean or coverage differs")
    weather.sparkSession.catalog.dropTempView("gold_weather_reference")
