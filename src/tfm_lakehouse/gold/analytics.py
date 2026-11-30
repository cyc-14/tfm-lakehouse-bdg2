"""Gold v1 over the nominal 2016–2017 calendar and accepted Silver values."""

from datetime import date
from decimal import Decimal

from pyspark.sql import Column, DataFrame, SparkSession, functions as F
from pyspark.sql.types import StringType

METHODOLOGY = "bdg2-observed-energy-v1"
START = date(2016, 1, 1)
END = date(2017, 12, 31)
HOURS = 17544
KEY = ("building_id", "nominal_date", "nominal_second_of_day")
CONTEXT = (
    "metadata_site_id", "metadata_site_id_status", "metadata_available",
    "metadata_sqm_numeric", "metadata_sqm_status", "metadata_timezone",
    "metadata_timezone_status",
)
DIMENSIONS = (
    "site_id", "metadata_site_id_status", "metadata_available", "floor_area_m2",
    "metadata_sqm_status", "metadata_timezone", "metadata_timezone_status",
)
PERIOD = ("granularity", "period_start", "period_end")
PROFILE = ("profile", "hour", "iso_weekday", "month_of_year")
ASSOCIATION = (
    "weather_association_status", "weather_timestamp_original", "weather_key_row_count",
    "weather_duplicate_kind", "weather_match_type", "weather_offset_seconds",
    "weather_distance_seconds",
)
WEATHER_UNITS = {
    "airTemperature": "°C", "dewTemperature": "°C", "cloudCoverage": "okta",
    "precipDepth1HR": "mm (1 h)", "precipDepth6HR": "mm (6 h)",
    "seaLvlPressure": "hPa", "windDirection": "° true north", "windSpeed": "m/s",
}
COUNTS = (
    "expected_positions", "eligible_positions", "missing_positions", "absent_positions",
    "invalid_positions", "zero_positions", "negative_positions", "iqr_evaluable_positions",
    "lower_outliers", "upper_outliers", "eligible_without_outliers",
)
SUMS = ("observed_kwh", "without_outliers_kwh", "excluded_kwh", "negative_kwh")
ENERGY = "decimal(38,18)"
# At most 280,704 terms per aggregate. Six spare integer digits guarantee
# exact scale-18 sums, including all partial sums and signed cancellation.
SUM_INPUT = "decimal(32,18)"


def count_if(condition: Column) -> Column:
    return F.count(F.when(condition, 1))


def fail_if(frame: DataFrame, condition: Column, message: str) -> None:
    if frame.where(condition).limit(1).count():
        raise ValueError(message)


def calendar(spark: SparkSession, start: date = START, end: date = END) -> DataFrame:
    """Generate the expected slots independently of source availability."""
    return spark.range(((end - start).days + 1) * 24).select(
        F.date_add(F.lit(start), F.expr("CAST(id DIV 24 AS INT)")).alias("nominal_date"),
        ((F.col("id") % 24) * 3600).cast("int").alias("nominal_second_of_day"),
    )


def iqr_side(value: Decimal | None, lower: str, upper: str) -> str | None:
    if value is None:
        return None
    if value < Decimal(lower):
        return "lower"
    if value > Decimal(upper):
        return "upper"
    return "inlier"


_iqr_side = F.udf(iqr_side, StringType())


def building_context(context: DataFrame) -> DataFrame:
    return context.select(
        "building_id", F.col("metadata_site_id").alias("site_id"),
        "metadata_site_id_status", "metadata_available",
        F.when((F.col("metadata_sqm_status") == "valid") & (F.col("metadata_sqm_numeric") > 0),
               F.col("metadata_sqm_numeric")).alias("floor_area_m2"),
        "metadata_sqm_status", "metadata_timezone", "metadata_timezone_status",
    ).distinct()


def electrical_positions(electrical: DataFrame, limits: DataFrame, buildings: DataFrame,
                         slots: DataFrame) -> DataFrame:
    """Classify exact values and represent even nominal positions absent from Silver."""
    readings = electrical.select(
        *KEY, "value_parse_status", "is_missing",
        F.when((F.col("value_parse_status") == "finite") &
               (F.col("timestamp_parse_status") == "valid_nominal"),
               F.col("electricity_value_numeric")).alias("kwh"),
        F.lit(True).alias("source_present"),
    )
    grid = buildings.crossJoin(slots)
    joined = grid.join(readings, list(KEY), "left").join(
        F.broadcast(limits.select("building_id", "lower_limit", "upper_limit", "iqr_accepted")),
        "building_id", "left",
    )
    return joined.withColumn(
        "iqr_side", _iqr_side(
            F.when(F.col("iqr_accepted"), F.col("kwh")), "lower_limit", "upper_limit",
        ),
    ).drop("lower_limit", "upper_limit", "iqr_accepted")


def _energy_metrics(frame: DataFrame, *groups: str) -> DataFrame:
    value = F.col("kwh")
    outlier = F.col("iqr_side").isin("lower", "upper")
    kept = F.col("iqr_side") == "inlier"
    exact = value.cast(SUM_INPUT)
    eligible = F.col("value_parse_status") == "finite"
    present = F.coalesce(F.col("source_present"), F.lit(False))
    missing = F.coalesce(F.col("is_missing"), F.lit(False))
    return frame.groupBy(*groups).agg(
        F.count("*").alias("expected_positions"), F.count(value).alias("eligible_positions"),
        count_if(missing | ~present).alias("missing_positions"),
        count_if(~present).alias("absent_positions"),
        count_if(present & ~missing & ~eligible).alias("invalid_positions"),
        count_if(value == 0).alias("zero_positions"),
        count_if(value < 0).alias("negative_positions"),
        F.count("iqr_side").alias("iqr_evaluable_positions"),
        count_if(F.col("iqr_side") == "lower").alias("lower_outliers"),
        count_if(F.col("iqr_side") == "upper").alias("upper_outliers"),
        count_if(kept).alias("eligible_without_outliers"),
        F.sum(exact).alias("observed_kwh"), F.sum(F.when(kept, exact)).alias("without_outliers_kwh"),
        F.sum(F.when(outlier, exact)).alias("excluded_kwh"),
        F.sum(F.when(value < 0, exact)).alias("negative_kwh"),
        F.min(value).alias("min_hourly_kwh"), F.max(value).alias("max_hourly_kwh"),
    )


def coverage_metrics(frame: DataFrame) -> DataFrame:
    count, expected = F.col("eligible_positions"), F.col("expected_positions")
    eligible = count * 100 >= expected * 95
    return (frame.withColumn("coverage", count / expected)
            .withColumn("reference_eligible", eligible)
            .withColumn("coverage_status", F.when(count == 0, "no_eligible")
                        .when(count == expected, "complete").when(eligible, "incomplete_at_reference")
                        .otherwise("incomplete_below_reference")))


def _derived_energy(frame: DataFrame) -> DataFrame:
    n, total = F.col("eligible_positions"), F.col("observed_kwh")
    without = F.col("without_outliers_kwh")
    difference = F.abs(F.col("excluded_kwh"))
    return (coverage_metrics(frame)
            .withColumn("mean_hourly_kwh", F.try_divide(total.cast("double"), n))
            .withColumn("outlier_positions", F.col("lower_outliers") + F.col("upper_outliers"))
            .withColumn("excluded_kwh", F.when(n > 0, F.coalesce("excluded_kwh", F.lit(0).cast(ENERGY))))
            .withColumn("negative_kwh", F.when(n > 0, F.coalesce("negative_kwh", F.lit(0).cast(ENERGY))))
            .withColumn("absolute_difference_kwh", F.when(without.isNotNull(), difference))
            .withColumn("relative_difference", F.try_divide(
                F.col("absolute_difference_kwh").cast("double"), F.abs(total).cast("double"),
            )))


def _periods(frame: DataFrame, start: date, end: date) -> DataFrame:
    day = F.col("nominal_date")
    def bounds(name, first, last):
        return F.struct(F.lit(name).alias(PERIOD[0]), first.alias(PERIOD[1]), last.alias(PERIOD[2]))

    periods = F.array(
        bounds("day", day, day),
        bounds("month", F.trunc(day, "month"), F.last_day(day)),
        bounds("year", F.trunc(day, "year"), F.make_date(F.year(day), F.lit(12), F.lit(31))),
        bounds("study", F.lit(start), F.lit(end)),
    )
    return frame.withColumn("_period", F.explode(periods)).select("*", "_period.*").drop("_period")



def rollup(frame: DataFrame, groups: tuple[str, ...]) -> DataFrame:
    """Combine disjoint groups using additive sufficient statistics."""
    return frame.groupBy(*groups).agg(
        *[F.sum(name).alias(name) for name in (*COUNTS, *SUMS)],
        F.min("min_hourly_kwh").alias("min_hourly_kwh"),
        F.max("max_hourly_kwh").alias("max_hourly_kwh"),
    )


def energy_periods(positions: DataFrame, start: date = START, end: date = END) -> DataFrame:
    grain = (*PERIOD, "building_id", *DIMENSIONS)
    aggregated = _energy_metrics(_periods(positions, start, end), *grain)
    # A building contributes if it has an eligible reading in the group. The
    # expected count always includes every selected member of the scope.
    grouped = (aggregated.withColumn("_level", F.explode(F.array(
        F.lit("building"), F.lit("site"), F.lit("cohort"),
    )))
        .withColumn("_contributing", (F.col("eligible_positions") > 0).cast("long"))
        .withColumn("_complete", (F.col("eligible_positions") == F.col("expected_positions")).cast("long"))
        .withColumn("_valid_area", F.col("floor_area_m2").isNotNull().cast("long"))
        .withColumn("building_id", F.when(F.col("_level") == "building", F.col("building_id")))
        .withColumn("site_id", F.when(F.col("_level") != "cohort", F.col("site_id"))))
    for name in DIMENSIONS[1:]:
        grouped = grouped.withColumn(name, F.when(F.col("_level") == "building", F.col(name)))
    counts = [F.sum(name).alias(name) for name in (*COUNTS, *SUMS)]
    metrics = grouped.groupBy("_level", *grain).agg(
        *counts, F.min("min_hourly_kwh").alias("min_hourly_kwh"),
        F.max("max_hourly_kwh").alias("max_hourly_kwh"), F.count("*").alias("selected_buildings"),
        F.sum("_contributing").alias("contributing_buildings"),
        F.sum("_complete").alias("complete_buildings"),
        F.sum("_valid_area").alias("buildings_with_valid_area"),
    ).withColumnRenamed("_level", "scope")
    result = _derived_energy(metrics)
    return (result.withColumn("intensity_kwh_m2", F.try_divide(
        F.col("observed_kwh").cast("double"), F.col("floor_area_m2").cast("double"),
    )).withColumn("intensity_status", F.when(F.col("scope") != "building", "not_applicable")
                  .when(F.col("floor_area_m2").isNull(), "invalid_area")
                  .when(F.col("observed_kwh").isNull(), "no_eligible")
                  .when(F.col("coverage_status") == "complete", "complete_period")
                  .otherwise("incomplete_observed_period")))


def energy_profiles(positions: DataFrame) -> DataFrame:
    hour = F.expr("nominal_second_of_day DIV 3600").cast("int")
    weekday = F.weekday("nominal_date") + 1
    month = F.month("nominal_date")
    null = F.lit(None).cast("int")
    def label(name, *coordinates):
        return F.struct(F.lit(name).alias(PROFILE[0]),
                        *(value.alias(key) for key, value in zip(PROFILE[1:], coordinates, strict=True)))

    profiles = F.array(
        label("hour", hour, null, null),
        label("weekday", null, weekday, null),
        label("month_of_year", null, null, month),
        label("hour_weekday", hour, weekday, null),
    )
    expanded = positions.withColumn("_profile", F.explode(profiles)).select("*", "_profile.*")
    return _derived_energy(_energy_metrics(expanded, "building_id", *DIMENSIONS, *PROFILE))


def weather_observations(weather: DataFrame) -> DataFrame:
    energy = F.when((F.col("value_parse_status") == "finite") &
                    (F.col("timestamp_parse_status") == "valid_nominal"),
                    F.col("electricity_value_numeric"))
    fields = []
    for name in WEATHER_UNITS:
        prefix = f"weather_{name}"
        status, special = F.col(prefix + "_status"), F.col(prefix + "_potential_special_code")
        numeric = F.col(prefix + "_numeric")
        pair = ((F.col("weather_association_status") == "associated_unique") &
                (status == "finite") & ~special & numeric.isNotNull() & energy.isNotNull())
        fields.extend((status, special, numeric, F.when(pair, numeric).alias(prefix + "_paired")))
    return weather.select(
        *KEY, "timestamp_original", F.col("metadata_site_id").alias("site_id"),
        energy.alias("eligible_kwh"), "value_parse_status", *ASSOCIATION, *fields,
    )


def weather_coverage(observations: DataFrame) -> DataFrame:
    month = F.trunc("nominal_date", "month")
    scoped = observations.withColumn("month_start", F.explode(F.array(month, F.lit(None).cast("date"))))
    values = []
    for name, unit in WEATHER_UNITS.items():
        prefix = f"weather_{name}"
        values.append(F.struct(
            F.lit(name).alias("variable"), F.lit(unit).alias("unit"),
            F.col(prefix + "_paired").alias("paired"), F.col(prefix + "_potential_special_code").alias("special"),
        ))
    long = scoped.withColumn("_variable", F.explode(F.array(*values))).select("*", "_variable.*")
    eligible = F.col("eligible_kwh").isNotNull()
    associated = F.col("weather_association_status") == "associated_unique"
    paired = F.col("paired").isNotNull()
    result = long.groupBy("building_id", "site_id", "month_start", "variable", "unit").agg(
        F.count("*").alias("nominal_positions"), count_if(associated).alias("associated_positions"),
        count_if(eligible).alias("eligible_electrical"), count_if(paired).alias("valid_pairs"),
        count_if(eligible & associated & ~paired).alias("associated_variable_unavailable"),
        count_if(eligible & associated & F.col("special")).alias("potential_special_codes"),
        count_if(eligible & (F.col("weather_association_status") == "missing_observation"))
        .alias("missing_association"),
        count_if(eligible & ~associated & (F.col("weather_association_status") != "missing_observation"))
        .alias("rejected_association"),
        F.countDistinct(F.when(paired, F.col("weather_timestamp_original"))).alias("distinct_weather_keys"),
        F.min("paired").alias("min_paired_value"), F.max("paired").alias("max_paired_value"),
        F.avg(F.when(F.col("variable") != "windDirection", F.col("paired").cast("double")))
        .alias("mean_paired_value"),
        F.avg(F.when(paired, F.col("eligible_kwh").cast("double"))).alias("paired_mean_hourly_kwh"),
    )
    return (result.withColumn("unpaired_electrical", F.col("eligible_electrical") - F.col("valid_pairs"))
            .withColumn("paired_coverage", F.try_divide("valid_pairs", "eligible_electrical")))
