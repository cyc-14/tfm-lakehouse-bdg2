"""Gold filters and strict materialization bounds for the H08 portfolio."""

from datetime import date
from pathlib import Path

from pyspark.sql import DataFrame, functions as F

from tfm_lakehouse.gold import analytics as gold

PUBLICATION = "gold-v1-d1705071767240b383851a522caa1dee"
INPUTS = {
    "energy_periods": ("0dc9160b-0d2b-4a84-88a2-d7861a14b184", 15918),
    "energy_profiles": ("71d09527-8397-4df0-914e-7a9e29ddb264", 3376),
    "weather_observations": ("cc76ad8e-f4eb-4910-8e93-047c4ca8cef9", 280704),
    "weather_coverage": ("5c7c1122-2034-4601-968a-5362061e9e85", 3200),
}
WEATHER_MONTH = "2017-01-01"
ELIGIBILITY = ("eligible_positions", "expected_positions", "coverage", "coverage_status",
               "reference_eligible")
ENERGY = ("observed_kwh", *ELIGIBILITY, "missing_positions", "invalid_positions",
          "zero_positions", "negative_positions")
PROFILE_KEYS = gold.PROFILE
PROFILE_SIZES = {"hour": 24, "weekday": 7, "month_of_year": 12, "hour_weekday": 168}
STATUSES = ("complete", "incomplete_at_reference", "incomplete_below_reference", "no_eligible")
PAIR_COUNT = ("eligible_electrical", "valid_pairs", "missing_association", "rejected_association",
              "associated_variable_unavailable", "potential_special_codes")
SITES = ("Bull", "Fox", "Peacock", "Robin")


def bounded(frame: DataFrame, keys: tuple[str, ...], count: int):
    """Collect at most one more than the expected grain; reject any mismatch."""
    rows = frame.orderBy(*keys).limit(count + 1).toPandas()
    if len(rows) != count or rows.duplicated(subset=list(keys)).any():
        raise ValueError(f"Unexpected plotting grain {keys}, expected {count}, found {len(rows)}")
    for field in frame.schema.fields:
        if field.dataType.typeName() in ("integer", "long") and rows[field.name].isna().any():
            rows[field.name] = rows[field.name].astype("Int64")
    return rows


def weighted_profiles(profiles: DataFrame) -> DataFrame:
    """Combine disjoint building sums and counts before computing the mean."""
    return (profiles.groupBy(*PROFILE_KEYS)
            .agg(F.sum("observed_kwh").alias("observed_kwh"),
                 F.sum("eligible_positions").alias("eligible_positions"),
                 F.sum("expected_positions").alias("expected_positions"))
            .withColumn("mean_hourly_kwh", F.try_divide(F.col("observed_kwh").cast("double"),
                                                        "eligible_positions")))


def _require(condition, message):
    if not condition:
        raise ValueError(message)


def extract(frames: dict[str, DataFrame], destination: Path) -> dict:
    """Seal bounded CSVs with exact Decimal columns and reproducible query definitions."""
    definitions = {}

    def store(name, frame, keys, count, source, query, units):
        rows = bounded(frame, keys, count)
        with (destination / f"{name}.csv").open("x", encoding="utf-8", newline="") as stream:
            rows.to_csv(stream, index=False, lineterminator="\n")
        definitions[name] = {
            "rows": count, "key": keys, "fields": frame.schema.jsonValue(), "source_tables": source,
            "query": query, "units_and_denominators": units,
        }
        return rows

    periods, profiles, observations, weather = (frames[name] for name in INPUTS)
    cohort = periods.where("scope = 'cohort'")
    for grain, count in (("day", 731), ("month", 24), ("year", 2), ("study", 1)):
        rows = store(f"cohort_{grain}", cohort.where(F.col("granularity") == grain)
                     .select("period_start", "period_end", *ENERGY, "mean_hourly_kwh",
                             "outlier_positions", "lower_outliers", "upper_outliers",
                             "without_outliers_kwh", "excluded_kwh", "eligible_without_outliers"),
                     ("period_start",), count, ["energy_periods"],
                     f"scope = cohort, granularity = {grain}",
                     "kWh observados; cobertura = lecturas elegibles / posiciones nominales previstas")
        if grain in ("day", "month", "year"):
            frequency = {"day": "D", "month": "MS", "year": "YS"}[grain]
            import pandas as pd

            expected = pd.date_range(gold.START, gold.END, freq=frequency)
            _require(list(pd.to_datetime(rows["period_start"])) == list(expected), "Nominal Gold calendar differs")

    buildings = periods.where("scope = 'building'")
    context = ("building_id", "site_id")
    study = store("buildings", buildings.where("granularity = 'study'")
                  .select(*context, *ENERGY, "floor_area_m2", "intensity_kwh_m2", "intensity_status",
                          "iqr_evaluable_positions", "outlier_positions", "lower_outliers", "upper_outliers",
                          "eligible_without_outliers", "without_outliers_kwh", "excluded_kwh", "relative_difference"),
                  ("building_id",), 16, ["energy_periods"], "scope = building, granularity = study",
                  "kWh y kWh/m² observados; frecuencia IQR sobre posiciones evaluables")
    store("building_year", buildings.where("granularity = 'year'").select(*context, "period_start", *ENERGY),
          ("building_id", "period_start"), 32, ["energy_periods"], "scope = building, granularity = year",
          "kWh y posiciones elegibles / previstas")
    store("sites", periods.where("scope = 'site' and granularity = 'study'")
          .select("site_id", *ENERGY, "selected_buildings", "contributing_buildings"),
          ("site_id",), 4, ["energy_periods"], "scope = site, granularity = study",
          "kWh y edificios seleccionados y contribuyentes")
    store("cohort_profiles", weighted_profiles(profiles), PROFILE_KEYS, sum(PROFILE_SIZES.values()),
          ["energy_profiles"], "group by profile, hour, iso_weekday, month_of_year; sum energy and counts",
          "kWh por intervalo elegible = suma kWh / suma posiciones elegibles")
    store("building_hours", profiles.where("profile = 'hour'")
          .select(*context, "hour", "observed_kwh", "mean_hourly_kwh", *ELIGIBILITY),
          ("building_id", "hour"), 384, ["energy_profiles"], "profile = hour, los 16 edificios",
          "kWh por intervalo elegible y posiciones elegibles / previstas")
    store("building_month", buildings.where("granularity = 'month'")
          .select(*context, "period_start", *ELIGIBILITY),
          ("building_id", "period_start"), 384, ["energy_periods"], "scope = building, granularity = month",
          "cobertura = lecturas elegibles / posiciones nominales previstas")
    day_quality = buildings.where("granularity = 'day'").groupBy(*context).agg(
        F.count("*").alias("days"),
        *[F.count(F.when(F.col("coverage_status") == status, 1)).alias(status) for status in STATUSES],
    )
    store("building_day_quality", day_quality, ("building_id",), 16, ["energy_periods"],
          "scope = building, granularity = day; count each coverage_status by building and site",
          "recuento de días por estado, con 731 días nominales por edificio")

    selected = study.sort_values("building_id").groupby("site_id", sort=True)["building_id"].first().to_dict()
    _require(tuple(selected) == SITES, "Unexpected set of Gold sites")
    january = observations.where(
        F.col("building_id").isin(*selected.values()) & (F.col("nominal_date") >= F.lit(date(2017, 1, 1)))
        & (F.col("nominal_date") < F.lit(date(2017, 2, 1))),
    )
    points = store(
        "temperature_january", january.select(
            *context, "nominal_date", "nominal_second_of_day", "weather_timestamp_original",
            "weather_association_status", "eligible_kwh", "weather_airTemperature_paired",
            "weather_airTemperature_status", "weather_airTemperature_potential_special_code",
        ), ("site_id", "building_id", "nominal_date", "nominal_second_of_day"), 4 * 744,
        ["weather_observations"], f"January 2017; first lexicographic building_id per site: {selected}",
        "°C y kWh por intervalo horario; pareja válida según campo paired de Gold",
    )
    check = store(
        "temperature_january_coverage", weather.where(
            F.col("building_id").isin(*selected.values()) & (F.col("month_start") == F.lit(WEATHER_MONTH))
            & (F.col("variable") == "airTemperature"),
        ).select(*context, "month_start", "unit", *PAIR_COUNT, "paired_coverage", "distinct_weather_keys"),
        ("site_id", "building_id"), 4, ["weather_coverage"],
        "same January/building selection as temperature_january; variable = airTemperature",
        "parejas válidas / lecturas eléctricas elegibles",
    )
    for row in check.itertuples(index=False):
        section = points.loc[points["building_id"].eq(row.building_id)]
        pairs = section.loc[section["weather_airTemperature_paired"].notna()]
        _require(len(section) == 744 and int(section["eligible_kwh"].notna().sum()) == row.eligible_electrical
                 and len(pairs) == row.valid_pairs
                 and int(pairs["weather_timestamp_original"].nunique()) == row.distinct_weather_keys,
                 f"Expected temperature points and keys differ for {row.building_id}")
    totals = (weather.where("month_start IS NULL").groupBy("variable", "unit")
              .agg(*[F.sum(key).alias(key) for key in PAIR_COUNT])
              .withColumn("paired_coverage", F.try_divide("valid_pairs", "eligible_electrical")))
    weather_rows = store("weather_study", totals, ("variable",), 8, ["weather_coverage"],
                         "month_start IS NULL; sum building counts by variable and unit",
                         "parejas válidas / lecturas eléctricas elegibles; códigos especiales dentro de no disponibles")
    repeats = (observations.where("weather_airTemperature_paired IS NOT NULL")
               .groupBy("site_id", "weather_timestamp_original").agg(
                   F.count("*").alias("pairs"), F.countDistinct("building_id").alias("buildings"),
               ).agg(F.lit("airTemperature").alias("variable"), F.sum("pairs").alias("valid_pairs"),
                     F.count("*").alias("distinct_keys"),
                     F.count(F.when(F.col("buildings") > 1, 1)).alias("repeated_keys")))
    counts = store("temperature_keys", repeats, ("variable",), 1, ["weather_observations"],
                   "valid air-temperature pairs; group by site_id and weather_timestamp_original; count buildings",
                   "claves sitio-etiqueta y claves con dos o más edificios")
    _require(int(counts.iloc[0]["valid_pairs"]) ==
             int(weather_rows.loc[weather_rows["variable"].eq("airTemperature"), "valid_pairs"].iloc[0]),
             "Cohort counts for temperature disagree across Gold tables")
    return definitions
