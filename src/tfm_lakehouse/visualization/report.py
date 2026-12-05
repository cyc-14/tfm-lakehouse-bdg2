"""Cross-check extracted values and index the thesis figures."""

from collections import defaultdict
import csv
from decimal import Decimal
from pathlib import Path

from tfm_lakehouse.visualization.datasets import PUBLICATION, STATUSES


def load(root, name):
    with (root / f"{name}.csv").open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


def _sum(rows, field):
    return sum(int(row[field]) for row in rows)


def _require(condition, message):
    if not condition:
        raise ValueError(message)


def summarize(root: Path) -> dict:
    study, = load(root, "cohort_study")
    years = load(root, "cohort_year")
    months, days = (load(root, f"cohort_{kind}") for kind in ("month", "day"))
    buildings, sites = (load(root, kind) for kind in ("buildings", "sites"))
    quality = load(root, "building_day_quality")
    profiles, weather = (load(root, kind) for kind in ("cohort_profiles", "weather_study"))
    keys, = load(root, "temperature_keys")
    sample = load(root, "temperature_january_coverage")
    building_year, building_month = (load(root, kind) for kind in ("building_year", "building_month"))
    tally = {name: _sum(quality, name) for name in (*STATUSES, "days")}
    tally["building_years_at_reference"] = sum(row["reference_eligible"] == "True" for row in building_year)
    tally["building_months_at_reference"] = sum(row["reference_eligible"] == "True" for row in building_month)
    for row in quality:
        _require(sum(int(row[key]) for key in STATUSES) == int(row["days"]) == 731,
                 "Daily building status partitions differ")
    for row in weather:
        available = int(row["valid_pairs"])
        unpaired = sum(int(row[key]) for key in ("missing_association", "rejected_association",
                                                "associated_variable_unavailable"))
        _require(available + unpaired == int(row["eligible_electrical"])
                 and int(row["potential_special_codes"]) <= int(row["associated_variable_unavailable"]),
                 "Weather coverage denominators disagree")

    main = Decimal(study["observed_kwh"])
    for rows in (months, days, years, buildings, sites):
        _require(sum(Decimal(r["observed_kwh"]) for r in rows if r["observed_kwh"]) == main
                 and _sum(rows, "eligible_positions") == int(study["eligible_positions"]),
                 "A disjoint study partition does not match the extracted Gold cohort aggregate")
    _require(Decimal(study["without_outliers_kwh"]) + Decimal(study["excluded_kwh"]) == main
             and int(study["eligible_without_outliers"]) + int(study["outlier_positions"])
             == int(study["eligible_positions"]), "Gold IQR sensitivity components disagree")
    for row in buildings:
        expected = float(Decimal(row["observed_kwh"]) / Decimal(row["floor_area_m2"]))
        _require(abs(expected - float(row["intensity_kwh_m2"])) <= 1e-12 * max(abs(expected), 1.0),
                 "Building intensity does not match observed kWh and floor area")
    hour_groups = defaultdict(list)
    for row in load(root, "building_hours"):
        hour_groups[int(row["hour"])].append(row)
    for row in (r for r in profiles if r["profile"] == "hour"):
        contributors = hour_groups[int(float(row["hour"]))]
        amount = sum(Decimal(r["observed_kwh"]) for r in contributors if r["observed_kwh"])
        eligible = _sum(contributors, "eligible_positions")
        expected = float(amount / eligible)
        _require(eligible == int(row["eligible_positions"]) and amount == Decimal(row["observed_kwh"])
                 and _sum(contributors, "expected_positions") == int(row["expected_positions"])
                 and abs(expected - float(row["mean_hourly_kwh"])) <= 1e-12 * max(abs(expected), 1.0),
                 "Hourly profile does not match Gold building sums and counts")
    for row in sample:
        _require(int(row["valid_pairs"]) == int(row["distinct_weather_keys"]),
                 "Repeated meteorological key within selected facet")
    checks = [
        (study, {"eligible_positions": 280352, "expected_positions": 280704, "missing_positions": 352,
                 "zero_positions": 6114, "negative_positions": 0, "outlier_positions": 5909,
                 "lower_outliers": 4296, "upper_outliers": 1613, "eligible_without_outliers": 274443}),
        (tally, {"days": 11696, "complete": 11463, "incomplete_below_reference": 52,
                 "building_years_at_reference": 32, "building_months_at_reference": 384}),
        (keys, {"valid_pairs": 279817, "distinct_keys": 70048, "repeated_keys": 70012}),
    ]
    discrepancies = [{"field": field, "observed": int(observed[field]), "cross_check": expected}
                     for observed, fields in checks for field, expected in fields.items()
                     if int(observed[field]) != expected]
    rounded = [
        (study, "observed_kwh", "16577944.91"), (years[0], "observed_kwh", "8356307.36"),
        (years[1], "observed_kwh", "8221637.54"), (study, "excluded_kwh", "132251.42"),
        (study, "without_outliers_kwh", "16445693.49"),
    ]
    discrepancies.extend({"field": field, "period_start": row["period_start"],
                          "observed": row[field], "cross_check_rounded_kwh": expected}
                         for row, field, expected in rounded
                         if Decimal(row[field]).quantize(Decimal(".01")) != Decimal(expected))

    def extrema(rows, field):
        eligible = [r for r in rows if r[field]]
        return {key: function(eligible, key=lambda row: Decimal(row[field]))
                for key, function in (("minimum", min), ("maximum", max))}

    from tfm_lakehouse.visualization.datasets import PROFILE_SIZES

    return {
        "cohort": study, "annual": years, "sites": sites, "building_study": buildings, "daily_quality": tally,
        "daily_extrema": extrema(days, "observed_kwh"), "monthly_extrema": extrema(months, "observed_kwh"),
        "monthly_by_year": {str(year): extrema([row for row in months if row["period_start"][:4] == str(year)],
                                              "observed_kwh") for year in (2016, 2017)},
        "profiles": {key: extrema([r for r in profiles if r["profile"] == key], "mean_hourly_kwh")
                     for key in PROFILE_SIZES}, "intensity_extrema": extrema(buildings, "intensity_kwh_m2"),
        "weather": weather, "temperature_keys": keys, "weather_selection": sample, "discrepancies": discrepancies,
    }


def catalogue(summary):
    from tfm_lakehouse.visualization.figures import es

    s = summary
    daily = s["daily_extrema"]
    monthly = s["monthly_extrema"]
    profile = s["profiles"]["hour"]
    intensity = s["intensity_extrema"]
    study = s["cohort"]
    q = s["daily_quality"]
    weather = {row["variable"]: row for row in s["weather"]}
    air = weather["airTemperature"]
    rain = weather["precipDepth6HR"]

    def entries(title, data, scope, units, eligibility, observation, limitation):
        return dict(title=title, datasets=data, scope=scope, units=units, eligibility=eligibility,
                    observation=observation, limitation=limitation, objectives=["OE5", "OE7"])

    def kwh(row, key="observed_kwh"):
        return es(Decimal(row[key]), 2)

    result = {
        "energia_mensual": entries(
            "Energía eléctrica mensual observada en la cohorte", ["cohort_month"],
            "Los 24 meses nominales de 2016–2017 en los 16 edificios, con comparación interanual por mes",
            "kWh observados", "Posiciones elegibles sobre horas nominales del mes y 16 edificios",
            f"Entre {kwh(monthly['minimum'])} y {kwh(monthly['maximum'])} kWh observados",
            "Los meses tienen distinta duración y la energía cubre la parte observada"),
        "energia_diaria": entries(
            "Energía diaria y cobertura de la cohorte", ["cohort_day"],
            "Los 731 días nominales de 2016–2017 en los 16 edificios",
            "kWh y porcentaje de posiciones elegibles", "384 posiciones por día y referencia eléctrica del 95 %",
            f"Entre {kwh(daily['minimum'])} y {kwh(daily['maximum'])} kWh en un día",
            "El mínimo observado corresponde a un día incompleto"),
        "perfiles_cohorte": entries(
            "Perfiles de energía de la cohorte", ["cohort_profiles"],
            "Horas, días ISO, meses del año y combinaciones hora × día en 2016–2017",
            "kWh por intervalo elegible", "Suma de kWh de los edificios dividida por su número de lecturas elegibles",
            f"Extremos horarios de {kwh(profile['minimum'], 'mean_hourly_kwh')} y "
            f"{kwh(profile['maximum'], 'mean_hourly_kwh')} kWh por intervalo",
            "El perfil ponderado responde a las lecturas observadas y a la composición de la cohorte"),
        "energia_intensidad_edificios": entries(
            "Energía e intensidad observadas por edificio", ["buildings"],
            "Los 16 edificios durante 2016–2017", "kWh y kWh/m² de superficie",
            "Lecturas finitas y superficie positiva verificada. Se indica el periodo incompleto",
            f"Intensidades de {kwh(intensity['minimum'], 'intensity_kwh_m2')} a "
            f"{kwh(intensity['maximum'], 'intensity_kwh_m2')} kWh/m²",
            "La intensidad observada describe energía por superficie y depende del periodo y de los servicios"),
        "sensibilidad_iqr": entries(
            "Frecuencia e influencia de los atípicos IQR", ["buildings"],
            "Los 16 edificios durante 2016–2017", "Porcentaje IQR, kWh y diferencia relativa",
            "Atípicos inferiores y superiores sobre lecturas evaluables. La población principal incluye los atípicos",
            f"{es(int(study['outlier_positions']))} atípicos en la cohorte y {kwh(study, 'excluded_kwh')} kWh excluidos",
            "La exclusión representa una sensibilidad a los límites IQR aceptados"),
        "temperatura_energia": entries(
            "Temperatura del aire y energía horaria en enero de 2017", ["temperature_january", "temperature_january_coverage"],
            "Primer building_id por orden lexicográfico en Bull, Fox, Peacock y Robin, durante enero de 2017",
            "°C y kWh por intervalo horario",
            "Parejas válidas a partir del campo de emparejamiento Gold. Cada panel indica su denominador eléctrico",
            f"{es(_sum(s['weather_selection'], 'valid_pairs'))} parejas entre las cuatro facetas",
            "Cada panel tiene escala vertical propia. La asociación nominal permite una lectura descriptiva"),
        "cobertura_electrica": entries(
            "Cobertura eléctrica por edificio", ["building_month", "building_day_quality"],
            "384 periodos edificio-mes y 11.696 periodos edificio-día",
            "Porcentaje de horas nominales y número de días",
            "Cobertura eléctrica basada en posiciones elegibles y previstas, con referencia del 95 %",
            f"{es(q['complete'])} días-edificio completos y {es(q['incomplete_below_reference'])} por debajo del 95 %",
            "Un mes con cobertura alta puede contener días con disponibilidad baja"),
        "cobertura_meteorologica": entries(
            "Disponibilidad meteorológica por variable", ["weather_study", "temperature_keys"],
            "Ocho variables para los 16 edificios durante 2016–2017", "Parejas y porcentaje sobre lecturas eléctricas elegibles",
            "Asociación única, valor finito y ausencia de señal de código especial",
            f"Temperatura del aire {es(float(air['paired_coverage']) * 100, 2)} % y "
            f"precipitación de 6 h {es(float(rain['paired_coverage']) * 100, 2)} %",
            "Varios edificios comparten claves de sitio y etiqueta meteorológica"),
        "energia_emplazamientos": entries(
            "Energía observada por emplazamiento", ["sites"],
            "Los edificios seleccionados de los cuatro emplazamientos durante 2016–2017", "kWh y edificios",
            "Se indica el número de edificios contribuyentes y la cobertura eléctrica",
            "Bull incluye siete edificios. Los otros tres emplazamientos incluyen tres cada uno",
            "Los totales reúnen grupos de distinto tamaño y composición"),
        "perfiles_edificios": entries(
            "Perfiles horarios por edificio", ["building_hours"],
            "24 horas nominales para cada uno de los 16 edificios durante 2016–2017",
            "kWh por intervalo elegible", "Suma horaria y lecturas elegibles por edificio",
            "La escala común permite contrastar los perfiles de quince edificios. Wallace se muestra en su propia escala",
            "Las horas nominales conservan las etiquetas de origen y las zonas sin resolver"),
        "energia_anual_edificios": entries(
            "Energía anual observada por edificio", ["building_year", "buildings"], "Los 16 edificios en 2016 y 2017",
            "kWh observados", "8.784 horas previstas por edificio en 2016 y 8.760 en 2017",
            "Los 32 periodos anuales superan la referencia de cobertura",
            "La comparación conserva los diferentes denominadores anuales y las ausencias"),
    }
    for i, figure in enumerate(result.values()):
        figure["group"] = "Principal" if i < 8 else "Complementaria"
        figure["caption"] = f"{figure['scope']}. {figure['eligibility']}. {figure['limitation']}."
    return result


def write_portfolio(root, figures, definitions, summary, *, data_prefix="plotting-data", publication=PUBLICATION):
    from tfm_lakehouse.visualization.figures import es

    days = ("lunes", "martes", "miércoles", "jueves", "viernes", "sábado", "domingo")
    outline = ["# Figuras y pies para la memoria", "", "[Portafolio PDF](figures/portafolio.pdf) · "
               "[Resultados descriptivos](resultados.md) · [Manifiesto reproducible](figuras.json)", "",
               f"Fuente común Gold `{publication}`, versión Delta 0.", ""]
    for group in ("Principal", "Complementaria"):
        outline.extend((f"## {group}", ""))
        for key, fig in figures.items():
            if fig["group"] != group:
                continue
            links = " · ".join(f"[{ext.upper()}](figures/{key}.{ext})" for ext in ("png", "svg", "pdf"))
            data = " · ".join(f"[{name}.csv]({data_prefix}/{name}.csv)" for name in fig["datasets"])
            tables = sorted({table for name in fig["datasets"] for table in definitions[name]["source_tables"]})
            sources = ", ".join(f"`{table}`" for table in tables)
            outline.extend((f"### {fig['title']}", "", f"`{key}` · {links} · {data}", "",
                            f"Gold {sources}. Objetivos OE5 y OE7. "
                            f"Unidades {fig['units']}.", "", f"**Pie propuesto.** {fig['caption']}", "",
                            f"**Lectura.** {fig['observation']}.", ""))
    outline.extend(("## Exploración fuera del portafolio", "",
                    "La asociación temperatura–energía se presenta como dispersión descriptiva. "
                    "Ajustes, correlaciones y contrastes quedan pendientes de metodología.", ""))
    with (root / "indice.md").open("x", encoding="utf-8") as file:
        file.write("\n".join(outline))

    def kwh(row, key="observed_kwh"):
        return es(Decimal(row[key]), 2)

    s = summary
    cohort = s["cohort"]
    annual = s["annual"]
    daily = s["daily_extrema"]
    week = s["profiles"]["weekday"]
    hour = s["profiles"]["hour"]
    wallace = next(r for r in s["building_study"] if r["building_id"] == "Fox_lodging_Wallace")
    values = [
        "# Resultados descriptivos de H08" if publication == PUBLICATION else "# Resultados descriptivos", "",
        f"La cohorte registró **{kwh(cohort)} kWh** en 2016–2017. Hubo "
        f"{es(int(cohort['eligible_positions']))} lecturas elegibles de {es(int(cohort['expected_positions']))} "
        f"posiciones, {es(int(cohort['missing_positions']))} ausencias, {es(int(cohort['zero_positions']))} ceros "
        f"y {es(int(cohort['negative_positions']))} lecturas negativas.", "",
        f"En 2016 se observaron {kwh(annual[0])} kWh y en 2017, {kwh(annual[1])} kWh. "
        f"La diferencia observada fue de {es(Decimal(annual[0]['observed_kwh']) - Decimal(annual[1]['observed_kwh']), 2)} kWh, "
        f"con medias de {kwh(annual[0], 'mean_hourly_kwh')} y {kwh(annual[1], 'mean_hourly_kwh')} kWh por intervalo elegible. "
        "Cada año conserva sus horas nominales y su cobertura.", "",
        f"Los máximos mensuales de 2016 y 2017 fueron "
        f"{s['monthly_by_year']['2016']['maximum']['period_start'][:7]} y "
        f"{s['monthly_by_year']['2017']['maximum']['period_start'][:7]}. El mínimo y el máximo diarios fueron "
        f"{kwh(daily['minimum'])} y {kwh(daily['maximum'])} kWh en {daily['minimum']['period_start']} "
        f"y {daily['maximum']['period_start']}, con {daily['minimum']['eligible_positions']} y "
        f"{daily['maximum']['eligible_positions']} de 384 posiciones.", "",
        f"El perfil horario tuvo su menor media a las {int(float(hour['minimum']['hour'])):02}:00 "
        f"({kwh(hour['minimum'], 'mean_hourly_kwh')} kWh por intervalo) y la mayor a las "
        f"{int(float(hour['maximum']['hour'])):02}:00 ({kwh(hour['maximum'], 'mean_hourly_kwh')}). "
        f"Los extremos semanales fueron {days[int(float(week['minimum']['iso_weekday'])) - 1]} "
        f"({kwh(week['minimum'], 'mean_hourly_kwh')}) y "
        f"{days[int(float(week['maximum']['iso_weekday'])) - 1]} "
        f"({kwh(week['maximum'], 'mean_hourly_kwh')}).", "",
        f"Wallace aportó el {es(100 * Decimal(wallace['observed_kwh']) / Decimal(cohort['observed_kwh']), 2)} % "
        "de la energía observada. Los totales de emplazamiento son "
        + ", ".join(f"{row['site_id']} {kwh(row)} kWh ({row['contributing_buildings']} edificios)" for row in s["sites"])
        + ". Las intensidades van de "
        f"{kwh(s['intensity_extrema']['minimum'], 'intensity_kwh_m2')} a "
        f"{kwh(s['intensity_extrema']['maximum'], 'intensity_kwh_m2')} kWh/m².", "",
        f"Los {es(int(cohort['outlier_positions']))} atípicos aceptados incluyen "
        f"{es(int(cohort['lower_outliers']))} inferiores y {es(int(cohort['upper_outliers']))} superiores. "
        f"Su aporte suma {kwh(cohort, 'excluded_kwh')} kWh. La sensibilidad deja "
        f"{es(int(cohort['eligible_without_outliers']))} lecturas y {kwh(cohort, 'without_outliers_kwh')} kWh.", "",
        f"Temperatura del aire aporta {es(int(s['temperature_keys']['valid_pairs']))} parejas y "
        f"{es(int(s['temperature_keys']['distinct_keys']))} claves de sitio y etiqueta, de las que "
        f"{es(int(s['temperature_keys']['repeated_keys']))} aparecen en varios edificios. La cobertura "
        "depende de cada variable, con ausencias de asociación, duplicidades rechazadas y posibles códigos especiales.", "",
        "Los edificios Dormitory de BDG2 sustentan un caso ficticio. Las diferencias observadas dependen del alcance "
        "y la cobertura. La intensidad describe energía por superficie. La comparación causal exigiría otras evidencias. "
        "Siguen pendientes la ratificación conjunta, tres superficies del libro de trabajo y etiquetas de zona horaria en "
        "trece edificios. Las asociaciones usan etiquetas nominales y las parejas con la misma clave meteorológica comparten "
        "observación de origen.", "",
    ]
    with (root / "resultados.md").open("x", encoding="utf-8") as file:
        file.write("\n".join(values))
