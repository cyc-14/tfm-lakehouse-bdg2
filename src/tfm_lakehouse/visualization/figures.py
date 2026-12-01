"""Seaborn graphics for bounded Gold datasets, with Matplotlib export."""

from itertools import chain
from pathlib import Path
import xml.etree.ElementTree as ET

import matplotlib

matplotlib.use("Agg")

from matplotlib import pyplot as plt
from matplotlib.backends.backend_pdf import PdfPages
from matplotlib.ticker import FuncFormatter, MaxNLocator
import pandas as pd
from PIL import Image
import seaborn as sns

from tfm_lakehouse.visualization.datasets import SITES, STATUSES

MONTHS = ("Ene", "Feb", "Mar", "Abr", "May", "Jun", "Jul", "Ago", "Sep", "Oct", "Nov", "Dic")
DAYS = ("Lun", "Mar", "Mié", "Jue", "Vie", "Sáb", "Dom")
WEATHER_LABELS = {
    "airTemperature": "Temperatura del aire", "dewTemperature": "Punto de rocío",
    "cloudCoverage": "Nubosidad", "precipDepth1HR": "Precipitación de 1 h",
    "precipDepth6HR": "Precipitación de 6 h", "seaLvlPressure": "Presión al nivel del mar",
    "windDirection": "Dirección del viento", "windSpeed": "Velocidad del viento",
}
COLORS = dict(zip(SITES, ("#0072B2", "#B24B00", "#007F5F", "#7C4295"), strict=True))
INK = "#263548"
BLUE = "#0072B2"
ORANGE = "#B24B00"
GRAY = "#666666"
STATUS_LABELS = dict(zip(STATUSES, ("Completo", "Incompleto ≥ 95 %", "Incompleto < 95 %",
                                  "Sin lecturas elegibles"), strict=True))


def es(value, places=0):
    return f"{value:,.{places}f}".replace(",", "_").replace(".", ",").replace("_", ".")


def number_axis(ax, axis="y", places=0):
    getattr(ax, f"{axis}axis").set_major_formatter(FuncFormatter(lambda value, _: es(value, places)))


def _pct(ax, axis="y"):
    getattr(ax, f"{axis}axis").set_major_formatter(FuncFormatter(lambda value, _: f"{es(value, 0 if value % 1 == 0 else 1)} %"))


def line(ax, data, x, y, **style):
    """Split at missing values because Seaborn would otherwise join adjacent valid rows."""
    data = data.copy()
    if data[x].duplicated().any():
        raise ValueError(f"Duplicated line coordinates for {x}")
    data["_segment"] = data[y].isna().cumsum()
    sns.lineplot(data=data, x=x, y=y, units="_segment", estimator=None, errorbar=None, sort=False, ax=ax, **style)


def bars(ax, data, x, y, *, order=None, hue=None, hue_order=None, palette=None, color=None):
    """One finite source row per displayed bar; sum is the identity on that row."""
    category = y if order is not None else x
    fields = [category] + ([hue] if hue and hue != category else [])
    if data.duplicated(fields).any():
        raise ValueError(f"Duplicated bar coordinates for {fields}")
    sns.barplot(data=data, x=x, y=y, order=order, hue=hue, hue_order=hue_order, palette=palette,
                color=color, estimator="sum", errorbar=None, ax=ax)


def _title(fig, title, foot=None):
    fig.suptitle(title, fontweight="semibold")
    if foot:
        fig.supxlabel(foot, fontsize=9, color=GRAY)


def _period_marks(ax, data, coord, column):
    for status, marker in (("incomplete_at_reference", "o"), ("incomplete_below_reference", "x")):
        subset = data.loc[data["coverage_status"].eq(status)]
        if not subset.empty:
            ax.scatter(subset[coord], subset[column], marker=marker, s=22, facecolors="none" if marker == "o" else ORANGE,
                       edgecolors=ORANGE if marker == "o" else None, linewidths=1.1, zorder=4)


def monthly(d):
    data = d["cohort_month"].assign(date=lambda f: pd.to_datetime(f["period_start"]))
    data["month"] = data["date"].dt.month
    fig, (a, b) = plt.subplots(2, 1, figsize=(10, 7.3), layout="constrained")
    _title(fig, "Energía eléctrica mensual observada en la cohorte",
           "Círculo abierto: periodo incompleto. La duración de cada mes y la cobertura constan en los datos.")
    line(a, data, "date", "observed_kwh", color=BLUE, marker=".", linewidth=1.6)
    _period_marks(a, data, "date", "observed_kwh")
    ticks = data["date"].iloc[::3]
    a.set_xticks(ticks, [f"{MONTHS[x.month - 1]} {x.year}" for x in ticks])
    a.set(title="Serie de 24 meses", xlabel="", ylabel="Energía observada (kWh)", ylim=(0, None))
    for year, color, dash, marker in ((2016, BLUE, "-", "o"), (2017, ORANGE, "--", "s")):
        rows = data.loc[data["date"].dt.year.eq(year)]
        line(b, rows, "month", "observed_kwh", color=color, linestyle=dash, marker=marker,
             markersize=4, label=str(year))
        _period_marks(b, rows, "month", "observed_kwh")
    b.set_xticks(range(1, 13), MONTHS)
    b.set(title="Comparación mensual entre años", xlabel="Mes nominal", ylabel="Energía observada (kWh)", ylim=(0, None))
    b.legend(title="Año")
    for ax in (a, b):
        number_axis(ax)
    return fig


def daily(d):
    data = d["cohort_day"].assign(date=lambda f: pd.to_datetime(f["period_start"]),
                                 coverage_pct=lambda f: f["coverage"] * 100)
    low = data.loc[data["coverage_status"].eq("incomplete_below_reference")]
    fig, (a, b) = plt.subplots(2, 1, figsize=(10.5, 6), sharex=True, layout="constrained",
                               gridspec_kw={"height_ratios": [2, 1]})
    _title(fig, "Energía diaria y cobertura de la cohorte",
           "384 posiciones nominales por día. Círculo: incompleto desde el 95 %. "
           "Cruz: por debajo del umbral. Eje de cobertura ampliado.")
    line(a, data, "date", "observed_kwh", linewidth=.9, color=BLUE)
    _period_marks(a, data, "date", "observed_kwh")
    for row, label, y, va in ((data.loc[data["observed_kwh"].idxmax()], "Máximo", 9, "bottom"),
                               (data.loc[data["observed_kwh"].idxmin()], "Mínimo", -9, "top")):
        a.annotate(f"{label} {es(row.observed_kwh)} kWh",
                   (row["date"], row.observed_kwh), xytext=(3, y), textcoords="offset points", va=va,
                   fontsize=8, fontweight="semibold")
    a.set(xlabel="", ylabel="Energía observada (kWh)", ylim=(0, data["observed_kwh"].max() * 1.18))
    number_axis(a)
    line(b, data, "date", "coverage_pct", linewidth=.9, color=BLUE)
    b.scatter(low["date"], low["coverage_pct"], c=ORANGE, s=30, marker="x", zorder=4)
    b.axhline(95, color=ORANGE, linestyle="--", linewidth=1.2, label="Referencia eléctrica (95 %)")
    b.set(xlabel="Fecha nominal", ylabel="Cobertura", ylim=(min(88, data["coverage_pct"].min() - 1), 101))
    _pct(b)
    b.legend(loc="lower right", fontsize=8)
    ticks = pd.date_range(data["date"].min(), data["date"].max(), freq="3MS")
    b.set_xticks(ticks, [f"{MONTHS[x.month - 1]} {x.year}" for x in ticks])
    return fig


def cohort_profiles(d):
    data = d["cohort_profiles"]
    fig, axes = plt.subplots(2, 2, figsize=(11, 6.7), layout="constrained")
    _title(fig, "Perfiles de energía de la cohorte",
           "Media ponderada por lecturas elegibles. Las horas son etiquetas nominales de cada edificio.")
    for ax, grain, key, title, labels, begin in (
        (axes[0, 0], "hour", "hour", "Hora del día", [f"{x:02}" for x in range(0, 24, 4)], None),
        (axes[0, 1], "weekday", "iso_weekday", "Día de la semana", DAYS, 1),
        (axes[1, 0], "month_of_year", "month_of_year", "Mes del año", MONTHS, 1),
    ):
        subset = data.loc[data["profile"].eq(grain)].sort_values(key)
        line(ax, subset, key, "mean_hourly_kwh", color=BLUE, linewidth=1.6, marker=".", markersize=5)
        ax.set_xticks(range(0, 24, 4) if begin is None else range(begin, begin + len(labels)), labels)
        ax.set(title=title, xlabel="", ylabel="kWh por intervalo elegible", ylim=(0, None))
        number_axis(ax)
    heat = data.loc[data["profile"].eq("hour_weekday")].pivot(index="iso_weekday", columns="hour",
                                                             values="mean_hourly_kwh")
    ax = axes[1, 1]
    sns.heatmap(heat.reindex(index=range(1, 8), columns=range(24)), cmap="cividis", ax=ax,
                cbar_kws={"label": "kWh por intervalo", "format": FuncFormatter(lambda value, _: es(value, 1))}, xticklabels=False, yticklabels=DAYS)
    ax.set_xticks([x + .5 for x in range(0, 24, 4)], [f"{x:02}" for x in range(0, 24, 4)])
    ax.tick_params(axis="y", labelrotation=0)
    ax.set(title="Hora y día ISO", xlabel="Hora nominal", ylabel="")
    return fig


def _building_labels(data, completeness=False):
    data = data.copy()
    data["label"] = data["building_id"].str.split("_").str[-1] + " · " + data["site_id"]
    if completeness:
        data["label"] += data["coverage_status"].map(
            {"complete": "", "incomplete_at_reference": " *", "incomplete_below_reference": " †", "no_eligible": " ‡"},
        )
    return data


def building_comparison(d):
    data = _building_labels(d["buildings"], True).sort_values("observed_kwh", ascending=False)
    fig, (a, b) = plt.subplots(1, 2, figsize=(11, 7.3), layout="constrained", sharey=True)
    _title(fig, "Energía e intensidad observadas por edificio",
           "* Periodo incompleto con ≥ 95 % de cobertura. Orden por energía observada.")
    order = data["label"].tolist()
    for ax, field, xlabel in ((a, "observed_kwh", "Energía del estudio (kWh)"),
                               (b, "intensity_kwh_m2", "Intensidad del estudio (kWh/m²)")):
        bars(ax, data, field, "label", order=order, hue="site_id", hue_order=SITES, palette=COLORS)
        ax.set(xlabel=xlabel, ylabel="", xlim=(0, None))
        if ax.get_legend():
            ax.get_legend().remove()
        number_axis(ax, "x")
    return fig


def site_energy(d):
    data = d["sites"].copy()
    data["label"] = [f"{r.site_id} · {r.contributing_buildings}/{r.selected_buildings}" for r in data.itertuples()]
    fig, ax = plt.subplots(figsize=(8, 3.8), layout="constrained")
    _title(fig, "Energía observada por emplazamiento", "Cada rótulo indica edificios contribuyentes / seleccionados.")
    bars(ax, data, "observed_kwh", "label", order=data["label"].tolist(), hue="site_id", hue_order=SITES, palette=COLORS)
    if ax.get_legend():
        ax.get_legend().remove()
    ax.set(xlabel="Energía del estudio (kWh)", ylabel="", xlim=(0, data["observed_kwh"].max() * 1.29))
    number_axis(ax, "x")
    for i, row in enumerate(data.itertuples()):
        ax.annotate(f"{es(row.coverage * 100, 2)} %", (row.observed_kwh, i), xytext=(5, 0),
                    textcoords="offset points", va="center", fontsize=9)
    return fig


def building_profiles(d):
    data = _building_labels(d["building_hours"])
    wallace = data["building_id"].eq("Fox_lodging_Wallace")
    common_limit = data.loc[~wallace, "mean_hourly_kwh"].max() * 1.08
    description = "Etiquetas nominales y media por lectura elegible."
    if wallace.any():
        description += " Escala vertical común salvo Wallace, con escala propia."
    fig, axes = plt.subplots(4, 4, figsize=(11, 7.7), layout="constrained", sharex=True)
    _title(fig, "Perfiles horarios por edificio", description)
    groups = data.groupby("building_id", sort=True)
    for index, (ax, (building, rows)) in enumerate(zip(chain.from_iterable(axes), groups, strict=True)):
        own_scale = building == "Fox_lodging_Wallace"
        limit = rows["mean_hourly_kwh"].max() * 1.08 if own_scale else common_limit
        site = rows["site_id"].iloc[0]
        label = rows["label"].iloc[0] + (" (escala propia)" if own_scale else "")
        line(ax, rows.sort_values("hour"), "hour", "mean_hourly_kwh", color=COLORS[site], linewidth=1.5)
        ax.set(title=label, xlabel="", ylabel="", ylim=(0, limit))
        ax.tick_params(axis="y", labelleft=index % 4 == 0 or own_scale)
        ax.set_xticks([0, 6, 12, 18], ["00", "06", "12", "18"])
        number_axis(ax)
    fig.supylabel("kWh por intervalo elegible")
    return fig


def sensitivity(d):
    data = _building_labels(d["buildings"]).sort_values("building_id")
    order = data["label"].tolist()
    sides = data.melt(id_vars=["label", "iqr_evaluable_positions"], value_vars=["lower_outliers", "upper_outliers"],
                      var_name="lado", value_name="atipicos")
    sides["lado"] = sides["lado"].map({"lower_outliers": "Inferiores", "upper_outliers": "Superiores"})
    sides["percent"] = sides["atipicos"] / sides["iqr_evaluable_positions"] * 100
    energy = data.melt(id_vars=["label"], value_vars=["observed_kwh", "without_outliers_kwh"],
                       var_name="poblacion", value_name="kwh")
    energy["poblacion"] = energy["poblacion"].map({"observed_kwh": "Principal",
                                                  "without_outliers_kwh": "Sin atípicos"})
    data["percent"] = data["relative_difference"] * 100
    fig, (a, b, c) = plt.subplots(1, 3, figsize=(12, 7.6), layout="constrained", sharey=True,
                                  gridspec_kw={"width_ratios": [1.12, 1.26, 1]})
    _title(fig, "Frecuencia e influencia de los atípicos IQR",
           "La población principal incluye los atípicos. Frecuencia sobre lecturas evaluables.")
    bars(a, sides, "percent", "label", order=order, hue="lado", hue_order=["Inferiores", "Superiores"],
         palette=[BLUE, ORANGE])
    a.legend(title=None, fontsize=8, loc="upper right")
    a.set(xlabel="Lecturas por lado IQR (%)", ylabel="", xlim=(0, None))
    number_axis(a, "x", 1)
    bars(b, energy, "kwh", "label", order=order, hue="poblacion", hue_order=["Principal", "Sin atípicos"],
         palette=[INK, "#757575"])
    b.legend(title=None, fontsize=8, loc="upper right")
    b.set(xlabel="Energía observada (kWh)", ylabel="", xlim=(0, None))
    b.xaxis.set_major_locator(MaxNLocator(nbins=3))
    number_axis(b, "x")
    bars(c, data, "percent", "label", order=order, color=BLUE)
    c.set(xlabel="Diferencia absoluta / energía principal (%)", ylabel="", xlim=(0, None))
    number_axis(c, "x", 1)
    return fig


def temperature(d):
    data, coverage = d["temperature_january"], d["temperature_january_coverage"]
    fig, axes = plt.subplots(2, 2, figsize=(10, 7), layout="constrained", sharex=True)
    _title(fig, "Temperatura del aire y energía horaria · Enero de 2017",
           "Primer identificador por emplazamiento. Ejes verticales por panel; asociación nominal descriptiva.")
    for ax, row in zip(chain.from_iterable(axes), coverage.itertuples(), strict=True):
        pairs = data.loc[data["building_id"].eq(row.building_id) & data["weather_airTemperature_paired"].notna()]
        sns.scatterplot(data=pairs, x="weather_airTemperature_paired", y="eligible_kwh", ax=ax,
                        color=COLORS[row.site_id], s=15, alpha=.44, linewidth=0)
        ax.set(title=f"{row.site_id} · {row.building_id.split('_')[-1]}\n"
                     f"{es(row.valid_pairs)} parejas / {es(row.eligible_electrical)} lecturas · "
                     f"{es(row.paired_coverage * 100, 2)} %",
               xlabel="", ylabel="", ylim=(0, None))
        number_axis(ax)
        number_axis(ax, "x")
    fig.supylabel("Energía por intervalo horario (kWh)")
    fig.supxlabel("Temperatura del aire (°C) · escala vertical propia en cada panel", fontsize=10)
    return fig


def electrical_quality(d):
    monthly = _building_labels(d["building_month"])
    monthly["month"] = pd.to_datetime(monthly["period_start"])
    heat = monthly.pivot(index="label", columns="month", values="coverage") * 100
    daily = _building_labels(d["building_day_quality"])
    order = daily["label"].tolist()
    heat = heat.reindex(order)
    incomplete = daily.melt(id_vars="label", value_vars=list(STATUSES[1:]),
                            var_name="estado", value_name="días")
    incomplete["estado"] = incomplete["estado"].map(STATUS_LABELS)
    fig, (a, b) = plt.subplots(1, 2, figsize=(12.2, 7), layout="constrained",
                               gridspec_kw={"width_ratios": [1.55, 1]})
    _title(fig, "Cobertura eléctrica por edificio",
           f"Días completos {es(daily['complete'].sum())} de {es(daily['days'].sum())}; "
           f"por debajo del 95 % {es(daily['incomplete_below_reference'].sum() + daily['no_eligible'].sum())}.")
    sns.heatmap(heat, ax=a, cmap="cividis", vmin=95, vmax=100,
                cbar_kws={"label": "Cobertura mensual (%)", "ticks": [95, 96, 97, 98, 99, 100]},
                yticklabels=True, xticklabels=False)
    a.set_xticks([j + .5 for j in range(0, 24, 4)],
                 [f"{MONTHS[heat.columns[j].month - 1]} {str(heat.columns[j].year)[-2:]}" for j in range(0, 24, 4)])
    a.set(title="Meses · escala desde el umbral del 95 %", xlabel="", ylabel="")
    a.tick_params(axis="y", labelrotation=0)
    bars(b, incomplete, "días", "label", order=order, hue="estado",
         hue_order=[STATUS_LABELS[s] for s in STATUSES[1:]], palette=[BLUE, ORANGE, GRAY])
    b.legend(title=None, loc="lower right", fontsize=8)
    b.set(title="Desglose de los días incompletos", xlabel="Días nominales", ylabel="", xlim=(0, None))
    b.tick_params(axis="y", labelleft=False)
    number_axis(b, "x")
    return fig


def weather_quality(d):
    data = d["weather_study"].copy()
    data["label"] = data["variable"].map(WEATHER_LABELS)
    data["percent"] = data["paired_coverage"] * 100
    order = list(WEATHER_LABELS.values())
    first = data.iloc[0]
    fig, ax = plt.subplots(figsize=(10.2, 4.7), layout="constrained")
    _title(fig, "Disponibilidad meteorológica por variable",
           f"{es(first.eligible_electrical)} lecturas eléctricas elegibles · "
           f"{es(first.missing_association)} sin asociación · {es(first.rejected_association)} rechazadas por duplicidad")
    bars(ax, data, "percent", "label", order=order, color=BLUE)
    ax.set(xlabel="Parejas válidas / lecturas eléctricas elegibles", ylabel="", xlim=(0, 117))
    ax.set_xticks([0, 20, 40, 60, 80, 100])
    _pct(ax, "x")
    for i, label in enumerate(order):
        row = data.loc[data["label"].eq(label)].iloc[0]
        ax.annotate(f"{es(row['valid_pairs'])}  ({es(row['percent'], 2)} %)", (row["percent"], i),
                    xytext=(4, 0), textcoords="offset points", va="center", fontsize=8)
    return fig


def annual_buildings(d):
    data = _building_labels(d["building_year"])
    data["year"] = data["period_start"].str[:4]
    order = d["buildings"].sort_values("observed_kwh", ascending=False)["building_id"]
    labels = data.drop_duplicates("building_id").set_index("building_id").loc[order, "label"].tolist()
    fig, ax = plt.subplots(figsize=(10, 6.8), layout="constrained")
    _title(fig, "Energía anual observada por edificio",
           "Denominadores nominales por edificio de 8.784 h en 2016 y 8.760 h en 2017.")
    bars(ax, data, "observed_kwh", "label", order=labels, hue="year", hue_order=["2016", "2017"],
         palette=[BLUE, ORANGE])
    ax.legend(title="Año", loc="lower right")
    ax.set(xlabel="Energía observada (kWh)", ylabel="", xlim=(0, None))
    number_axis(ax, "x")
    return fig


RENDERERS = {
    "energia_mensual": monthly, "energia_diaria": daily, "perfiles_cohorte": cohort_profiles,
    "energia_intensidad_edificios": building_comparison, "sensibilidad_iqr": sensitivity,
    "temperatura_energia": temperature, "cobertura_electrica": electrical_quality,
    "cobertura_meteorologica": weather_quality, "energia_emplazamientos": site_energy,
    "perfiles_edificios": building_profiles, "energia_anual_edificios": annual_buildings,
}


def verify_export(path: Path):
    if path.suffix == ".png":
        with Image.open(path) as image:
            if min(image.size) < 1000 or min(image.info.get("dpi", (0, 0))) < 299.9:
                raise ValueError(f"PNG resolution differs for {path.name}")
            image.verify()
    elif path.suffix == ".svg":
        if ET.parse(path).getroot().tag != "{http://www.w3.org/2000/svg}svg":
            raise ValueError(f"Invalid SVG {path.name}")
    elif path.suffix == ".pdf":
        with path.open("rb") as stream:
            head = stream.read(5)
            stream.seek(-32, 2)
            if head != b"%PDF-" or not stream.read().rstrip().endswith(b"%%EOF"):
                raise ValueError(f"Invalid PDF {path.name}")


def render(datasets: Path, destination: Path) -> None:
    sns.set_theme(style="whitegrid", context="paper", font="DejaVu Sans",
                  rc={"axes.spines.top": False, "axes.spines.right": False, "axes.titlesize": 11,
                      "axes.labelsize": 10, "xtick.labelsize": 9, "ytick.labelsize": 9,
                      "figure.titlesize": 15, "grid.color": "#e6e9ed", "svg.hashsalt": "tfm-h08-v1"})
    matplotlib.rcParams["pdf.fonttype"] = 42
    data = {path.stem: pd.read_csv(path, float_precision="round_trip") for path in datasets.glob("*.csv")}
    portfolio = destination / "portafolio.pdf"
    with portfolio.open("xb") as stream, PdfPages(stream, metadata={"CreationDate": None}) as pdf:
        for name, function in RENDERERS.items():
            try:
                fig = function(data)
                settings = {"png": {"dpi": 300}, "svg": {"metadata": {"Date": None}},
                            "pdf": {"metadata": {"CreationDate": None}}}
                for extension, options in settings.items():
                    path = destination / f"{name}.{extension}"
                    with path.open("xb") as output:
                        fig.savefig(output, format=extension, **options)
                    verify_export(path)
                pdf.savefig(fig)
            finally:
                plt.close("all")
    verify_export(portfolio)
