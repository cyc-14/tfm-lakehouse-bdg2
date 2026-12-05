from itertools import product

import pandas as pd
import pytest
from matplotlib import pyplot as plt

from tfm_lakehouse.visualization.datasets import SITES
from tfm_lakehouse.visualization.figures import RENDERERS, WEATHER_LABELS, bars, line, render


def test_preaggregated_line_splits_at_null_and_preserves_values():
    fig, axis = plt.subplots()
    try:
        table = pd.DataFrame({"hour": [0, 1, 2, 3], "value": [1.0, None, 4.0, 0.0]})
        line(axis, table, "hour", "value")
        assert [curve.get_xdata().tolist() for curve in axis.lines] == [[0], [2, 3]]
        assert [curve.get_ydata().tolist() for curve in axis.lines] == [[1.0], [4.0, 0.0]]
        with pytest.raises(ValueError, match="Duplicated"):
            line(axis, pd.concat([table, table]), "hour", "value")
    finally:
        plt.close(fig)


def test_preaggregated_bars_preserve_order_and_magnitude():
    fig, axis = plt.subplots()
    try:
        table = pd.DataFrame({"label": ["B", "A"], "value": [4.25, 1.5]})
        bars(axis, table, "value", "label", order=["A", "B"], color="blue")
        assert [label.get_text() for label in axis.get_yticklabels()] == ["A", "B"]
        assert [bar.get_width() for bar in axis.patches] == [1.5, 4.25]
        with pytest.raises(ValueError, match="Duplicated"):
            bars(axis, pd.concat([table, table]), "value", "label", order=["A", "B"])
    finally:
        plt.close(fig)


def _synthetic_data():
    dates = pd.date_range("2016-01-01", "2017-12-01", freq="MS")
    labels = [(f"{site}_fixture_E{index}", site) for site, index in product(SITES, range(4))]
    buildings = pd.DataFrame([{
        "building_id": building, "site_id": site, "observed_kwh": i + 10, "coverage_status": "complete",
        "intensity_kwh_m2": i + 2, "relative_difference": .01, "lower_outliers": 1, "upper_outliers": 2,
        "iqr_evaluable_positions": 20, "without_outliers_kwh": i + 9,
    } for i, (building, site) in enumerate(labels)])
    profiles = pd.DataFrame(
        [("hour", hour, None, None, hour + 1) for hour in range(24)]
        + [("weekday", None, day, None, day + 1) for day in range(1, 8)]
        + [("month_of_year", None, None, month, 5) for month in range(1, 13)]
        + [("hour_weekday", hour, day, None, day + hour) for hour, day in product(range(24), range(1, 8))],
        columns=["profile", "hour", "iso_weekday", "month_of_year", "mean_hourly_kwh"],
    )
    sample = [(b, site) for b, site in labels if b.endswith("E0")]
    return {
        "cohort_month": pd.DataFrame({"period_start": dates, "observed_kwh": list(range(20, 44)),
                                      "coverage_status": ["complete"] * len(dates)}),
        "cohort_day": pd.DataFrame({
            "period_start": pd.date_range("2016-01-01", periods=5), "observed_kwh": [5, 10, 4, 3, 10],
            "coverage_status": ["complete", "complete", "incomplete_below_reference", "complete", "complete"],
            "coverage": [1, 1, .9, 1, 1],
        }),
        "cohort_profiles": profiles, "buildings": buildings,
        "sites": pd.DataFrame([{"site_id": site, "observed_kwh": i + 1, "coverage": .95,
                                "contributing_buildings": 4, "selected_buildings": 4}
                               for i, site in enumerate(SITES)]),
        "building_hours": pd.DataFrame(
            [(b, site, hour, hour + 1) for (b, site), hour in product(labels, range(24))],
            columns=["building_id", "site_id", "hour", "mean_hourly_kwh"],
        ),
        "temperature_january": pd.DataFrame(
            [(b, site, hour - 1, hour + 1) for (b, site), hour in product(sample, range(5))],
            columns=["building_id", "site_id", "weather_airTemperature_paired", "eligible_kwh"],
        ),
        "temperature_january_coverage": pd.DataFrame(
            [(b, site, 5, 5, 1) for b, site in sample],
            columns=["building_id", "site_id", "valid_pairs", "eligible_electrical", "paired_coverage"],
        ),
        "building_month": pd.DataFrame(
            [(b, site, month, .98) for (b, site), month in product(labels, dates)],
            columns=["building_id", "site_id", "period_start", "coverage"],
        ),
        "building_day_quality": pd.DataFrame(
            [(b, site, 30, 25, 2, 2, 1) for b, site in labels],
            columns=["building_id", "site_id", "days", "complete", "incomplete_at_reference",
                     "incomplete_below_reference", "no_eligible"],
        ),
        "weather_study": pd.DataFrame(
            [(name, 4, 20, 1, 1, .2) for name in WEATHER_LABELS],
            columns=["variable", "valid_pairs", "eligible_electrical",
                     "missing_association", "rejected_association", "paired_coverage"],
        ),
        "building_year": pd.DataFrame(
            [(b, site, f"{year}-01-01", year - 2000) for (b, site), year in product(labels, (2016, 2017))],
            columns=["building_id", "site_id", "period_start", "observed_kwh"],
        ),
    }


def test_every_building_profile_fits_the_selected_scale():
    data = _synthetic_data()
    hours = data["building_hours"]
    fox = hours["building_id"].eq("Fox_fixture_E0")
    hours.loc[fox, "building_id"] = "Fox_lodging_Wallace"
    hours.loc[fox, "mean_hourly_kwh"] *= 20
    fig = RENDERERS["perfiles_edificios"](data)
    try:
        for axis in fig.axes:
            plot = axis.lines[0]
            assert max(plot.get_ydata()) <= axis.get_ylim()[1]
        assert sum("escala propia" in axis.get_title() for axis in fig.axes) == 1
    finally:
        plt.close(fig)


def test_full_synthetic_portfolio_and_threshold(tmp_path):
    data = _synthetic_data()
    daily = RENDERERS["energia_diaria"](data)
    try:
        assert any(curve.get_label() == "Referencia eléctrica (95 %)" and
                   list(curve.get_ydata()) == [95, 95] for curve in daily.axes[1].lines)
    finally:
        plt.close(daily)
    datasets, output = tmp_path / "csv", tmp_path / "figures"
    datasets.mkdir()
    output.mkdir()
    for name, table in data.items():
        table.to_csv(datasets / f"{name}.csv", index=False)
    render(datasets, output)
    assert len(list(output.iterdir())) == 34
    assert (output / "portafolio.pdf").stat().st_size > 1000
    assert not plt.get_fignums()
    with pytest.raises(FileExistsError):
        render(datasets, output)


def test_annual_catalogue_declares_value_and_order_datasets():
    from tfm_lakehouse.visualization.report import catalogue

    extrema = {
        "minimum": {"observed_kwh": "1", "mean_hourly_kwh": "1", "intensity_kwh_m2": "1"},
        "maximum": {"observed_kwh": "2", "mean_hourly_kwh": "2", "intensity_kwh_m2": "2"},
    }
    summary = {
        "daily_extrema": extrema, "monthly_extrema": extrema,
        "profiles": {"hour": extrema}, "intensity_extrema": extrema,
        "cohort": {"outlier_positions": 0, "excluded_kwh": "0"},
        "daily_quality": {"complete": 1, "incomplete_below_reference": 0},
        "weather": [{"variable": name, "paired_coverage": 1}
                    for name in ("airTemperature", "precipDepth6HR")],
        "weather_selection": [{"valid_pairs": 1}],
    }
    assert catalogue(summary)["energia_anual_edificios"]["datasets"] == ["building_year", "buildings"]

    data = _synthetic_data()
    figure = RENDERERS["energia_anual_edificios"](data)
    try:
        labels = [label.get_text() for label in figure.axes[0].get_yticklabels()]
        expected = data["buildings"].sort_values("observed_kwh", ascending=False)
        assert labels == [f"{row.building_id.split('_')[-1]} · {row.site_id}"
                          for row in expected.itertuples()]
        widths = [bar.get_width() for bar in figure.axes[0].patches if bar.get_width()]
        assert sorted(widths) == sorted(data["building_year"]["observed_kwh"].tolist())
    finally:
        plt.close(figure)
