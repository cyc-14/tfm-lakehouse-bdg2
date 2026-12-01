from decimal import Decimal
from types import SimpleNamespace

import pytest

from tfm_lakehouse.resource_supervisor import SupervisorError
from tfm_lakehouse.visualization import boundary, datasets


def test_weighted_profile_and_decimal_bounded_rows(spark):
    frame = spark.createDataFrame(
        [("hour", 0, None, None, Decimal("10.000000000000000001"), 1, 2),
         ("hour", 0, None, None, Decimal("18"), 9, 12),
         ("hour", 1, None, None, None, 0, 2)],
        "profile string, hour int, iso_weekday int, month_of_year int, "
        "observed_kwh decimal(38,18), eligible_positions long, expected_positions long",
    )
    result = datasets.bounded(datasets.weighted_profiles(frame), ("profile", "hour"), 2)
    assert result.iloc[0]["mean_hourly_kwh"] == pytest.approx(2.8)
    assert result.iloc[0]["observed_kwh"] == Decimal("28.000000000000000001")
    assert result.iloc[0]["eligible_positions"] == 10 and result.iloc[0]["expected_positions"] == 14
    assert result.iloc[1]["observed_kwh"] is None
    with pytest.raises(ValueError, match="Unexpected plotting grain"):
        datasets.bounded(frame, ("profile", "hour"), 3)
    with pytest.raises(ValueError, match="Unexpected plotting grain"):
        datasets.bounded(frame, ("profile", "hour"), 1)


def test_real_config_is_not_an_h08_grant(monkeypatch):
    monkeypatch.setenv("TFM_REAL_CONFIG", "/example/h08-execution.json")
    with pytest.raises(SupervisorError, match="Explicit H08 activation"):
        boundary.configure(None, None, "h08-example", SimpleNamespace(approval_sha256="a" * 64), None)
