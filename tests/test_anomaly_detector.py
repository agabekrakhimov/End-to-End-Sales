"""Behaviour of the Python anomaly job, which is separate from the gold SQL flag."""

import pandas as pd

from anomaly_detection.anomaly_detector import AnomalyConfig, SalesAnomalyDetector


def _frame(revenues, region="East"):
    return pd.DataFrame(
        {
            "sale_date": pd.date_range("2024-01-01", periods=len(revenues), freq="D"),
            "region": region,
            "daily_revenue": revenues,
        }
    )


def test_short_history_skips_isolation_forest():
    detector = SalesAnomalyDetector(AnomalyConfig(z_score_threshold=100))
    result = detector.detect(_frame([100.0] * 9 + [10000.0]))
    assert len(result) == 10
    assert result["iso_anomaly"].eq(False).all()
    assert result["z_anomaly"].eq(False).all()
    assert result["is_anomaly"].eq(False).all()


def test_z_score_flags_a_spike_and_leaves_the_flat_days_alone():
    revenues = [100.0] * 29 + [10000.0]
    result = SalesAnomalyDetector().detect(_frame(revenues))
    spike = result.iloc[-1]
    assert bool(spike["z_anomaly"]) is True
    assert bool(spike["is_anomaly"]) is True
    # Day 20 is inside a flat window, so the rolling std is 0 and the z-score is null.
    assert bool(result.iloc[19]["z_anomaly"]) is False
    assert pd.isna(result.iloc[19]["z_score"])


def test_rolling_stats_stay_inside_the_region():
    east = _frame([100.0] * 29 + [10000.0], region="East")
    west = _frame([50.0] * 30, region="West")
    result = SalesAnomalyDetector().detect(pd.concat([east, west], ignore_index=True))
    west_rows = result[result["region"] == "West"]
    assert west_rows["z_anomaly"].eq(False).all()
    assert result.loc[result["region"] == "East", "z_anomaly"].iloc[-1]


def test_summary_uses_flagged_revenue():
    result = SalesAnomalyDetector().detect(_frame([100.0] * 29 + [10000.0]))
    summary = SalesAnomalyDetector().summary(result)
    flagged = result[result["is_anomaly"]]
    assert summary["total_rows"] == 30
    assert summary["anomaly_count"] == len(flagged)
    assert summary["anomaly_count"] >= 1
    assert summary["anomaly_rate_pct"] == round(len(flagged) / 30 * 100, 2)
    assert summary["revenue_at_risk"] == round(flagged["daily_revenue"].sum(), 2)
    assert summary["regions_affected"] == flagged["region"].nunique()
