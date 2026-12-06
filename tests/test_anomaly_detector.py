"""Anomaly detector and the HTML alert built from its output."""

from __future__ import annotations

import pandas as pd

from python.alerts.email_alerts import render_anomaly_html
from python.anomaly_detection.anomaly_detector import SalesAnomalyDetector


def _daily(periods: int, revenue: float, region: str = "North") -> pd.DataFrame:
    return pd.DataFrame(
        {
            "sale_date": pd.date_range("2024-01-01", periods=periods, freq="D"),
            "region": region,
            "daily_revenue": [revenue] * periods,
        }
    )


def test_spike_exceeds_z_threshold():
    frame = _daily(40, 10000.0)
    frame.loc[35, "daily_revenue"] = 80000.0
    out = SalesAnomalyDetector().detect(frame)
    spike = out.loc[out["sale_date"] == frame.loc[35, "sale_date"]].iloc[0]
    assert bool(spike["z_anomaly"]) is True
    assert bool(spike["is_anomaly"]) is True
    assert abs(spike["z_score"]) > 2.5
    assert out["iso_anomaly"].dtype == bool
    assert out["is_anomaly"].isna().sum() == 0
    assert len(out) == len(frame)


def test_short_series_skips_isolation_forest():
    out = SalesAnomalyDetector().detect(_daily(10, 1000.0))
    assert (~out["iso_anomaly"]).all()
    assert out["iso_anomaly"].dtype == bool
    assert "is_anomaly" in out.columns


def test_rolling_mean_is_per_region():
    north = _daily(15, 1000.0, region="North")
    south = _daily(15, 5000.0, region="South")
    frame = pd.concat([north, south], ignore_index=True)
    out = SalesAnomalyDetector().detect(frame)
    north_mean = out.loc[out["region"] == "North", "rolling_mean"].dropna()
    south_mean = out.loc[out["region"] == "South", "rolling_mean"].dropna()
    assert north_mean.eq(1000).all()
    assert south_mean.eq(5000).all()


def test_summary_uses_plain_numbers():
    frame = _daily(40, 10000.0)
    frame.loc[35, "daily_revenue"] = 80000.0
    detector = SalesAnomalyDetector()
    out = detector.detect(frame)
    summary = detector.summary(out)
    assert set(summary) == {
        "total_rows",
        "anomaly_count",
        "anomaly_rate_pct",
        "revenue_at_risk",
        "regions_affected",
    }
    assert isinstance(summary["total_rows"], int)
    assert isinstance(summary["anomaly_count"], int)
    assert isinstance(summary["anomaly_rate_pct"], float)
    assert isinstance(summary["revenue_at_risk"], float)
    assert isinstance(summary["regions_affected"], int)
    assert summary["anomaly_count"] >= 1
    assert summary["regions_affected"] == 1


def test_render_anomaly_html_includes_the_spike():
    html = render_anomaly_html(
        pd.DataFrame(
            [
                {
                    "region": "North",
                    "sale_date": "2024-02-15",
                    "daily_revenue": 80000.0,
                    "rolling_mean": 10000.0,
                    "z_score": 5.2,
                }
            ]
        )
    )
    assert "North" in html
    assert "2024-02-15" in html
    assert "$80,000" in html
    assert "Revenue at risk: $80,000" in html


def test_render_empty_anomalies():
    empty = pd.DataFrame(
        columns=["region", "sale_date", "daily_revenue", "rolling_mean", "z_score"]
    )
    assert render_anomaly_html(empty) == ""
