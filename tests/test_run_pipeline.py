"""End-to-end run against the committed sample CSVs."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from python.transforms.sales_transform import clean_sales_transactions
from run_pipeline import run

ROOT = Path(__file__).resolve().parents[1]
SAMPLE = ROOT / "data" / "sample"

OUTPUTS = (
    "silver_sales_transactions.csv",
    "monthly_revenue_summary.csv",
    "product_performance.csv",
    "sales_rep_leaderboard.csv",
    "customer_ltv.csv",
    "revenue_anomalies_ml.csv",
    "run_summary.json",
    "anomaly_alert_preview.html",
)


def test_sample_pipeline_writes_outputs(tmp_path):
    summary = run(sample_dir=SAMPLE, output_dir=tmp_path)
    raw = pd.read_csv(SAMPLE / "sales_transactions.csv")
    expected = clean_sales_transactions(raw)

    assert summary["silver_sales_rows"] == len(expected)
    assert summary["rows_dropped"] == len(raw) - len(expected)
    assert summary["rows_dropped"] > 0
    assert summary["anomaly_count"] >= 1

    for name in OUTPUTS:
        assert (tmp_path / name).stat().st_size > 0

    written = json.loads((tmp_path / "run_summary.json").read_text())
    assert written["anomaly_count"] == summary["anomaly_count"]

    anomalies = pd.read_csv(tmp_path / "revenue_anomalies_ml.csv")
    assert "North" in set(anomalies["region"])

    monthly = pd.read_csv(tmp_path / "monthly_revenue_summary.csv")
    silver = pd.read_csv(tmp_path / "silver_sales_transactions.csv")
    assert monthly["net_revenue"].sum() == pytest.approx(silver["net_revenue"].sum(), abs=0.05)

    ltv = pd.read_csv(tmp_path / "customer_ltv.csv")
    assert ltv["customer_id"].is_unique
    assert set(ltv["customer_id"]) == {f"C00{i}" for i in range(1, 7)}

    preview = (tmp_path / "anomaly_alert_preview.html").read_text()
    assert "North" in preview


def test_sample_pipeline_does_not_send_email(tmp_path, monkeypatch):
    monkeypatch.delenv("SEND_ALERTS", raising=False)
    sent = {}

    def _record(self, anomalies):
        sent["called"] = True

    monkeypatch.setattr("run_pipeline.SalesAlertSender.send_anomaly_alert", _record)
    run(sample_dir=SAMPLE, output_dir=tmp_path)
    assert "called" not in sent
