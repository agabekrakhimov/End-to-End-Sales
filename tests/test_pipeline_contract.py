"""Keep the local checks aligned with the notebook and the gold SQL."""

from pathlib import Path

from data_quality.checks import (
    ANOMALY_STD_MULTIPLIER,
    ANOMALY_WINDOW_ROWS,
    AT_RISK_MAX_RECENCY_DAYS,
    CHAMPION_MAX_RECENCY_DAYS,
    CHAMPION_MIN_FREQUENCY,
    DISCOUNT_MAX,
    DISCOUNT_MIN,
    LOYAL_MAX_RECENCY_DAYS,
    LOYAL_MIN_FREQUENCY,
)

ROOT = Path(__file__).resolve().parents[1]


def test_silver_notebook_still_declares_the_same_expectations():
    text = (ROOT / "databricks" / "silver" / "02_clean_transform.py").read_text()
    assert text.count("@dlt.expect_or_drop") == 4
    assert text.count("@dlt.expect(") == 1
    assert "order_id IS NOT NULL" in text
    assert "customer_id IS NOT NULL" in text
    assert "quantity > 0" in text
    assert "unit_price > 0" in text
    assert f"discount_pct BETWEEN {DISCOUNT_MIN} AND {DISCOUNT_MAX}" in text
    assert 'F.col("quantity") * F.col("unit_price")' in text
    assert 'F.col("gross_revenue") * (1 - F.col("discount_pct"))' in text
    assert 'F.col("gross_revenue") - F.col("net_revenue")' in text


def test_gold_sql_still_uses_the_same_rfm_and_anomaly_thresholds():
    sql = (ROOT / "databricks" / "gold" / "03_gold_aggregations.sql").read_text()
    assert f"recency_days <= {CHAMPION_MAX_RECENCY_DAYS}" in sql
    assert f"frequency >= {CHAMPION_MIN_FREQUENCY}" in sql
    assert f"recency_days <= {LOYAL_MAX_RECENCY_DAYS}" in sql
    assert f"frequency >= {LOYAL_MIN_FREQUENCY}" in sql
    assert f"recency_days <= {AT_RISK_MAX_RECENCY_DAYS}" in sql
    assert "THEN 'Champions'" in sql
    assert "THEN 'Loyal'" in sql
    assert "THEN 'At Risk'" in sql
    assert "ELSE 'Lost'" in sql
    assert f"ROWS BETWEEN {ANOMALY_WINDOW_ROWS - 1} PRECEDING AND CURRENT ROW" in sql
    assert f"> ({ANOMALY_STD_MULTIPLIER} * rolling_std)" in sql
    assert "NULLIF(rolling_std, 0)" in sql


def test_ml_detector_threshold_stays_stricter_than_the_sql_flag():
    text = (ROOT / "python" / "anomaly_detection" / "anomaly_detector.py").read_text()
    assert "z_score_threshold: float = 2.5" in text
    assert ANOMALY_STD_MULTIPLIER == 2
