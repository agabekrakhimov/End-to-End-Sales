"""Run the sales pipeline locally on data/sample.

Reads the sample CSVs, applies the silver and gold rules, then scores daily
revenue with the anomaly detector. Writes tables and an HTML alert preview
under output/. Email is sent only when SEND_ALERTS=1.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv

from python.alerts.email_alerts import SalesAlertSender, render_anomaly_html
from python.anomaly_detection.anomaly_detector import SalesAnomalyDetector
from python.transforms.sales_transform import (
    clean_customers,
    clean_products,
    clean_sales_transactions,
    customer_ltv,
    daily_revenue_by_region,
    monthly_revenue_summary,
    product_performance,
    sales_rep_leaderboard,
)

ROOT = Path(__file__).resolve().parent


def run(
    sample_dir: str | Path | None = None,
    output_dir: str | Path | None = None,
) -> dict:
    load_dotenv(ROOT / ".env")
    sample_dir = Path(sample_dir) if sample_dir else ROOT / "data" / "sample"
    output_dir = Path(output_dir) if output_dir else ROOT / "output"
    output_dir.mkdir(parents=True, exist_ok=True)

    sales_path = sample_dir / "sales_transactions.csv"
    if not sales_path.exists():
        raise FileNotFoundError(f"Sample sales file not found: {sales_path}")

    raw_sales = pd.read_csv(sales_path)
    raw_customers = pd.read_csv(sample_dir / "customers.csv")
    raw_products = pd.read_csv(sample_dir / "products.csv")

    sales = clean_sales_transactions(raw_sales)
    customers = clean_customers(raw_customers)
    products = clean_products(raw_products)

    monthly = monthly_revenue_summary(sales)
    performance = product_performance(sales, products)
    leaderboard = sales_rep_leaderboard(sales)
    ltv = customer_ltv(sales, customers)
    daily = daily_revenue_by_region(sales)

    detector = SalesAnomalyDetector()
    scored = detector.detect(daily)
    detection = detector.summary(scored)
    anomalies = scored.loc[scored["is_anomaly"]].copy()

    sales.to_csv(output_dir / "silver_sales_transactions.csv", index=False)
    monthly.to_csv(output_dir / "monthly_revenue_summary.csv", index=False)
    performance.to_csv(output_dir / "product_performance.csv", index=False)
    leaderboard.to_csv(output_dir / "sales_rep_leaderboard.csv", index=False)
    ltv.to_csv(output_dir / "customer_ltv.csv", index=False)
    anomalies.to_csv(output_dir / "revenue_anomalies_ml.csv", index=False)

    preview = render_anomaly_html(anomalies)
    if not preview:
        preview = "<p>No sales anomalies in this run.</p>\n"
    (output_dir / "anomaly_alert_preview.html").write_text(preview)

    summary = {
        "raw_sales_rows": int(len(raw_sales)),
        "silver_sales_rows": int(len(sales)),
        "rows_dropped": int(len(raw_sales) - len(sales)),
        "customers": int(len(customers)),
        "products": int(len(products)),
        "output_dir": str(output_dir),
        **detection,
    }
    (output_dir / "run_summary.json").write_text(json.dumps(summary, indent=2) + "\n")

    if os.getenv("SEND_ALERTS") == "1" and not anomalies.empty:
        SalesAlertSender().send_anomaly_alert(anomalies)

    return summary


def main() -> None:
    summary = run()
    print("Local sales pipeline finished")
    print(f"  input rows:      {summary['raw_sales_rows']}")
    print(f"  silver rows:     {summary['silver_sales_rows']}")
    print(f"  rows dropped:    {summary['rows_dropped']}")
    print(f"  anomalies:       {summary['anomaly_count']} ({summary['anomaly_rate_pct']}%)")
    print(f"  revenue at risk: {summary['revenue_at_risk']}")
    print(f"  output:          {summary['output_dir']}")


if __name__ == "__main__":
    main()
