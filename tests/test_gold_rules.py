"""Gold SQL aggregates, RFM segments, and the 2 SD anomaly flag."""

import pandas as pd
import pytest

from data_quality.checks import (
    customer_ltv,
    flag_revenue_anomalies,
    monthly_revenue_summary,
    product_performance,
    revenue_is_anomaly,
    revenue_z_score,
    rfm_segment,
    sales_rep_leaderboard,
)


def test_rfm_segments_follow_the_sql_case_boundaries():
    assert rfm_segment(30, 5) == "Champions"
    assert rfm_segment(0, 5) == "Champions"
    assert rfm_segment(30, 4) == "Loyal"
    assert rfm_segment(31, 5) == "Loyal"
    assert rfm_segment(90, 3) == "Loyal"
    assert rfm_segment(90, 2) == "At Risk"
    assert rfm_segment(91, 10) == "At Risk"
    assert rfm_segment(180, 1) == "At Risk"
    assert rfm_segment(181, 10) == "Lost"


def test_customer_ltv_recency_frequency_and_inner_join():
    transactions = pd.DataFrame(
        [
            ("C1", "o1", "2024-06-01", 10),
            ("C1", "o2", "2024-06-10", 10),
            ("C1", "o3", "2024-06-15", 10),
            ("C1", "o4", "2024-06-20", 10),
            ("C1", "o5", "2024-06-28", 10),
            ("C2", "o6", "2024-04-01", 20),
            ("C2", "o7", "2024-05-01", 20),
            ("C2", "o8", "2024-05-01", 5),
            ("C3", "o9", "2024-02-01", 8),
            ("C4", "o10", "2023-01-01", 4),
            ("C5", "o11", "2024-06-30", 99),  # no matching customer
        ],
        columns=["customer_id", "order_id", "order_date", "net_revenue"],
    )
    customers = pd.DataFrame(
        [
            ("C1", "Ada", "ENTERPRISE", "US"),
            ("C2", "Ben", "SMB", "DE"),
            ("C3", "Cara", "SMB", "US"),
            ("C4", "Dan", "SMB", "FR"),
            ("C6", "Eve", "SMB", "US"),  # no transactions
        ],
        columns=["customer_id", "customer_name", "customer_segment", "country"],
    )

    result = customer_ltv(transactions, customers, as_of="2024-07-01")
    by_id = result.set_index("customer_id")

    assert list(result["customer_id"]) == ["C1", "C2", "C3", "C4"]
    assert by_id.loc["C1", "recency_days"] == 3
    assert by_id.loc["C1", "frequency"] == 5
    assert by_id.loc["C1", "monetary_value"] == 50.0
    assert by_id.loc["C1", "rfm_segment"] == "Champions"
    # Two orders share 2024-05-01, so frequency is 3 distinct orders, recency is 61 days.
    assert by_id.loc["C2", "frequency"] == 3
    assert by_id.loc["C2", "recency_days"] == 61
    assert by_id.loc["C2", "monetary_value"] == 45.0
    assert by_id.loc["C2", "rfm_segment"] == "Loyal"
    assert by_id.loc["C3", "recency_days"] == 151
    assert by_id.loc["C3", "rfm_segment"] == "At Risk"
    assert by_id.loc["C4", "rfm_segment"] == "Lost"


def test_null_order_date_falls_through_to_lost():
    transactions = pd.DataFrame(
        [("C1", "o1", None, 10)],
        columns=["customer_id", "order_id", "order_date", "net_revenue"],
    )
    customers = pd.DataFrame(
        [("C1", "Ada", "SMB", "US")],
        columns=["customer_id", "customer_name", "customer_segment", "country"],
    )
    result = customer_ltv(transactions, customers, as_of="2024-07-01")
    assert result.iloc[0]["recency_days"] is None
    assert result.iloc[0]["rfm_segment"] == "Lost"


def test_monthly_revenue_summary_counts_distinct_orders_and_customers():
    frame = pd.DataFrame(
        [
            (2024, 1, "East", "Web", "A", "C1", 20, 18, 2, 0.1),
            (2024, 1, "East", "Web", "A", "C1", 10, 7, 3, 0.3),  # same order id
            (2024, 1, "East", "Web", "B", "C2", 10, 10, 0, 0.0),
            (2024, 1, "West", "Store", "C", "C3", 40, 40, 0, 0.0),
        ],
        columns=[
            "order_year",
            "order_month",
            "region",
            "channel",
            "order_id",
            "customer_id",
            "gross_revenue",
            "net_revenue",
            "revenue_leakage",
            "discount_pct",
        ],
    )
    result = monthly_revenue_summary(frame)
    east = result[(result["region"] == "East")].iloc[0]
    assert east["total_orders"] == 2
    assert east["unique_customers"] == 2
    assert east["gross_revenue"] == 40.0
    assert east["net_revenue"] == 35.0
    assert east["revenue_leakage"] == 5.0
    assert east["avg_discount_pct"] == 13.33
    assert len(result) == 2


def test_product_performance_drops_unknown_products_and_averages_price():
    transactions = pd.DataFrame(
        [
            ("P1", 2024, 1, 2, 20, 0, 10),
            ("P1", 2024, 1, 4, 60, 0, 30),
            ("P9", 2024, 1, 1, 5, 0, 5),
        ],
        columns=[
            "product_id",
            "order_year",
            "order_quarter",
            "quantity",
            "net_revenue",
            "revenue_leakage",
            "unit_price",
        ],
    )
    products = pd.DataFrame(
        [("P1", "Widget", "HARDWARE")],
        columns=["product_id", "product_name", "category"],
    )
    result = product_performance(transactions, products)
    assert len(result) == 1
    row = result.iloc[0]
    assert row["product_name"] == "Widget"
    assert row["units_sold"] == 6
    assert row["net_revenue"] == 80.0
    assert row["avg_selling_price"] == 20.0


def test_sales_rep_rank_breaks_ties_the_way_rank_does_and_resets_each_quarter():
    frame = pd.DataFrame(
        [
            ("R1", 2024, 1, "a", 100, 0, 0.1),
            ("R2", 2024, 1, "b", 100, 0, 0.1),
            ("R3", 2024, 1, "c", 40, 0, 0.0),
            ("R3", 2024, 2, "d", 10, 1, 0.5),
            ("R1", 2024, 2, "e", 70, 0, 0.0),
        ],
        columns=[
            "sales_rep_id",
            "order_year",
            "order_quarter",
            "order_id",
            "net_revenue",
            "revenue_leakage",
            "discount_pct",
        ],
    )
    result = sales_rep_leaderboard(frame)
    q1 = result[result["order_quarter"] == 1].set_index("sales_rep_id")
    assert list(q1["revenue_rank"]) == [1, 1, 3]
    assert q1.loc["R1", "revenue_rank"] == 1
    assert q1.loc["R2", "revenue_rank"] == 1
    assert q1.loc["R3", "revenue_rank"] == 3
    q2 = result[result["order_quarter"] == 2].set_index("sales_rep_id")
    assert q2.loc["R1", "revenue_rank"] == 1
    assert q2.loc["R3", "revenue_rank"] == 2
    assert q2.loc["R3", "discount_leakage"] == 1.0
    assert q2.loc["R3", "avg_discount_pct"] == 50.0


def test_anomaly_predicate_is_strict_and_null_safe():
    assert revenue_is_anomaly(10, 6, 2) is False  # exactly 2 SD
    assert revenue_is_anomaly(10.01, 6, 2) is True
    assert revenue_is_anomaly(10, 10, 0) is False
    assert revenue_is_anomaly(11, 10, 0) is True
    assert revenue_is_anomaly(11, 10, None) is False
    assert revenue_z_score(11, 10, 0) is None
    assert revenue_z_score(11, 10, None) is None
    assert revenue_z_score(12, 10, 2) == 1.0
    assert revenue_z_score(2, 0, 3) == 0.67


def test_anomaly_window_flags_a_spike_only_after_enough_history():
    short = _daily("East", flat_days=4, spike=10000)
    long = _daily("West", flat_days=29, spike=10000)
    quiet = _daily("North", flat_days=10, spike=100)
    flagged = flag_revenue_anomalies(pd.concat([short, long, quiet], ignore_index=True))

    assert set(flagged["region"]) == {"West"}
    west = flagged.iloc[0]
    assert west["z_score"] > 2
    assert bool(west["is_anomaly"]) is True


def test_anomaly_flag_does_not_mix_regions():
    east = _daily("East", flat_days=29, spike=10000)
    west = _daily("West", flat_days=29, spike=100)
    flagged = flag_revenue_anomalies(pd.concat([east, west], ignore_index=True))
    assert list(flagged["region"]) == ["East"]


def test_gold_helpers_reject_missing_columns():
    with pytest.raises(ValueError, match="region"):
        monthly_revenue_summary(pd.DataFrame({"order_year": [2024]}))


def _daily(region: str, flat_days: int, spike: float) -> pd.DataFrame:
    days = flat_days + 1
    return pd.DataFrame(
        {
            "sale_date": pd.date_range("2024-01-01", periods=days, freq="D"),
            "region": region,
            "daily_revenue": [100.0] * flat_days + [spike],
        }
    )
