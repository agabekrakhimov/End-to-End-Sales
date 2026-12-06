"""Core silver and gold rules."""

from __future__ import annotations

import pandas as pd
import pytest

from python.transforms.sales_transform import (
    clean_customers,
    clean_products,
    clean_sales_transactions,
    customer_ltv,
    monthly_revenue_summary,
    product_performance,
    sales_rep_leaderboard,
)


def _row(**overrides) -> dict:
    base = {
        "order_id": "ORD1",
        "customer_id": "C1",
        "product_id": "P1",
        "region": "North",
        "sales_rep_id": "SR1",
        "order_date": "2024-03-15",
        "quantity": 4,
        "unit_price": 25.0,
        "discount_pct": 0.1,
        "channel": "Online",
        "product_category": "Hardware",
    }
    base.update(overrides)
    return base


def test_revenue_and_date_parts():
    out = clean_sales_transactions(pd.DataFrame([_row()]))
    row = out.iloc[0]
    assert row["gross_revenue"] == 100.0
    assert row["net_revenue"] == 90.0
    assert row["revenue_leakage"] == 10.0
    assert row["order_year"] == 2024
    assert row["order_month"] == 3
    assert row["order_quarter"] == 1
    assert row["order_week"] == 11


def test_drops_invalid_orders_and_keeps_out_of_range_discount():
    frame = pd.DataFrame(
        [
            _row(order_id="OK"),
            _row(order_id=None),
            _row(order_id="NOCUST", customer_id=None),
            _row(order_id="ZEROQTY", quantity=0),
            _row(order_id="NEGQTY", quantity=-2),
            _row(order_id="ZEROPRICE", unit_price=0),
            _row(order_id="NEGPRICE", unit_price=-5),
            _row(order_id="DISC", discount_pct=1.5),
        ]
    )
    out = clean_sales_transactions(frame)
    assert set(out["order_id"]) == {"OK", "DISC"}
    disc = out.loc[out["order_id"] == "DISC"].iloc[0]
    assert disc["gross_revenue"] == 100.0
    assert disc["net_revenue"] == -50.0
    assert disc["revenue_leakage"] == 150.0


def test_blank_ids_are_dropped():
    frame = pd.DataFrame(
        [
            _row(order_id="  "),
            _row(order_id="OK", customer_id=""),
            _row(order_id="KEEP", customer_id=" C9 "),
        ]
    )
    out = clean_sales_transactions(frame)
    assert list(out["order_id"]) == ["KEEP"]
    assert out.iloc[0]["customer_id"] == "C9"


def test_all_invalid_rows_yield_empty_frame():
    out = clean_sales_transactions(pd.DataFrame([_row(order_id=None), _row(quantity=0)]))
    assert out.empty
    assert "net_revenue" in out.columns
    assert monthly_revenue_summary(out).empty


def test_customers_deduped_and_normalised():
    raw = pd.DataFrame(
        [
            {
                "customer_id": "C1",
                "customer_name": "Ada",
                "customer_segment": " enterprise ",
                "country": "us",
            },
            {
                "customer_id": "C1",
                "customer_name": "Other",
                "customer_segment": "smb",
                "country": "ca",
            },
            {
                "customer_id": "  ",
                "customer_name": "Blank",
                "customer_segment": "smb",
                "country": "uk",
            },
        ]
    )
    out = clean_customers(raw)
    assert len(out) == 1
    assert out.iloc[0]["customer_name"] == "Ada"
    assert out.iloc[0]["customer_segment"] == "ENTERPRISE"
    assert out.iloc[0]["country"] == "US"


def test_products_deduped_and_category_normalised():
    raw = pd.DataFrame(
        [
            {"product_id": "P1", "product_name": "Sensor", "category": " hardware "},
            {"product_id": "P1", "product_name": "Other", "category": "software"},
        ]
    )
    out = clean_products(raw)
    assert len(out) == 1
    assert out.iloc[0]["product_name"] == "Sensor"
    assert out.iloc[0]["category"] == "HARDWARE"


def test_monthly_revenue_summary():
    sales = clean_sales_transactions(
        pd.DataFrame(
            [
                _row(
                    order_id="A",
                    customer_id="C1",
                    quantity=2,
                    unit_price=50,
                    discount_pct=0.1,
                ),
                _row(
                    order_id="B",
                    customer_id="C2",
                    quantity=1,
                    unit_price=100,
                    discount_pct=0.0,
                ),
            ]
        )
    )
    summary = monthly_revenue_summary(sales)
    assert len(summary) == 1
    row = summary.iloc[0]
    assert row["total_orders"] == 2
    assert row["unique_customers"] == 2
    assert row["gross_revenue"] == 200.0
    assert row["net_revenue"] == 190.0
    assert row["revenue_leakage"] == 10.0
    assert row["avg_discount_pct"] == 5.0
    assert row["order_year"] == 2024
    assert row["order_month"] == 3


def test_product_performance_inner_join():
    sales = clean_sales_transactions(
        pd.DataFrame(
            [
                _row(order_id="A", product_id="P1", quantity=2, unit_price=10, discount_pct=0),
                _row(order_id="B", product_id="P9", quantity=1, unit_price=10, discount_pct=0),
            ]
        )
    )
    products = clean_products(
        pd.DataFrame(
            [{"product_id": "P1", "product_name": "Sensor", "category": " hardware "}]
        )
    )
    performance = product_performance(sales, products)
    assert len(performance) == 1
    row = performance.iloc[0]
    assert row["product_name"] == "Sensor"
    assert row["category"] == "HARDWARE"
    assert row["units_sold"] == 2
    assert row["net_revenue"] == 20.0
    assert row["order_quarter"] == 1


def test_leaderboard_rank_breaks_ties_like_sql_rank():
    sales = clean_sales_transactions(
        pd.DataFrame(
            [
                _row(
                    order_id="A",
                    sales_rep_id="A",
                    order_date="2024-01-02",
                    quantity=1,
                    unit_price=100,
                    discount_pct=0,
                ),
                _row(
                    order_id="B",
                    sales_rep_id="B",
                    order_date="2024-01-03",
                    quantity=1,
                    unit_price=100,
                    discount_pct=0,
                ),
                _row(
                    order_id="C",
                    sales_rep_id="C",
                    order_date="2024-01-04",
                    quantity=1,
                    unit_price=40,
                    discount_pct=0,
                ),
                _row(
                    order_id="D",
                    sales_rep_id="A",
                    order_date="2024-04-01",
                    quantity=1,
                    unit_price=10,
                    discount_pct=0,
                ),
            ]
        )
    )
    board = sales_rep_leaderboard(sales)
    q1 = board[board["order_quarter"] == 1]
    ranks = dict(zip(q1["sales_rep_id"], q1["revenue_rank"], strict=True))
    assert ranks == {"A": 1, "B": 1, "C": 3}
    q2 = board[board["order_quarter"] == 2]
    assert list(q2["sales_rep_id"]) == ["A"]
    assert int(q2.iloc[0]["revenue_rank"]) == 1


@pytest.mark.parametrize(
    ("days_ago", "orders", "expected"),
    [
        (10, 5, "Champions"),
        (30, 5, "Champions"),
        (31, 5, "Loyal"),
        (90, 3, "Loyal"),
        (91, 10, "At Risk"),
        (180, 1, "At Risk"),
        (181, 4, "Lost"),
    ],
)
def test_rfm_segments(days_ago, orders, expected):
    as_of = pd.Timestamp("2024-06-30")
    order_day = (as_of - pd.Timedelta(days=days_ago)).strftime("%Y-%m-%d")
    sales = clean_sales_transactions(
        pd.DataFrame(
            [
                _row(
                    order_id=f"O{i}",
                    customer_id="C1",
                    order_date=order_day,
                    quantity=1,
                    unit_price=10,
                    discount_pct=0,
                )
                for i in range(orders)
            ]
        )
    )
    customers = clean_customers(
        pd.DataFrame(
            [
                {
                    "customer_id": "C1",
                    "customer_name": "Ada",
                    "customer_segment": "smb",
                    "country": "us",
                }
            ]
        )
    )
    out = customer_ltv(sales, customers, as_of=as_of)
    assert out.iloc[0]["rfm_segment"] == expected
    assert out.iloc[0]["frequency"] == orders
    assert out.iloc[0]["recency_days"] == days_ago
    assert out.iloc[0]["customer_segment"] == "SMB"


def test_ltv_drops_unknown_customer():
    sales = clean_sales_transactions(pd.DataFrame([_row(customer_id="C404")]))
    customers = clean_customers(
        pd.DataFrame(
            [
                {
                    "customer_id": "C1",
                    "customer_name": "Ada",
                    "customer_segment": "smb",
                    "country": "us",
                }
            ]
        )
    )
    assert customer_ltv(sales, customers).empty
