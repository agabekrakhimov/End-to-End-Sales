"""Silver and gold sales rules, in pandas.

Mirrors ``databricks/silver/02_clean_transform.py`` and
``databricks/gold/03_gold_aggregations.sql`` so the same checks can run
locally on sample CSVs.

Rows missing an order id or customer id, or with a quantity or unit price
that is not positive, are removed. A discount outside 0..1 is kept: the
Delta Live Tables pipeline records that check and does not drop the row.
Customer and product duplicates keep the first row so a local run is
repeatable (Spark ``dropDuplicates`` does not promise which copy survives).
"""

from __future__ import annotations

import numpy as np
import pandas as pd

_SALES_REQUIRED = (
    "order_id",
    "customer_id",
    "quantity",
    "unit_price",
    "discount_pct",
    "order_date",
)

_MONTHLY_COLUMNS = (
    "order_year",
    "order_month",
    "region",
    "channel",
    "total_orders",
    "unique_customers",
    "gross_revenue",
    "net_revenue",
    "revenue_leakage",
    "avg_discount_pct",
)

_PRODUCT_COLUMNS = (
    "product_id",
    "product_name",
    "category",
    "order_year",
    "order_quarter",
    "units_sold",
    "net_revenue",
    "revenue_leakage",
    "avg_selling_price",
)

_LEADERBOARD_COLUMNS = (
    "sales_rep_id",
    "order_year",
    "order_quarter",
    "orders_closed",
    "net_revenue",
    "discount_leakage",
    "avg_discount_pct",
    "revenue_rank",
)

_LTV_COLUMNS = (
    "customer_id",
    "customer_name",
    "customer_segment",
    "country",
    "recency_days",
    "frequency",
    "monetary_value",
    "rfm_segment",
)

_DAILY_COLUMNS = ("sale_date", "region", "daily_revenue")


def _require(df: pd.DataFrame, columns: tuple[str, ...], label: str) -> None:
    missing = [column for column in columns if column not in df.columns]
    if missing:
        raise ValueError(f"{label} missing columns: {', '.join(missing)}")


def _clean_id(series: pd.Series) -> pd.Series:
    return series.astype("string").str.strip()


def clean_sales_transactions(df: pd.DataFrame) -> pd.DataFrame:
    """Apply silver keep/drop rules and add revenue and order-date columns."""
    _require(df, _SALES_REQUIRED, "sales transactions")

    out = df.copy()
    out["order_id"] = _clean_id(out["order_id"])
    out["customer_id"] = _clean_id(out["customer_id"])
    out["quantity"] = pd.to_numeric(out["quantity"], errors="coerce")
    out["unit_price"] = pd.to_numeric(out["unit_price"], errors="coerce")
    out["discount_pct"] = pd.to_numeric(out["discount_pct"], errors="coerce")
    out["order_date"] = pd.to_datetime(out["order_date"], errors="coerce")

    keep = (
        out["order_id"].notna()
        & out["order_id"].ne("")
        & out["customer_id"].notna()
        & out["customer_id"].ne("")
        & out["quantity"].gt(0)
        & out["unit_price"].gt(0)
    )
    out = out.loc[keep].copy()

    out["gross_revenue"] = (out["quantity"] * out["unit_price"]).round(2)
    out["net_revenue"] = (out["gross_revenue"] * (1 - out["discount_pct"])).round(2)
    out["revenue_leakage"] = (out["gross_revenue"] - out["net_revenue"]).round(2)
    out["order_year"] = out["order_date"].dt.year.astype("Int64")
    out["order_month"] = out["order_date"].dt.month.astype("Int64")
    out["order_quarter"] = out["order_date"].dt.quarter.astype("Int64")
    out["order_week"] = out["order_date"].dt.isocalendar().week.astype("Int64")
    return out.reset_index(drop=True)


def clean_customers(df: pd.DataFrame) -> pd.DataFrame:
    """Drop duplicate customers and standardise segment and country."""
    _require(df, ("customer_id", "customer_segment", "country"), "customers")
    out = df.copy()
    out["customer_id"] = _clean_id(out["customer_id"])
    out = out.loc[out["customer_id"].notna() & out["customer_id"].ne("")].copy()
    out = out.drop_duplicates(subset=["customer_id"], keep="first")
    out["customer_segment"] = out["customer_segment"].astype("string").str.strip().str.upper()
    out["country"] = out["country"].astype("string").str.strip().str.upper()
    return out.reset_index(drop=True)


def clean_products(df: pd.DataFrame) -> pd.DataFrame:
    """Drop duplicate products and standardise category."""
    _require(df, ("product_id", "product_name", "category"), "products")
    out = df.copy()
    out["product_id"] = _clean_id(out["product_id"])
    out = out.loc[out["product_id"].notna() & out["product_id"].ne("")].copy()
    out = out.drop_duplicates(subset=["product_id"], keep="first")
    out["category"] = out["category"].astype("string").str.strip().str.upper()
    return out.reset_index(drop=True)


def monthly_revenue_summary(sales: pd.DataFrame) -> pd.DataFrame:
    """Monthly revenue, leakage, and average discount by region and channel."""
    if sales.empty:
        return pd.DataFrame(columns=list(_MONTHLY_COLUMNS))

    grouped = (
        sales.groupby(
            ["order_year", "order_month", "region", "channel"],
            dropna=False,
        )
        .agg(
            total_orders=("order_id", "nunique"),
            unique_customers=("customer_id", "nunique"),
            gross_revenue=("gross_revenue", "sum"),
            net_revenue=("net_revenue", "sum"),
            revenue_leakage=("revenue_leakage", "sum"),
            avg_discount_pct=("discount_pct", "mean"),
        )
        .reset_index()
    )
    for column in ("gross_revenue", "net_revenue", "revenue_leakage"):
        grouped[column] = grouped[column].round(2)
    grouped["avg_discount_pct"] = (grouped["avg_discount_pct"] * 100).round(2)
    return grouped.sort_values(
        ["order_year", "order_month", "region", "channel"]
    ).reset_index(drop=True)


def product_performance(sales: pd.DataFrame, products: pd.DataFrame) -> pd.DataFrame:
    """Units and revenue by product and quarter. Unknown products are dropped."""
    if sales.empty or products.empty:
        return pd.DataFrame(columns=list(_PRODUCT_COLUMNS))

    merged = sales.merge(
        products[["product_id", "product_name", "category"]],
        on="product_id",
        how="inner",
    )
    if merged.empty:
        return pd.DataFrame(columns=list(_PRODUCT_COLUMNS))

    grouped = (
        merged.groupby(
            ["product_id", "product_name", "category", "order_year", "order_quarter"],
            dropna=False,
        )
        .agg(
            units_sold=("quantity", "sum"),
            net_revenue=("net_revenue", "sum"),
            revenue_leakage=("revenue_leakage", "sum"),
            avg_selling_price=("unit_price", "mean"),
        )
        .reset_index()
    )
    grouped["units_sold"] = grouped["units_sold"].round().astype("int64")
    for column in ("net_revenue", "revenue_leakage", "avg_selling_price"):
        grouped[column] = grouped[column].round(2)
    return grouped.sort_values(
        ["order_year", "order_quarter", "category", "product_id"]
    ).reset_index(drop=True)


def sales_rep_leaderboard(sales: pd.DataFrame) -> pd.DataFrame:
    """Per-rep revenue rank within each year and quarter (ties share the lower rank)."""
    if sales.empty:
        return pd.DataFrame(columns=list(_LEADERBOARD_COLUMNS))

    grouped = (
        sales.groupby(["sales_rep_id", "order_year", "order_quarter"], dropna=False)
        .agg(
            orders_closed=("order_id", "nunique"),
            net_revenue=("net_revenue", "sum"),
            discount_leakage=("revenue_leakage", "sum"),
            avg_discount_pct=("discount_pct", "mean"),
        )
        .reset_index()
    )
    grouped["net_revenue"] = grouped["net_revenue"].round(2)
    grouped["discount_leakage"] = grouped["discount_leakage"].round(2)
    grouped["avg_discount_pct"] = (grouped["avg_discount_pct"] * 100).round(2)
    grouped["revenue_rank"] = (
        grouped.groupby(["order_year", "order_quarter"], dropna=False)["net_revenue"]
        .rank(method="min", ascending=False)
        .astype("int64")
    )
    return grouped.sort_values(
        ["order_year", "order_quarter", "revenue_rank", "sales_rep_id"]
    ).reset_index(drop=True)


def _rfm_segment(recency_days: pd.Series, frequency: pd.Series) -> pd.Series:
    return pd.Series(
        np.select(
            [
                (recency_days <= 30) & (frequency >= 5),
                (recency_days <= 90) & (frequency >= 3),
                recency_days <= 180,
            ],
            ["Champions", "Loyal", "At Risk"],
            default="Lost",
        ),
        index=recency_days.index,
    )


def customer_ltv(
    sales: pd.DataFrame,
    customers: pd.DataFrame,
    as_of: pd.Timestamp | None = None,
) -> pd.DataFrame:
    """Lifetime value and RFM segment per customer.

    ``as_of`` defaults to the latest order date in ``sales`` so a fixed
    sample file does not age into the Lost segment as the calendar moves.
    The Databricks job uses ``CURRENT_DATE()`` instead.
    """
    if sales.empty or customers.empty:
        return pd.DataFrame(columns=list(_LTV_COLUMNS))

    dated = sales.dropna(subset=["order_date"])
    if dated.empty:
        return pd.DataFrame(columns=list(_LTV_COLUMNS))

    as_of_day = pd.Timestamp(as_of).normalize() if as_of is not None else dated["order_date"].max()
    as_of_day = pd.Timestamp(as_of_day).normalize()

    grouped = dated.groupby("customer_id", dropna=False).agg(
        recency_date=("order_date", "max"),
        frequency=("order_id", "nunique"),
        monetary_value=("net_revenue", "sum"),
    )
    grouped["recency_days"] = (as_of_day - grouped["recency_date"].dt.normalize()).dt.days
    grouped["monetary_value"] = grouped["monetary_value"].round(2)
    grouped["rfm_segment"] = _rfm_segment(grouped["recency_days"], grouped["frequency"])
    grouped = grouped.reset_index()

    merged = grouped.merge(
        customers[["customer_id", "customer_name", "customer_segment", "country"]],
        on="customer_id",
        how="inner",
    )
    if merged.empty:
        return pd.DataFrame(columns=list(_LTV_COLUMNS))

    return merged.loc[:, list(_LTV_COLUMNS)].sort_values("customer_id").reset_index(drop=True)


def daily_revenue_by_region(sales: pd.DataFrame) -> pd.DataFrame:
    """One net-revenue row per sale date and region, for anomaly detection."""
    if sales.empty:
        return pd.DataFrame(columns=list(_DAILY_COLUMNS))

    dated = sales.dropna(subset=["order_date"]).copy()
    if dated.empty:
        return pd.DataFrame(columns=list(_DAILY_COLUMNS))

    dated["sale_date"] = dated["order_date"].dt.normalize()
    daily = (
        dated.groupby(["sale_date", "region"], dropna=False)["net_revenue"]
        .sum()
        .reset_index()
        .rename(columns={"net_revenue": "daily_revenue"})
    )
    daily["daily_revenue"] = daily["daily_revenue"].round(2)
    return daily.sort_values(["sale_date", "region"]).reset_index(drop=True)
