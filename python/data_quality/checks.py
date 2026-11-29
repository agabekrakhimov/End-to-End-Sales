"""Silver and gold data-quality rules that can run without a Databricks cluster.

The functions here follow the pipeline as it is written today:

- ``databricks/silver/02_clean_transform.py`` — DLT expectations and the
  gross / net / leakage columns
- ``databricks/gold/03_gold_aggregations.sql`` — monthly and product
  aggregates, rep ranking, RFM segments, and the 2 SD anomaly flag

The Python anomaly job is a separate pass. It flags a z-score beyond 2.5
and an Isolation Forest outlier. ``flag_revenue_anomalies`` implements the
gold SQL flag (2 SD), not that stricter ML threshold.
"""

from __future__ import annotations

import argparse
import math
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal, ROUND_HALF_UP

import pandas as pd

# Thresholds copied from the silver notebook and the gold SQL.
DISCOUNT_MIN = 0
DISCOUNT_MAX = 1
CHAMPION_MAX_RECENCY_DAYS = 30
CHAMPION_MIN_FREQUENCY = 5
LOYAL_MAX_RECENCY_DAYS = 90
LOYAL_MIN_FREQUENCY = 3
AT_RISK_MAX_RECENCY_DAYS = 180
ANOMALY_WINDOW_ROWS = 30
ANOMALY_STD_MULTIPLIER = 2

DROP_RULES = (
    "valid_order_id",
    "valid_customer_id",
    "positive_quantity",
    "positive_price",
)
EXPECT_RULES = ("discount_range",)

REQUIRED_COLUMNS = (
    "order_id",
    "customer_id",
    "quantity",
    "unit_price",
    "discount_pct",
    "order_date",
)

_MONEY = Decimal("0.01")


@dataclass
class ValidationResult:
    """Rows that survive the silver drop rules, rows that do not, and counts."""

    accepted: pd.DataFrame
    rejected: pd.DataFrame
    summary: dict


def validate_transactions(df: pd.DataFrame) -> ValidationResult:
    """Apply the silver expectations and add the derived revenue columns.

    ``expect_or_drop`` rules remove the row. ``discount_range`` is recorded
    and the row is kept, matching ``@dlt.expect`` on the silver table.
    An empty string is not null: the notebook checks ``IS NOT NULL`` only.
    """
    _require(df, REQUIRED_COLUMNS)
    work = df.copy().reset_index(drop=True)

    quantity = pd.to_numeric(work["quantity"], errors="coerce")
    unit_price = pd.to_numeric(work["unit_price"], errors="coerce")
    discount = pd.to_numeric(work["discount_pct"], errors="coerce")

    # Build real bool masks. An empty frame has no values for pandas to infer
    # a boolean dtype from, and a later `&` would then see strings.
    flags = {
        "valid_order_id": _bool_mask((not _is_null(value) for value in work["order_id"]), work.index),
        "valid_customer_id": _bool_mask(
            (not _is_null(value) for value in work["customer_id"]), work.index
        ),
        "positive_quantity": _bool_mask((_is_positive(value) for value in quantity), work.index),
        "positive_price": _bool_mask((_is_positive(value) for value in unit_price), work.index),
        "discount_range": _bool_mask((_discount_in_range(value) for value in discount), work.index),
    }

    keep = pd.Series(True, index=work.index, dtype=bool)
    for rule in DROP_RULES:
        keep = keep & flags[rule]

    rejected = work.loc[~keep].copy()
    rejected["failed_rules"] = [
        ",".join(rule for rule in DROP_RULES if not bool(flags[rule].iloc[i]))
        for i in rejected.index
    ]

    accepted = work.loc[keep].copy()
    accepted["quantity"] = quantity.loc[keep].to_numpy()
    accepted["unit_price"] = unit_price.loc[keep].to_numpy()
    accepted["discount_pct"] = discount.loc[keep].to_numpy()
    accepted["order_date"] = [_parse_order_date(value) for value in accepted["order_date"]]

    amounts = [
        _line_amounts(qty, price, disc)
        for qty, price, disc in zip(
            accepted["quantity"], accepted["unit_price"], accepted["discount_pct"]
        )
    ]
    accepted["gross_revenue"] = [row[0] for row in amounts]
    accepted["net_revenue"] = [row[1] for row in amounts]
    accepted["revenue_leakage"] = [row[2] for row in amounts]
    accepted["order_year"] = [_date_part(value, "year") for value in accepted["order_date"]]
    accepted["order_month"] = [_date_part(value, "month") for value in accepted["order_date"]]
    accepted["order_quarter"] = [_date_part(value, "quarter") for value in accepted["order_date"]]
    accepted["order_week"] = [_date_part(value, "week") for value in accepted["order_date"]]
    accepted["discount_out_of_range"] = (~flags["discount_range"].loc[keep]).to_numpy()

    failed = {rule: int((~flags[rule]).sum()) for rule in (*DROP_RULES, *EXPECT_RULES)}
    summary = {
        "rows_in": int(len(work)),
        "rows_accepted": int(len(accepted)),
        "rows_rejected": int(len(rejected)),
        "discount_warnings": int(accepted["discount_out_of_range"].sum()) if len(accepted) else 0,
        "failed": failed,
    }
    return ValidationResult(
        accepted=accepted.reset_index(drop=True),
        rejected=rejected.reset_index(drop=True),
        summary=summary,
    )


def monthly_revenue_summary(df: pd.DataFrame) -> pd.DataFrame:
    """``gold.monthly_revenue_summary`` without a Spark session."""
    _require(
        df,
        (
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
        ),
    )
    grouped = (
        df.groupby(["order_year", "order_month", "region", "channel"], dropna=False)
        .agg(
            total_orders=("order_id", "nunique"),
            unique_customers=("customer_id", "nunique"),
            gross_revenue=("gross_revenue", lambda s: s.sum(min_count=1)),
            net_revenue=("net_revenue", lambda s: s.sum(min_count=1)),
            revenue_leakage=("revenue_leakage", lambda s: s.sum(min_count=1)),
            avg_discount_pct=("discount_pct", "mean"),
        )
        .reset_index()
    )
    for column in ("gross_revenue", "net_revenue", "revenue_leakage"):
        grouped[column] = grouped[column].map(lambda value: _round_half_up(value, 2))
    grouped["avg_discount_pct"] = grouped["avg_discount_pct"].map(
        lambda value: None if _is_null(value) else _round_half_up(value * 100, 2)
    )
    return grouped.sort_values(
        ["order_year", "order_month", "region", "channel"]
    ).reset_index(drop=True)


def product_performance(transactions: pd.DataFrame, products: pd.DataFrame) -> pd.DataFrame:
    """``gold.product_performance``. Sales with no product row are dropped."""
    _require(
        transactions,
        (
            "product_id",
            "order_year",
            "order_quarter",
            "quantity",
            "net_revenue",
            "revenue_leakage",
            "unit_price",
        ),
    )
    _require(products, ("product_id", "product_name", "category"))
    merged = transactions.merge(products, on="product_id", how="inner")
    grouped = (
        merged.groupby(
            ["product_id", "product_name", "category", "order_year", "order_quarter"],
            dropna=False,
        )
        .agg(
            units_sold=("quantity", lambda s: s.sum(min_count=1)),
            net_revenue=("net_revenue", lambda s: s.sum(min_count=1)),
            revenue_leakage=("revenue_leakage", lambda s: s.sum(min_count=1)),
            avg_selling_price=("unit_price", "mean"),
        )
        .reset_index()
    )
    for column in ("net_revenue", "revenue_leakage", "avg_selling_price"):
        grouped[column] = grouped[column].map(lambda value: _round_half_up(value, 2))
    return grouped.sort_values(
        ["order_year", "order_quarter", "product_id"]
    ).reset_index(drop=True)


def sales_rep_leaderboard(df: pd.DataFrame) -> pd.DataFrame:
    """``gold.sales_rep_leaderboard``, including RANK ties (1, 1, 3)."""
    _require(
        df,
        (
            "sales_rep_id",
            "order_year",
            "order_quarter",
            "order_id",
            "net_revenue",
            "revenue_leakage",
            "discount_pct",
        ),
    )
    grouped = (
        df.groupby(["sales_rep_id", "order_year", "order_quarter"], dropna=False)
        .agg(
            orders_closed=("order_id", "nunique"),
            net_revenue=("net_revenue", lambda s: s.sum(min_count=1)),
            discount_leakage=("revenue_leakage", lambda s: s.sum(min_count=1)),
            avg_discount_pct=("discount_pct", "mean"),
        )
        .reset_index()
    )
    grouped["net_revenue"] = grouped["net_revenue"].map(lambda value: _round_half_up(value, 2))
    grouped["discount_leakage"] = grouped["discount_leakage"].map(
        lambda value: _round_half_up(value, 2)
    )
    grouped["avg_discount_pct"] = grouped["avg_discount_pct"].map(
        lambda value: None if _is_null(value) else _round_half_up(value * 100, 2)
    )
    grouped["revenue_rank"] = (
        grouped.groupby(["order_year", "order_quarter"])["net_revenue"]
        .rank(method="min", ascending=False)
        .astype(int)
    )
    return grouped.sort_values(
        ["order_year", "order_quarter", "revenue_rank", "sales_rep_id"]
    ).reset_index(drop=True)


def rfm_segment(recency_days: int, frequency: int) -> str:
    """CASE expression on ``gold.customer_ltv``."""
    if recency_days <= CHAMPION_MAX_RECENCY_DAYS and frequency >= CHAMPION_MIN_FREQUENCY:
        return "Champions"
    if recency_days <= LOYAL_MAX_RECENCY_DAYS and frequency >= LOYAL_MIN_FREQUENCY:
        return "Loyal"
    if recency_days <= AT_RISK_MAX_RECENCY_DAYS:
        return "At Risk"
    return "Lost"


def customer_ltv(
    transactions: pd.DataFrame,
    customers: pd.DataFrame,
    as_of: date | datetime | str,
) -> pd.DataFrame:
    """``gold.customer_ltv``. ``as_of`` stands in for ``CURRENT_DATE()``."""
    _require(transactions, ("customer_id", "order_id", "order_date", "net_revenue"))
    _require(customers, ("customer_id", "customer_name", "customer_segment", "country"))
    as_of_day = pd.Timestamp(as_of).normalize()
    tx = transactions.copy()
    tx["order_date"] = pd.to_datetime(tx["order_date"], errors="coerce")
    merged = tx.merge(customers, on="customer_id", how="inner")

    rows = []
    group_cols = ["customer_id", "customer_name", "customer_segment", "country"]
    if merged.empty:
        return pd.DataFrame(columns=[*group_cols, "recency_days", "frequency", "monetary_value", "rfm_segment"])

    for keys, group in merged.groupby(group_cols, dropna=False):
        key_values = dict(zip(group_cols, keys if isinstance(keys, tuple) else (keys,)))
        max_date = group["order_date"].max()
        if pd.isna(max_date):
            recency = None
            segment = "Lost"
        else:
            recency = int((as_of_day - pd.Timestamp(max_date).normalize()).days)
            segment = rfm_segment(recency, int(group["order_id"].nunique()))
        rows.append(
            {
                **key_values,
                "recency_days": recency,
                "frequency": int(group["order_id"].nunique()),
                "monetary_value": _round_half_up(group["net_revenue"].sum(min_count=1), 2),
                "rfm_segment": segment,
            }
        )
    return pd.DataFrame(rows).sort_values("customer_id").reset_index(drop=True)


def revenue_z_score(daily_revenue: float, rolling_mean: float, rolling_std: float) -> float | None:
    """``ROUND((daily - mean) / NULLIF(std, 0), 2)``."""
    if _is_null(daily_revenue) or _is_null(rolling_mean) or _is_null(rolling_std):
        return None
    if rolling_std == 0:
        return None
    return _round_half_up((daily_revenue - rolling_mean) / rolling_std, 2)


def revenue_is_anomaly(daily_revenue: float, rolling_mean: float, rolling_std: float) -> bool:
    """``ABS(daily - mean) > (2 * std)``. A null std is not an anomaly."""
    if _is_null(daily_revenue) or _is_null(rolling_mean) or _is_null(rolling_std):
        return False
    return abs(daily_revenue - rolling_mean) > (ANOMALY_STD_MULTIPLIER * rolling_std)


def flag_revenue_anomalies(daily: pd.DataFrame) -> pd.DataFrame:
    """Days that ``gold.revenue_anomalies`` would keep.

    The window is 30 observations per region, ending on the current row,
    which is ``ROWS BETWEEN 29 PRECEDING AND CURRENT ROW``. Standard
    deviation is the sample stddev, matching Spark ``STDDEV``.
    """
    _require(daily, ("sale_date", "region", "daily_revenue"))
    frame = daily.copy()
    frame["sale_date"] = pd.to_datetime(frame["sale_date"]).dt.normalize()
    frame = frame.sort_values(["region", "sale_date"]).reset_index(drop=True)
    grouped = frame.groupby("region", dropna=False)["daily_revenue"]
    frame["rolling_mean"] = grouped.transform(
        lambda s: s.rolling(ANOMALY_WINDOW_ROWS, min_periods=1).mean()
    )
    frame["rolling_std"] = grouped.transform(
        lambda s: s.rolling(ANOMALY_WINDOW_ROWS, min_periods=1).std(ddof=1)
    )
    frame["z_score"] = [
        revenue_z_score(rev, mean, std)
        for rev, mean, std in zip(frame["daily_revenue"], frame["rolling_mean"], frame["rolling_std"])
    ]
    frame["is_anomaly"] = [
        revenue_is_anomaly(rev, mean, std)
        for rev, mean, std in zip(frame["daily_revenue"], frame["rolling_mean"], frame["rolling_std"])
    ]
    flagged = frame.loc[frame["is_anomaly"]].reset_index(drop=True)
    return flagged


def format_summary(summary: dict) -> str:
    lines = [
        f"rows in: {summary['rows_in']}",
        f"accepted: {summary['rows_accepted']}",
        f"rejected: {summary['rows_rejected']}",
        f"discount warnings: {summary['discount_warnings']}",
        "failed rules:",
    ]
    for rule, count in summary["failed"].items():
        lines.append(f"  {rule}: {count}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Validate a sales CSV against the silver-layer quality rules."
    )
    parser.add_argument("csv_path", help="CSV with the bronze transaction columns")
    args = parser.parse_args(argv)
    frame = pd.read_csv(args.csv_path)
    result = validate_transactions(frame)
    print(format_summary(result.summary))
    return 1 if result.summary["rows_rejected"] else 0


def _require(df: pd.DataFrame, columns: tuple[str, ...]) -> None:
    missing = [column for column in columns if column not in df.columns]
    if missing:
        raise ValueError("Missing columns: " + ", ".join(missing))


def _bool_mask(values, index) -> pd.Series:
    return pd.Series(list(values), index=index, dtype=bool)


def _is_positive(value) -> bool:
    if _is_null(value):
        return False
    return value > 0


def _discount_in_range(value) -> bool:
    if _is_null(value):
        return False
    return DISCOUNT_MIN <= value <= DISCOUNT_MAX


def _is_null(value) -> bool:
    if value is None:
        return True
    if isinstance(value, str):
        return False
    try:
        missing = pd.isna(value)
    except (TypeError, ValueError):
        return False
    return bool(missing)


def _round_half_up(value, places: int = 2):
    """Spark ``round`` uses HALF_UP. Python ``round`` does not."""
    if _is_null(value):
        return None
    if isinstance(value, Decimal):
        number = value
    else:
        if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
            return None
        number = Decimal(str(value))
    quant = Decimal("1").scaleb(-places)
    return float(number.quantize(quant, rounding=ROUND_HALF_UP))


def _line_amounts(quantity, unit_price, discount_pct):
    if _is_null(quantity) or _is_null(unit_price):
        return None, None, None
    gross = _round_half_up(Decimal(str(quantity)) * Decimal(str(unit_price)), 2)
    if _is_null(discount_pct):
        return gross, None, None
    net = _round_half_up(Decimal(str(gross)) * (Decimal("1") - Decimal(str(discount_pct))), 2)
    leakage = _round_half_up(Decimal(str(gross)) - Decimal(str(net)), 2)
    return gross, net, leakage


def _parse_order_date(value):
    """``to_timestamp(order_date, 'yyyy-MM-dd')``. Other strings become null."""
    if _is_null(value):
        return pd.NaT
    if isinstance(value, pd.Timestamp):
        return value.normalize()
    if isinstance(value, datetime):
        return pd.Timestamp(value).normalize()
    if isinstance(value, date):
        return pd.Timestamp(value)
    parsed = pd.to_datetime(str(value).strip(), format="%Y-%m-%d", errors="coerce")
    return parsed


def _date_part(value, part: str):
    if _is_null(value):
        return None
    stamp = pd.Timestamp(value)
    if part == "year":
        return int(stamp.year)
    if part == "month":
        return int(stamp.month)
    if part == "quarter":
        return int((stamp.month - 1) // 3 + 1)
    if part == "week":
        return int(stamp.isocalendar().week)
    raise ValueError(part)


if __name__ == "__main__":
    raise SystemExit(main())
