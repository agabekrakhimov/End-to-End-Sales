"""Silver-layer expectations and the revenue columns derived from them."""

from pathlib import Path

import pandas as pd
import pytest

from data_quality.checks import main, validate_transactions

ROOT = Path(__file__).resolve().parents[1]
SAMPLE = ROOT / "data" / "sample" / "sales_transactions.csv"


def _row(**overrides):
    base = {
        "order_id": "1001",
        "customer_id": "C01",
        "product_id": "P01",
        "region": "East",
        "sales_rep_id": "R01",
        "order_date": "2024-03-15",
        "quantity": 4,
        "unit_price": 12.5,
        "discount_pct": 0.2,
        "channel": "Web",
        "product_category": "Hardware",
    }
    base.update(overrides)
    return base


def _frame(*rows):
    return pd.DataFrame(rows)


def test_valid_row_gets_revenue_and_date_parts():
    result = validate_transactions(_frame(_row()))
    assert result.summary["rows_accepted"] == 1
    assert result.summary["rows_rejected"] == 0
    row = result.accepted.iloc[0]
    assert row["gross_revenue"] == 50.0
    assert row["net_revenue"] == 40.0
    assert row["revenue_leakage"] == 10.0
    assert row["order_year"] == 2024
    assert row["order_month"] == 3
    assert row["order_quarter"] == 1
    assert row["order_week"] == 11
    assert bool(row["discount_out_of_range"]) is False


def test_half_up_rounding_matches_spark_round():
    result = validate_transactions(_frame(_row(quantity=1, unit_price=1.005, discount_pct=0)))
    assert result.accepted.iloc[0]["gross_revenue"] == 1.01
    assert result.accepted.iloc[0]["net_revenue"] == 1.01
    assert result.accepted.iloc[0]["revenue_leakage"] == 0.0


def test_drop_rules_reject_the_row_and_name_every_failure():
    result = validate_transactions(
        _frame(_row(order_id=None, customer_id=None, quantity=0, unit_price=-1))
    )
    assert result.summary["rows_rejected"] == 1
    assert result.rejected.iloc[0]["failed_rules"] == (
        "valid_order_id,valid_customer_id,positive_quantity,positive_price"
    )
    assert result.summary["failed"]["valid_order_id"] == 1
    assert result.summary["failed"]["positive_quantity"] == 1


def test_empty_string_order_id_is_kept_like_sql_is_not_null():
    result = validate_transactions(_frame(_row(order_id="")))
    assert result.summary["rows_accepted"] == 1
    assert result.summary["failed"]["valid_order_id"] == 0


def test_discount_bounds_are_inclusive_and_do_not_drop_the_row():
    kept = validate_transactions(_frame(_row(discount_pct=0), _row(order_id="1002", discount_pct=1)))
    assert kept.summary["rows_rejected"] == 0
    assert kept.summary["discount_warnings"] == 0

    warned = validate_transactions(_frame(_row(discount_pct=1.5)))
    assert warned.summary["rows_accepted"] == 1
    assert warned.summary["rows_rejected"] == 0
    assert warned.summary["discount_warnings"] == 1
    assert warned.summary["failed"]["discount_range"] == 1
    # The silver expectation does not stop the revenue formula.
    assert warned.accepted.iloc[0]["gross_revenue"] == 50.0
    assert warned.accepted.iloc[0]["net_revenue"] == -25.0
    assert warned.accepted.iloc[0]["revenue_leakage"] == 75.0


def test_null_or_unparseable_discount_is_a_warning_and_nulls_net_revenue():
    result = validate_transactions(_frame(_row(discount_pct=None), _row(order_id="1002", discount_pct="abc")))
    assert result.summary["rows_accepted"] == 2
    assert result.summary["failed"]["discount_range"] == 2
    assert result.accepted["net_revenue"].isna().all()
    assert list(result.accepted["gross_revenue"]) == [50.0, 50.0]


def test_bad_quantity_and_price_strings_are_dropped():
    result = validate_transactions(_frame(_row(quantity="none", unit_price="n/a")))
    assert result.rejected.iloc[0]["failed_rules"] == "positive_quantity,positive_price"


def test_date_outside_yyyy_mm_dd_is_kept_with_null_date_parts():
    result = validate_transactions(_frame(_row(order_date="15/03/2024")))
    row = result.accepted.iloc[0]
    assert result.summary["rows_accepted"] == 1
    assert row["order_year"] is None
    assert row["order_month"] is None
    assert row["order_quarter"] is None
    assert pd.isna(row["order_date"])


def test_input_frame_is_not_modified():
    frame = _frame(_row())
    original = frame.copy()
    validate_transactions(frame)
    pd.testing.assert_frame_equal(frame, original)


def test_missing_column_raises():
    frame = _frame(_row()).drop(columns=["unit_price"])
    with pytest.raises(ValueError, match="unit_price"):
        validate_transactions(frame)


def test_empty_frame_has_a_zero_summary():
    frame = _frame(_row()).iloc[0:0]
    result = validate_transactions(frame)
    assert result.summary == {
        "rows_in": 0,
        "rows_accepted": 0,
        "rows_rejected": 0,
        "discount_warnings": 0,
        "failed": {
            "valid_order_id": 0,
            "valid_customer_id": 0,
            "positive_quantity": 0,
            "positive_price": 0,
            "discount_range": 0,
        },
    }


def test_sample_csv_matches_the_documented_rejections():
    frame = pd.read_csv(SAMPLE)
    result = validate_transactions(frame)
    assert result.summary["rows_in"] == 11
    assert result.summary["rows_accepted"] == 6
    assert result.summary["rows_rejected"] == 5
    assert result.summary["discount_warnings"] == 1
    assert result.summary["failed"] == {
        "valid_order_id": 1,
        "valid_customer_id": 1,
        "positive_quantity": 2,
        "positive_price": 1,
        "discount_range": 1,
    }
    # Accepted money still reconciles: net + leakage = gross.
    accepted = result.accepted.dropna(subset=["net_revenue", "revenue_leakage"])
    assert (
        accepted["net_revenue"] + accepted["revenue_leakage"] == accepted["gross_revenue"]
    ).all()


def test_cli_exits_with_failure_when_the_sample_has_rejected_rows(capsys):
    code = main([str(SAMPLE)])
    printed = capsys.readouterr().out
    assert code == 1
    assert "rejected: 5" in printed
    assert "discount warnings: 1" in printed
    assert "positive_quantity: 2" in printed


def test_cli_exits_clean_when_every_row_passes(tmp_path, capsys):
    path = tmp_path / "clean.csv"
    _frame(_row()).to_csv(path, index=False)
    code = main([str(path)])
    printed = capsys.readouterr().out
    assert code == 0
    assert "rejected: 0" in printed
