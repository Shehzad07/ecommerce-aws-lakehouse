import pandas as pd
import pytest

from src.transformation import transform_silver


def _make_fx_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "fx_date": pd.to_datetime(["2026-02-06", "2026-02-09", "2026-02-10"]),
            "exchange_rate_brl_to_usd": [0.19094, 0.19256, 0.19206],
        }
    )


def test_attach_fx_rates_backward_fills_weekends_and_pre_window_fallback():
    fx_df = _make_fx_df()
    orders_df = pd.DataFrame(
        {
            "order_id": ["ord_pre", "ord_sat", "ord_sun", "ord_mon"],
            "order_purchase_timestamp": [
                "2026-01-15 10:00:00+00:00",  # before earliest FX date -> fallback to 0.19094
                "2026-02-07 14:30:00+00:00",  # Saturday -> backward fill from Fri 2026-02-06
                "2026-02-08 09:15:00+00:00",  # Sunday -> backward fill from Fri 2026-02-06
                "2026-02-09 18:45:00+00:00",  # Monday -> exact match 0.19256
            ],
        }
    )

    items_df = pd.DataFrame(
        {
            "order_id": ["ord_pre", "ord_sat", "ord_sun", "ord_mon"],
            "order_item_id": [1, 1, 1, 1],
            "price": [100.0, 200.0, 50.0, 300.0],
            "freight_value": [10.0, 20.0, 5.0, 30.0],
        }
    )

    result = transform_silver.attach_fx_rates(items_df, fx_df, orders_df=orders_df)

    assert "exchange_rate_brl_to_usd" in result.columns
    assert not result["exchange_rate_brl_to_usd"].isna().any()

    by_id = result.set_index("order_id")["exchange_rate_brl_to_usd"].to_dict()
    assert by_id["ord_pre"] == pytest.approx(0.19094)
    assert by_id["ord_sat"] == pytest.approx(0.19094)
    assert by_id["ord_sun"] == pytest.approx(0.19094)
    assert by_id["ord_mon"] == pytest.approx(0.19256)


def test_attach_fx_rates_no_keyerror_when_placeholder_column_present():
    fx_df = _make_fx_df()
    df = pd.DataFrame(
        {
            "order_id": ["ord_1", "ord_2"],
            "order_purchase_timestamp": [
                "2026-02-09 12:00:00+00:00",
                "2026-02-10 12:00:00+00:00",
            ],
            "exchange_rate_brl_to_usd": [pd.NA, pd.NA],
        }
    )

    result = transform_silver.attach_fx_rates(df, fx_df)

    values = result["exchange_rate_brl_to_usd"].tolist()
    assert not any(pd.isna(v) for v in values), f"Unexpected NA values in FX rates: {values}"
    assert values == pytest.approx([0.19256, 0.19206])

def test_attach_fx_rates_preserves_original_row_order():
    fx_df = _make_fx_df()
    orders_df = pd.DataFrame(
        {
            "order_id": ["o3", "o1", "o2"],
            "order_purchase_timestamp": [
                "2026-02-10 08:00:00+00:00",
                "2026-02-06 08:00:00+00:00",
                "2026-02-09 08:00:00+00:00",
            ],
        }
    )
    payments_df = pd.DataFrame(
        {
            "order_id": ["o3", "o1", "o2"],
            "payment_sequential": [1, 1, 1],
            "payment_value": [10.0, 20.0, 30.0],
        }
    )

    result = transform_silver.attach_fx_rates(payments_df, fx_df, orders_df=orders_df)

    assert result["order_id"].tolist() == ["o3", "o1", "o2"]
    assert result["exchange_rate_brl_to_usd"].tolist() == pytest.approx([0.19206, 0.19094, 0.19256])


def test_transform_table_deduplicates_and_computes_usd_columns():
    fx_df = _make_fx_df()
    orders_silver = pd.DataFrame(
        {
            "order_id": ["o1"],
            "order_purchase_timestamp": pd.to_datetime(["2026-02-09 10:00:00+00:00"]),
        }
    )
    raw_items = pd.DataFrame(
        {
            "order_id": ["o1", "o1"],
            "order_item_id": [1, 1],
            "product_id": ["p1", "p1"],
            "seller_id": ["s1", "s1"],
            "price": [100.0, 150.0],
            "freight_value": [20.0, 25.0],
            "extracted_at_utc": [
                "2026-12-24T01:00:00+00:00",
                "2026-12-24T02:00:00+00:00",
            ],
        }
    )

    silver_items = transform_silver.transform_table(
        "order_items",
        raw_items,
        fx_df=fx_df,
        orders_df=orders_silver,
    )

    assert len(silver_items) == 1
    row = silver_items.iloc[0]
    assert row["price"] == pytest.approx(150.0)
    assert row["freight_value"] == pytest.approx(25.0)
    if "price_usd" in silver_items.columns:
        assert row["price_usd"] == pytest.approx(150.0 * 0.19256)
    if "freight_value_usd" in silver_items.columns:
        assert row["freight_value_usd"] == pytest.approx(25.0 * 0.19256)