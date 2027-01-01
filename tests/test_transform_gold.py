import numpy as np
import pandas as pd
import pytest

from src.transformation.transform_gold import (
    build_gold_category_performance,
    build_gold_daily_revenue_usd,
    build_gold_delivery_sla,
    build_gold_payment_mix,
)


def test_build_gold_daily_revenue_usd() -> None:
    orders = pd.DataFrame(
        {
            "order_id": ["o1", "o2", "o3"],
            "order_purchase_timestamp": [
                "2026-12-20T10:00:00Z",
                "2026-12-20T18:30:00Z",
                "2026-12-21T09:15:00Z",
            ],
        }
    )
    order_items = pd.DataFrame(
        {
            "order_id": ["o1", "o1", "o2", "o3"],
            "order_item_id": [1, 2, 1, 1],
            "price_usd": [100.0, 50.0, 200.0, 80.0],
            "freight_value_usd": [10.0, 5.0, 20.0, 10.0],
        }
    )
    order_payments = pd.DataFrame(
        {
            "order_id": ["o1", "o2", "o3"],
            "payment_sequential": [1, 1, 1],
            "payment_value_usd": [165.0, 220.0, 90.0],
        }
    )

    result = build_gold_daily_revenue_usd(orders, order_items, order_payments)

    assert len(result) == 2
    assert result["order_date"].nunique() == len(result)

    np.testing.assert_allclose(
        result["gmv_usd"].to_numpy(dtype=float),
        (result["price_usd"] + result["freight_value_usd"]).to_numpy(dtype=float),
        atol=1e-4,
    )

    day1 = result.loc[result["order_date"] == pd.Timestamp("2026-12-20")].iloc[0]
    assert day1["order_count"] == 2
    assert day1["price_usd"] == pytest.approx(350.0)
    assert day1["freight_value_usd"] == pytest.approx(35.0)
    assert day1["gmv_usd"] == pytest.approx(385.0)
    assert day1["payment_value_usd"] == pytest.approx(385.0)
    assert day1["avg_order_value_usd"] == pytest.approx(385.0 / 2, abs=1e-4)

    day2 = result.loc[result["order_date"] == pd.Timestamp("2026-12-21")].iloc[0]
    assert day2["order_count"] == 1
    assert day2["avg_order_value_usd"] == pytest.approx(90.0)


def test_build_gold_category_performance() -> None:
    orders = pd.DataFrame(
        {
            "order_id": ["o1", "o2", "o3"],
            "order_status": ["delivered", "delivered", "delivered"],
        }
    )
    order_items = pd.DataFrame(
        {
            "order_id": ["o1", "o2", "o3"],
            "order_item_id": [1, 1, 1],
            "product_id": ["p1", "p2", "p3"],
            "price_usd": [120.0, 80.0, 50.0],
            "freight_value_usd": [12.0, 8.0, 5.0],
        }
    )
    products = pd.DataFrame(
        {
            "product_id": ["p1", "p2", "p3"],
            "product_category_name": ["beleza_saude", "sem_traducao", None],
        }
    )
    category_translation = pd.DataFrame(
        {
            "product_category_name": ["beleza_saude"],
            "product_category_name_english": ["health_beauty"],
        }
    )
    order_reviews = pd.DataFrame(
        {
            "order_id": ["o1", "o1", "o2"],
            "review_score": [5, 3, 4],
        }
    )

    result = build_gold_category_performance(
        order_items=order_items,
        orders=orders,
        products=products,
        category_translation=category_translation,
        order_reviews=order_reviews,
    )

    by_raw = result.set_index("product_category_name")

    assert by_raw.loc["beleza_saude", "product_category_name_english"] == "health_beauty"
    assert by_raw.loc["beleza_saude", "items_sold"] == 1
    assert by_raw.loc["beleza_saude", "revenue_usd"] == pytest.approx(120.0)
    assert by_raw.loc["beleza_saude", "avg_review_score"] == pytest.approx(4.0)
    assert by_raw.loc["beleza_saude", "review_count"] == 2

    assert by_raw.loc["sem_traducao", "product_category_name_english"] == "sem_traducao"
    assert by_raw.loc["sem_traducao", "avg_review_score"] == pytest.approx(4.0)
    assert by_raw.loc["sem_traducao", "review_count"] == 1

    assert by_raw.loc["unknown", "product_category_name_english"] == "unknown"
    assert by_raw.loc["unknown", "items_sold"] == 1
    assert by_raw.loc["unknown", "review_count"] == 0
    assert pd.isna(by_raw.loc["unknown", "avg_review_score"])


def test_build_gold_payment_mix() -> None:
    order_payments = pd.DataFrame(
        {
            "order_id": ["o1", "o2", "o3", "o4"],
            "payment_sequential": [1, 1, 1, 1],
            "payment_type": ["credit_card", "credit_card", "boleto", "voucher"],
            "payment_value_usd": [50.0, 25.0, 15.0, 10.0],
        }
    )

    result = build_gold_payment_mix(order_payments)

    assert result["payment_share_pct"].sum() == pytest.approx(100.0, abs=0.05)

    by_type = result.set_index("payment_type")
    assert by_type.loc["credit_card", "transaction_count"] == 2
    assert by_type.loc["credit_card", "payment_value_usd"] == pytest.approx(75.0)
    assert by_type.loc["credit_card", "payment_share_pct"] == pytest.approx(75.0)

    assert by_type.loc["boleto", "transaction_count"] == 1
    assert by_type.loc["boleto", "payment_share_pct"] == pytest.approx(15.0)

    assert by_type.loc["voucher", "transaction_count"] == 1
    assert by_type.loc["voucher", "payment_share_pct"] == pytest.approx(10.0)


def test_build_gold_delivery_sla() -> None:
    orders = pd.DataFrame(
        {
            "order_id": ["o_early", "o_late"],
            "customer_id": ["c1", "c2"],
            "order_purchase_timestamp": [
                "2026-12-01T00:00:00Z",
                "2026-12-01T00:00:00Z",
            ],
            "order_delivered_customer_date": [
                "2026-12-04T00:00:00Z",  # 2 days early vs Dec 6
                "2026-12-10T00:00:00Z",  # 4 days late vs Dec 6
            ],
            "order_estimated_delivery_date": [
                "2026-12-06T00:00:00Z",
                "2026-12-06T00:00:00Z",
            ],
        }
    )
    order_items = pd.DataFrame(
        {
            "order_id": ["o_early", "o_late"],
            "seller_id": ["s1", "s2"],
        }
    )
    customers = pd.DataFrame(
        {
            "customer_id": ["c1", "c2"],
            "customer_state": ["SP", "RJ"],
        }
    )
    sellers = pd.DataFrame(
        {
            "seller_id": ["s1", "s2"],
            "seller_state": ["SP", "SP"],
        }
    )

    result = build_gold_delivery_sla(orders, order_items, customers, sellers)
    by_route = result.set_index(["seller_state", "customer_state"])

    early_row = by_route.loc[("SP", "SP")]
    assert early_row["delivered_orders"] == 1
    assert early_row["avg_delivery_delta_days"] == pytest.approx(-2.0)
    assert early_row["on_time_rate"] == pytest.approx(100.0)

    late_row = by_route.loc[("SP", "RJ")]
    assert late_row["delivered_orders"] == 1
    assert late_row["avg_delivery_delta_days"] == pytest.approx(4.0)
    assert late_row["on_time_rate"] == pytest.approx(0.0)