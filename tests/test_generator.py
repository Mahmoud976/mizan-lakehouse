from __future__ import annotations

import pandas as pd
import pytest


@pytest.fixture(scope="module")
def dataset():
    from mizan.generator import build

    return build()


def test_generator_is_deterministic(dataset):
    from mizan.generator import build

    again = build()
    assert len(again.tables["orders"]) == len(dataset.tables["orders"])
    pd.testing.assert_frame_equal(
        again.tables["orders"].head(50).reset_index(drop=True),
        dataset.tables["orders"].head(50).reset_index(drop=True),
    )


def test_every_table_has_rows(dataset):
    for name, frame in dataset.tables.items():
        assert len(frame) > 0, name


def test_order_lines_roll_up_to_order_total(dataset):
    items = dataset.tables["order_items"].groupby("order_id")["line_revenue"].sum().round(2)
    orders = dataset.tables["orders"].set_index("order_id")["order_total"]
    joined = orders.to_frame().join(items, how="inner")
    assert len(joined) == len(orders)
    assert (joined["order_total"] - joined["line_revenue"]).abs().max() < 0.01


def test_first_batch_carries_pre_history_rows(dataset):
    first = sorted(dataset.deltas)[0]
    assert "products" in dataset.deltas[first]
    assert len(dataset.deltas[first]["products"]) == len(dataset.tables["products"])


def test_deltas_contain_repeats_and_tombstones(dataset):
    customers = pd.concat(
        [frame for month in dataset.deltas.values() for name, frame in month.items() if name == "customers"]
    )
    assert len(customers) > len(dataset.tables["customers"]), "updates must be re-emitted"
    assert customers["is_deleted"].any(), "generator should emit customer tombstones"


def test_returns_reference_real_lines(dataset):
    returns = dataset.files["returns"]
    items = set(dataset.tables["order_items"]["order_item_id"])
    assert set(returns["order_item_id"]).issubset(items)


def test_history_is_24_months(dataset):
    assert len(dataset.deltas) == 24
    months = sorted(dataset.deltas)
    assert months[0] == "2024-12" and months[-1] == "2026-11"
