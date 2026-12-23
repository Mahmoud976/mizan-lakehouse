"""Deterministic synthetic source data.

The platform is the product, so the sources are generated, not scraped: a
seeded generator produces 24 months of commerce history in three shapes so the
ingestion layer has something real to be incremental about.

  * an OLTP database      -> ``data/oltp/*.csv`` (full state) and ``data/deltas/<month>/*.csv``
                             (monthly change sets with ``updated_at`` + ``is_deleted`` tombstones)
  * scheduled files       -> ``landing/returns_<month>.csv``, ``landing/inventory_<month>.csv``
  * a REST API            -> ``data/api/fx.json``, ``data/api/carriers.json`` (served by ``infra/api``)

Everything is seeded with ``MIZAN_SEED`` (default 42) and reproducible.
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd

from .config import HISTORY_END, HISTORY_START, SEED, Settings
from .logging_utils import get_logger

log = get_logger("mizan.generator")

CATEGORIES = {
    "Electronics": ["Audio", "Wearables", "Accessories"],
    "Home & Kitchen": ["Cookware", "Storage", "Small Appliances"],
    "Fashion": ["Bags", "Footwear", "Accessories"],
    "Beauty": ["Skincare", "Fragrance"],
    "Sports": ["Fitness", "Outdoor"],
    "Books": ["Business", "Technical"],
    "Toys": ["Games", "Puzzles"],
    "Grocery": ["Pantry", "Beverages"],
}
CHANNELS = ["web", "mobile_app", "marketplace", "store_pickup"]
CHANNEL_WEIGHTS = [0.46, 0.31, 0.15, 0.08]
COUNTRIES = ["EG", "SA", "AE", "KW", "QA", "JO"]
COUNTRY_WEIGHTS = [0.62, 0.14, 0.10, 0.06, 0.05, 0.03]
SEGMENTS = ["consumer", "smb", "enterprise"]
SEGMENT_WEIGHTS = [0.78, 0.17, 0.05]
METHODS = ["card", "wallet", "cod", "bnpl"]
METHOD_WEIGHTS = [0.52, 0.21, 0.18, 0.09]
CARRIERS = ["NileExpress", "SaharaFreight", "DeltaPost", "LevantAir"]
RETURN_REASONS = ["damaged", "wrong_item", "not_as_described", "late_delivery", "changed_mind"]
CITIES = {
    "EG": ["Cairo", "Giza", "Alexandria", "Tanta", "Mansoura", "Aswan"],
    "SA": ["Riyadh", "Jeddah", "Dammam"],
    "AE": ["Dubai", "Abu Dhabi", "Sharjah"],
    "KW": ["Kuwait City", "Hawalli"],
    "QA": ["Doha", "Al Rayyan"],
    "JO": ["Amman", "Irbid"],
}


@dataclass
class Dataset:
    tables: dict[str, pd.DataFrame]
    deltas: dict[str, dict[str, pd.DataFrame]]
    files: dict[str, pd.DataFrame]
    api: dict[str, list[dict]]


def _month_weights(months: pd.DatetimeIndex) -> np.ndarray:
    """Growth trend plus November/December seasonality."""
    n = len(months)
    trend = np.linspace(1.0, 1.42, n)
    season = np.array([1.28 if m.month in (11, 12) else 1.0 for m in months])
    dip = np.array([0.82 if m.month in (1, 2) else 1.0 for m in months])
    return trend * season * dip


def build_products(rng: np.random.Generator) -> pd.DataFrame:
    rows = []
    pid = 0
    for category, subs in CATEGORIES.items():
        for sub in subs:
            for _ in range(int(rng.integers(24, 34))):
                pid += 1
                base = float(np.round(np.exp(rng.normal(np.log(650), 0.85)), 2))
                rows.append(
                    {
                        "product_id": f"P{pid:04d}",
                        "sku": f"{category[:3].upper()}-{sub[:3].upper()}-{pid:04d}",
                        "product_name": f"{sub} {_product_word(rng)} {rng.integers(100, 999)}",
                        "category": category,
                        "subcategory": sub,
                        "list_price": max(base, 49.0),
                        "unit_cost": round(max(base, 49.0) * float(rng.uniform(0.42, 0.71)), 2),
                        "launched_ts": pd.Timestamp("2023-06-01") + pd.Timedelta(days=int(rng.integers(0, 500))),
                        "updated_at": pd.Timestamp("2024-11-20") + pd.Timedelta(hours=int(rng.integers(0, 200))),
                        "is_deleted": False,
                    }
                )
    return pd.DataFrame(rows)


def _product_word(rng: np.random.Generator) -> str:
    words = ["Pro", "Lite", "Max", "Classic", "Studio", "Everyday", "Compact", "Signature", "Trail", "Urban"]
    return words[int(rng.integers(0, len(words)))]


def build_customers(rng: np.random.Generator, months: pd.DatetimeIndex, n: int = 46000) -> pd.DataFrame:
    countries = rng.choice(COUNTRIES, size=n, p=COUNTRY_WEIGHTS)
    segments = rng.choice(SEGMENTS, size=n, p=SEGMENT_WEIGHTS)
    signup = pd.Timestamp(HISTORY_START) + pd.to_timedelta(
        rng.integers(0, (pd.Timestamp(HISTORY_END) - pd.Timestamp(HISTORY_START)).days, size=n), unit="D"
    )
    cities = [CITIES[c][int(rng.integers(0, len(CITIES[c])))] for c in countries]
    frame = pd.DataFrame(
        {
            "customer_id": [f"C{i:06d}" for i in range(1, n + 1)],
            "email": [f"customer{i:06d}@example.com" for i in range(1, n + 1)],
            "full_name": [f"Customer {i:06d}" for i in range(1, n + 1)],
            "city": cities,
            "country_code": countries,
            "segment": segments,
            "signup_ts": signup,
            "marketing_opt_in": rng.random(n) < 0.63,
            "updated_at": signup + pd.to_timedelta(rng.integers(0, 30, size=n), unit="D"),
            "is_deleted": False,
        }
    )
    return frame.sort_values("customer_id").reset_index(drop=True)


def _orders_per_month(rng: np.random.Generator, months: pd.DatetimeIndex) -> np.ndarray:
    weights = _month_weights(months)
    base = 8200 * weights / weights.mean()
    return np.maximum(rng.poisson(base), 400)


def build_transactions(
    rng: np.random.Generator, months: pd.DatetimeIndex, customers: pd.DataFrame, products: pd.DataFrame
) -> dict[str, pd.DataFrame]:
    """Vectorised order generation: orders -> lines -> payments -> shipments."""
    counts = _orders_per_month(rng, months)
    total_orders = int(counts.sum())
    month_idx = np.repeat(np.arange(len(months)), counts)
    month_start = months.to_numpy().astype("datetime64[D]")
    days_in_month = np.array([pd.Period(m, freq="M").days_in_month for m in months])
    day_off = (rng.random(total_orders) * days_in_month[month_idx]).astype("int64")
    sec_off = rng.integers(0, 86400, total_orders)
    order_ts = (
        month_start[month_idx].astype("datetime64[s]")
        + (day_off * 86400).astype("timedelta64[s]")
        + sec_off.astype("timedelta64[s]")
    )
    order_ts = pd.Series(pd.to_datetime(order_ts))

    cust_ids = customers["customer_id"].to_numpy()
    cust_weight = np.linspace(1.6, 1.0, len(cust_ids))
    cust_weight /= cust_weight.sum()
    buyer = rng.choice(cust_ids, size=total_orders, p=cust_weight)
    channel = rng.choice(CHANNELS, size=total_orders, p=CHANNEL_WEIGHTS)
    country_map = customers.set_index("customer_id")["country_code"]
    country = country_map.reindex(buyer).to_numpy()

    n_items = np.clip(rng.poisson(2.3, total_orders), 1, 9)
    n_lines = int(n_items.sum())
    line_order = np.repeat(np.arange(total_orders), n_items)
    # unique product per order: rank inside the order picks a product from a random offset
    keys = rng.random(n_lines)
    order_of_line = line_order
    ranks = (
        pd.Series(keys).groupby(order_of_line).rank(method="first").astype(int).to_numpy() - 1
    )
    offsets = rng.integers(0, len(products), total_orders)
    prod_index = (offsets[order_of_line] + ranks) % len(products)

    price = products["list_price"].to_numpy()[prod_index]
    cost = products["unit_cost"].to_numpy()[prod_index]
    qty = np.clip(rng.poisson(1.55, n_lines), 1, 6)
    discount = rng.choice([0.0, 0.0, 0.0, 0.05, 0.1, 0.15, 0.2], size=n_lines)
    unit_price = np.round(price * (1 + rng.normal(0, 0.02, n_lines)), 2)
    line_revenue = np.round(unit_price * qty * (1 - discount), 2)

    order_total = pd.Series(line_revenue).groupby(line_order).sum().round(2).to_numpy()
    draw = rng.random(total_orders)
    status = np.where(draw > 0.075, "delivered", np.where(rng.random(total_orders) < 0.55, "cancelled", "returned"))
    updated = order_ts + pd.to_timedelta(rng.integers(2, 15, total_orders), unit="D")

    order_ids = np.array([f"O{i:07d}" for i in range(1, total_orders + 1)])
    orders = pd.DataFrame(
        {
            "order_id": order_ids,
            "customer_id": buyer,
            "order_ts": order_ts.to_numpy(),
            "channel": channel,
            "country_code": country,
            "currency": "EGP",
            "order_total": order_total,
            "status": status,
            "updated_at": updated.to_numpy(),
            "is_deleted": False,
        }
    )

    item_ids = np.array([f"I{i:08d}" for i in range(1, n_lines + 1)])
    items = pd.DataFrame(
        {
            "order_item_id": item_ids,
            "order_id": order_ids[line_order],
            "product_id": products["product_id"].to_numpy()[prod_index],
            "quantity": qty,
            "unit_price": unit_price,
            "unit_cost": np.round(cost, 2),
            "discount_pct": discount,
            "line_revenue": line_revenue,
            "updated_at": order_ts.to_numpy()[line_order],
            "is_deleted": False,
        }
    )

    paid_mask = status != "cancelled"
    paid_idx = np.flatnonzero(paid_mask)
    method = rng.choice(METHODS, size=len(paid_idx), p=METHOD_WEIGHTS)
    failed = rng.random(len(paid_idx)) < 0.031
    paid_ts = order_ts.to_numpy()[paid_idx] + pd.to_timedelta(rng.integers(1, 90, len(paid_idx)), unit="m")
    payments = pd.DataFrame(
        {
            "payment_id": np.array([f"PAY{i:07d}" for i in paid_idx + 1]),
            "order_id": order_ids[paid_idx],
            "method": method,
            "amount": order_total[paid_idx],
            "paid_ts": paid_ts,
            "status": np.where(failed, "failed", "captured"),
            "updated_at": paid_ts,
            "is_deleted": False,
        }
    )

    carrier = rng.choice(CARRIERS, size=len(paid_idx))
    promised_days = rng.integers(2, 8, len(paid_idx))
    shipped = order_ts.to_numpy()[paid_idx] + pd.to_timedelta(rng.integers(6, 60, len(paid_idx)), unit="h")
    late_prob = np.where(carrier == "DeltaPost", 0.18, 0.09)
    late = rng.random(len(paid_idx)) < late_prob
    promised = pd.to_datetime(shipped).normalize().to_numpy() + pd.to_timedelta(promised_days, unit="D")
    slack_hours = np.where(late, rng.integers(24, 96, len(paid_idx)), rng.integers(-48, 2, len(paid_idx)))
    delivered = np.maximum(
        promised + pd.to_timedelta(slack_hours, unit="h"),
        pd.to_datetime(shipped).to_numpy() + pd.to_timedelta(12, unit="h"),
    )
    delivered_flag = status[paid_idx] == "delivered"
    shipments = pd.DataFrame(
        {
            "shipment_id": np.array([f"S{i:07d}" for i in paid_idx + 1]),
            "order_id": order_ids[paid_idx],
            "carrier": carrier,
            "service_level": np.where(promised_days >= 4, "standard", "express"),
            "shipped_ts": shipped,
            "promised_ts": promised,
            "delivered_ts": np.where(delivered_flag, delivered, np.datetime64("NaT")),
            "status": np.where(delivered_flag, "delivered", "in_transit"),
            "updated_at": np.where(delivered_flag, delivered, shipped),
            "is_deleted": False,
        }
    )
    return {"orders": orders, "order_items": items, "payments": payments, "shipments": shipments}


def build_returns_files(rng: np.random.Generator, orders: pd.DataFrame, items: pd.DataFrame) -> pd.DataFrame:
    returned = orders[orders["status"] == "returned"][["order_id", "order_ts"]]
    lines = items.merge(returned, on="order_id", how="inner")
    sample = lines.sample(frac=0.72, random_state=int(rng.integers(0, 10_000)))
    return pd.DataFrame(
        {
            "return_id": [f"R{i:07d}" for i in range(1, len(sample) + 1)],
            "order_id": sample["order_id"].to_numpy(),
            "order_item_id": sample["order_item_id"].to_numpy(),
            "returned_ts": (
                pd.to_datetime(sample["order_ts"]).add(pd.to_timedelta(rng.integers(3, 30, len(sample)), unit="D"))
            ).to_numpy(),
            "quantity": np.minimum(sample["quantity"].to_numpy(), 2),
            "reason": rng.choice(RETURN_REASONS, size=len(sample)),
            "refund_amount": np.round(sample["line_revenue"].to_numpy() * 0.9, 2),
        }
    ).sort_values("returned_ts")


def build_inventory_files(rng: np.random.Generator, months: pd.DatetimeIndex, products: pd.DataFrame) -> pd.DataFrame:
    rows = []
    warehouses = ["WH-CAIRO", "WH-JEDDAH", "WH-DUBAI"]
    for month in months:
        snap = pd.Period(month, freq="M").end_time.normalize()
        for _, product in products.iterrows():
            wh = warehouses[int(rng.integers(0, len(warehouses)))]
            rows.append(
                {
                    "snapshot_date": snap.date().isoformat(),
                    "product_id": product["product_id"],
                    "warehouse": wh,
                    "on_hand": int(max(rng.normal(180, 90), 0)),
                    "reorder_point": int(max(rng.normal(60, 15), 10)),
                }
            )
    return pd.DataFrame(rows)


def build_api_payloads(months: pd.DatetimeIndex) -> dict[str, list[dict]]:
    fx_rows = []
    start = pd.Timestamp(HISTORY_START)
    end = pd.Timestamp(HISTORY_END)
    for day in pd.date_range(start, end, freq="D"):
        progress = (day - start).days / max((end - start).days, 1)
        usd_per_egp = 1 / (47.9 + 0.9 * progress + 0.35 * np.sin(progress * 6.2))
        for quote, factor in {"USD": 1.0, "EUR": 1.08, "SAR": 0.2666, "AED": 0.2723}.items():
            fx_rows.append(
                {
                    "rate_date": day.date().isoformat(),
                    "base": "EGP",
                    "quote": quote,
                    "rate": round(usd_per_egp * factor, 8),
                }
            )
    carriers = [
        {"carrier": c, "service_level": "standard", "promised_days": d, "effective_from": "2024-12-01"}
        for c, d in zip(CARRIERS, [5, 6, 7, 4])
    ] + [
        {"carrier": c, "service_level": "express", "promised_days": d, "effective_from": "2024-12-01"}
        for c, d in zip(CARRIERS, [2, 3, 3, 2])
    ]
    return {"fx": fx_rows, "carriers": carriers}


def build(settings: Settings | None = None) -> Dataset:
    rng = np.random.default_rng(SEED)
    months = pd.date_range(HISTORY_START, HISTORY_END, freq="MS")
    log.info("generating %d months of source data (%s -> %s), seed=%d", len(months), HISTORY_START, HISTORY_END, SEED)
    products = build_products(rng)
    customers = build_customers(rng, months)
    transactions = build_transactions(rng, months, customers, products)
    returns = build_returns_files(rng, transactions["orders"], transactions["order_items"])
    inventory = build_inventory_files(rng, months, products)
    tables = {"customers": customers, "products": products, **transactions}
    deltas = _monthly_deltas(rng, months, tables, customers)
    files = {"returns": returns, "inventory": inventory}
    api = build_api_payloads(months)
    return Dataset(tables=tables, deltas=deltas, files=files, api=api)


def _monthly_deltas(
    rng: np.random.Generator, months: pd.DatetimeIndex, tables: dict[str, pd.DataFrame], customers: pd.DataFrame
) -> dict[str, dict[str, pd.DataFrame]]:
    """Split each table into monthly change sets the way a CDC feed delivers them.

    A row lands in the batch where it is *created* and again in the batch where it
    is *updated*, so the ingestion layer has to merge on ``updated_at`` instead of
    appending blindly. Customers also get profile changes and tombstones.
    """
    created_col = {"customers": "signup_ts", "products": "launched_ts", "orders": "order_ts"}
    month_keys = [m.strftime("%Y-%m") for m in months]
    deltas: dict[str, dict[str, pd.DataFrame]] = {month: {} for month in month_keys}
    for name, frame in tables.items():
        created = pd.to_datetime(frame[created_col.get(name, "updated_at")]).dt.strftime("%Y-%m").to_numpy()
        updated = pd.to_datetime(frame["updated_at"]).dt.strftime("%Y-%m").to_numpy()
        for month in month_keys:
            mask = (created == month) | ((updated == month) & (created < month))
            if month == month_keys[0]:
                mask = mask | (created < month)  # rows that predate the first batch land in it
            part = frame[mask]
            if len(part):
                deltas[month][name] = part

    for month in month_keys[3::3]:
        changed = customers.sample(frac=0.03, random_state=int(rng.integers(0, 10_000))).copy()
        changed["segment"] = rng.choice(SEGMENTS, size=len(changed), p=[0.7, 0.24, 0.06])
        changed["updated_at"] = pd.Timestamp(f"{month}-15") + pd.Timedelta(days=int(rng.integers(0, 10)))
        deltas[month]["customers"] = pd.concat([deltas[month].get("customers", changed.iloc[0:0]), changed])
    products = tables["products"]
    for month in month_keys[5::4]:
        repriced = products.sample(frac=0.08, random_state=int(rng.integers(0, 10_000))).copy()
        factor = rng.choice([0.92, 1.08], size=len(repriced))
        repriced["list_price"] = (repriced["list_price"] * factor).round(2)
        repriced["unit_cost"] = (repriced["unit_cost"] * factor).round(2)
        repriced["updated_at"] = pd.Timestamp(f"{month}-10")
        deltas[month]["products"] = pd.concat(
            [deltas[month].get("products", repriced.iloc[0:0]), repriced]
        )
    for month in month_keys[6::6]:
        gone = customers.sample(frac=0.004, random_state=int(rng.integers(0, 10_000))).copy()
        gone["is_deleted"] = True
        gone["updated_at"] = pd.Timestamp(f"{month}-20")
        deltas[month]["customers"] = pd.concat([deltas[month].get("customers", gone.iloc[0:0]), gone])
    return deltas


def write_dataset(dataset: Dataset, settings: Settings) -> dict[str, int]:
    """Write OLTP snapshots, monthly change sets, landing files and API payloads."""
    settings.data.mkdir(parents=True, exist_ok=True)
    (settings.data / "oltp").mkdir(parents=True, exist_ok=True)
    settings.landing.mkdir(parents=True, exist_ok=True)
    api_dir = settings.data / "api"
    api_dir.mkdir(parents=True, exist_ok=True)

    counts: dict[str, int] = {}
    for name, frame in dataset.tables.items():
        frame.to_csv(settings.data / "oltp" / f"{name}.csv", index=False)
        counts[f"oltp.{name}"] = len(frame)

    for month, tables in dataset.deltas.items():
        for name, frame in tables.items():
            if not len(frame):
                continue
            path = settings.data / "deltas" / month / f"{name}.csv"
            path.parent.mkdir(parents=True, exist_ok=True)
            frame.to_csv(path, index=False)
            counts[f"delta.{month}.{name}"] = len(frame)

    returns = dataset.files["returns"]
    inventory = dataset.files["inventory"]
    returns["returned_ts"] = pd.to_datetime(returns["returned_ts"])
    for month, frame in returns.groupby(returns["returned_ts"].dt.strftime("%Y-%m")):
        frame.to_csv(settings.landing / f"returns_{month}.csv", index=False)
        counts[f"file.returns_{month}"] = len(frame)
    for month, frame in inventory.groupby(inventory["snapshot_date"].str.slice(0, 7)):
        frame.to_csv(settings.landing / f"inventory_{month}.csv", index=False)
        counts[f"file.inventory_{month}"] = len(frame)

    (api_dir / "fx.json").write_text(json.dumps(dataset.api["fx"]), encoding="utf-8")
    (api_dir / "carriers.json").write_text(json.dumps(dataset.api["carriers"]), encoding="utf-8")
    counts["api.fx"] = len(dataset.api["fx"])
    counts["api.carriers"] = len(dataset.api["carriers"])

    summary = {
        "history_start": HISTORY_START,
        "history_end": HISTORY_END,
        "seed": SEED,
        "tables": {k: int(len(v)) for k, v in dataset.tables.items()},
        "batches": sorted(dataset.deltas),
        "files": {k: int(len(v)) for k, v in dataset.files.items()},
    }
    (settings.data / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    log.info("wrote source data: %d orders, %d lines, %d batches",
             len(dataset.tables["orders"]), len(dataset.tables["order_items"]), len(dataset.deltas))
    return counts


def main() -> None:
    from .config import settings as make_settings

    settings = make_settings()
    write_dataset(build(settings), settings)


if __name__ == "__main__":
    main()
