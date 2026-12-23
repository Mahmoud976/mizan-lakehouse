# Data dictionary

Grain, keys and the rules that matter. Silver is one row per entity; gold is the star schema.

## Silver (conformed)

| Table | Grain | Key | Notes |
| --- | --- | --- | --- |
| `customers` | one row per customer | `customer_id` | newest `updated_at` wins; `is_deleted` marks a tombstone and the row is kept |
| `products` | one row per product **version** | `product_id`, `version_no` | SCD2 on price and name; `valid_from` / `valid_to` |
| `orders` | one row per order | `order_id` | status transitions arrive as updates; newest wins |
| `order_items` | one row per order line | `order_item_id` | `line_revenue = unit_price × quantity × (1 − discount)` |
| `payments` | one row per payment attempt | `payment_id` | failed attempts are kept, not dropped |
| `shipments` | one row per shipment | `shipment_id` | `promised_ts` drives the SLA |
| `returns` | one row per returned line | `return_id` | landed from the scheduled files |
| `inventory` | product × warehouse × month | composite | snapshot files |
| `fx` | day × currency pair | `rate_date`, `quote` | EGP base, from the API |
| `carriers` | carrier × service level | composite | promised days per service |

## Gold (star schema)

| Object | Grain | Notes |
| --- | --- | --- |
| `dim_date` | one row per calendar day | generated in Python; `is_weekend`, `month_start` |
| `dim_customer` | one row per customer | surrogate `customer_key` |
| `dim_product` | one row per product version | facts join the version valid on the order date |
| `dim_channel`, `dim_country`, `dim_carrier` | one row per member | conformed from the facts |
| `dim_fx` | day × quote | EGP → USD, used by every money mart |
| `fact_sales` | one row per order line | `revenue_egp`, `revenue_usd`, `margin_*`, `is_revenue` (0 when cancelled) |
| `fact_fulfilment` | one row per shipment | `is_on_time`, `days_late`, `days_in_transit` |
| `fact_returns` | one row per returned line | `refund_usd` |

### Marts

`mart_revenue_monthly`, `mart_category_monthly`, `mart_channel_monthly`,
`mart_country_monthly`, `mart_sales_grain` (month × channel × category), `mart_rfm`,
`mart_cohort_retention`, `mart_delivery_sla`, `mart_sla_monthly`,
`mart_product_performance`, `mart_kpi_summary`.

### Definitions worth arguing about

- **Revenue** is net of cancellations and excludes returns; returns are reported separately so
  the two are never silently netted.
- **USD** uses the FX rate for the order date, not today's rate: a past month's revenue does
  not move when the currency does.
- **On time** means `delivered_ts <= promised_ts`; shipments still in transit are excluded from
  the SLA mart rather than counted as late.
- **Return rate** is returned units over sold units, from `fact_returns` joined to `fact_sales`.
