# Problem Statement: Governed Retail Data Products & Enterprise DQ Framework in `project-callisto`

## Business Objective
Design and build a **production-grade, contract-enforced dbt Core** platform on top of your DuckDB `RAW` schema (`users`, `products`, `product_categories`, `orders`, `order_items`, `product_reviews`). Move beyond basic transformations by organizing the warehouse into a **4-layer Medallion-to-Data-Products architecture** (`RAW` → `SILVER` → `GOLD` → `PLATINUM`) backed by **audit logging, automated controls, a reusable data quality (DQ) framework, Jinja macros, and complex analytical SQL**.

---

## Architecture: 4-Layer Medallion → Governed Data Products

```text
RAW (Landing)          SILVER (Cleanup)         GOLD (Marts: Dim & Fact)     PLATINUM (Data Products)
─────────────          ────────────────         ────────────────────────     ────────────────────────
users           ──►    stg_users          ──┐   dim_users                    dp_customer_360
products        ──►    stg_products       ──┼─► dim_products             ──► dp_product_performance
product_cat...  ──►    stg_product_cat...   │   fct_orders (incremental) ──► dp_order_fulfillment
orders          ──►    stg_orders         ──┤   fct_order_items (inc.)
order_items     ──►    stg_order_items    ──┤   mart_daily_revenue
product_reviews ──►    stg_product_rev... ──┘
                       + snp_products           + order_status_seed          + dbt Model Contracts
                       + snp_users (SCD2)       + complex SQL marts          + Access: Public / Versioned
                                                                             + Exposures & Docs

AUDIT / CONTROL (Cross-Cutting)
───────────────────────────────
AUDIT.dbt_run_audit | AUDIT.pipeline_reconciliation | AUDIT_DQ.dq_scorecard
```

---

## Layer & Schema Breakdown

### 1. `RAW` Schema — Source Data Landing
* **Purpose:** Immutable/incremental landing zone for SeaweedFS S3 source CSVs (T0) and Kafka CDC Parquet batches (`dt=YYYY-MM-DD/batch_*.parquet`).
* **Entities:** `users`, `products`, `product_categories`, `orders`, `order_items`, `product_reviews` (including `is_deleted`, `_op`, `updated_at`).
* **Pattern:** Incremental `delete+insert` ingestion with two-stage pruning (`dt >= max_dt` and `filename > max_file`) and `union_by_name=true`.

### 2. `SILVER` Schema — Cleanup, Conformance & SCD2 History (`models/silver/`, `snapshots/`)
* **Purpose:** Produce one clean, typed, deduplicated model per raw table (`stg_users`, `stg_products`, `stg_product_categories`, `stg_orders`, `stg_order_items`, `stg_product_reviews`).
* **Materialization:** `view` (or `table` where downstream joins benefit).
* **Requirements:**
  * Deduplicate records using `QUALIFY ROW_NUMBER() OVER (PARTITION BY <pk> ORDER BY updated_at DESC) = 1`.
  * Filter out soft-deleted tombstones (`WHERE is_deleted = false` / `_op != 'DELETE'`).
  * Standardize column names to `snake_case`, cast numeric/timestamp types explicitly, and derive basic flags (`full_name`, `is_in_stock`).
  * **SCD Type 2 Snapshots (`snapshots/`):**
    * `snp_products` — Tracks historical `price`, `stock`, and soft-delete status.
    * `snp_users` — Tracks historical changes to `company_department`, `bank_cardType`, and soft-delete status.
  * **Seeds (`seeds/`):**
    * `order_status_mapping.csv` — Maps raw statuses (`PENDING`, `CONFIRMED`, `SHIPPED`, `DELIVERED`) to high-level buckets (`Open`, `Fulfilled`, `Cancelled`).

### 3. `GOLD` Schema — Marts: Dimensions & Facts (`models/gold/`)
* **Purpose:** Analytics-ready star schema optimized for joins, aggregations, and reusable business metrics.
* **Models:**
  * **`dim_users`** — Current user attributes enriched with lifetime metrics (`first_order_date`, `last_order_date`, `lifetime_orders`, `lifetime_spend`, `customer_tier`).
  * **`dim_products`** — Products joined with `product_categories`, plus review aggregates (`avg_rating`, `review_count`).
  * **`fct_orders`** (*incremental*, `unique_key='order_id'`, `incremental_strategy='delete+insert'`) — Order-level fact table enriched with item count, total quantity, gross revenue, and `order_status_bucket` from your seed.
  * **`fct_order_items`** (*incremental*, `unique_key='order_item_id'`) — Line-item grain fact table linking `order_id`, `user_id`, `product_id`, and `category_id` with computed `line_total`.
  * **`mart_daily_revenue`** — Pre-aggregated daily revenue, order count, AOV (Average Order Value), and active customer count.

### 4. `PLATINUM` Schema — Governed Data Products (`models/platinum/`)
* **Purpose:** Consumer-facing, **contract-enforced, versioned Data Products** with explicit ownership, SLAs, and business domains.
* **Access & Governance:**
  * Set `access: public` on `PLATINUM` models (`dp_*`), `protected` on `GOLD`, and `private` on `SILVER`.
  * Enforce **dbt Model Contracts** (`contract: { enforced: true }`) to lock down column names and data types so upstream schema drift fails the build before consumers break.
  * Use **`versions:`** YAML declarations on Data Products to demonstrate safe schema evolution.

| Data Product | Grain | Key Metrics & Complex SQL Features |
| :--- | :--- | :--- |
| **`dp_customer_360`** | 1 row per `user_id` | Lifetime spend, order frequency, recency (days since last order), **RFM segmentation** (`NTILE(4)`), customer tiering, rolling 90-day spend, preferred category (`QUALIFY ROW_NUMBER()`). |
| **`dp_order_fulfillment`** | 1 row per `order_id` (`incremental`, `delete+insert`) | Line-item rollup, basket size, order status bucket, **days between consecutive orders** (`LAG()`), running cumulative revenue per customer (`SUM() OVER`), soft-delete/cancellation flags. |
| **`dp_product_performance`** | 1 row per `product_id` | Joined with `product_categories`, review count & weighted average rating, **revenue rank within category** (`DENSE_RANK()`), **Pareto / cumulative revenue %** (`SUM() OVER` / total), price volatility count from `snp_products`, stockout flag. |

---

## Audit & Control Framework (`models/audit/` + Hooks)
Capture operational metadata automatically on every `dbt build` so you can monitor pipeline health without digging through logs.

* **`on-run-start` / `on-run-end` Hooks:**
  * Log every invocation (`invocation_id`, `run_started_at`, `target_name`, `model_name`, `status`, `rows_affected`, `execution_time_sec`) into **`AUDIT.dbt_run_audit`** using a custom Jinja macro inspecting dbt's `results` graph variable.
* **Control / Reconciliation Table (`AUDIT.pipeline_reconciliation`):**
  * Compare row counts and monetary sums across `RAW` (active) → `SILVER` → `GOLD` (`fct_orders`) → `PLATINUM` (`dp_order_fulfillment`) to prove zero dropped records or silent duplication after CDC `INSERT`/`UPDATE`/`DELETE` batches.
* **Watermark / High-Water Mark Tracking:**
  * Store the latest processed `updated_at` and Parquet filename per entity to audit incremental CDC freshness and flag stale sources.

---

## Data Quality (DQ) & Referential Integrity Framework
Build a reusable DQ framework instead of scattering ad-hoc checks.

* **Generic Tests (Built-in):** `not_null`, `unique`, `accepted_values`, `relationships`.
* **Custom Generic Tests (`tests/generic/`):**
  * **`test_referential_integrity_active.sql`** — Checks that every foreign key (`orders.user_id`, `order_items.product_id`, `order_items.order_id`, `product_reviews.user_id`) resolves to an **active (`is_deleted = false`)** parent record, with optional `severity: warn` for historical orders tied to soft-deleted users.
  * **`test_valid_range.sql`** — Reusable min/max check (`rating BETWEEN 1 AND 5`, `quantity > 0`, `unit_price >= 0`).
  * **`test_no_future_timestamps.sql`** — Fails if any `updated_at` exceeds current UTC time.
  * **`test_freshness_sla.sql`** — Fails if max `updated_at` lags beyond a configurable threshold.
* **Singular Reconciliation Tests (`tests/`):**
  * `assert_order_total_matches_items.sql` — Fails if `ABS(fct_orders.total_amount - SUM(fct_order_items.line_total)) > 0.01`.
  * `assert_no_orphan_order_items_after_delete.sql` — Verifies that cascading soft deletes on `orders` left zero active child `order_items`.
* **Store Failures (`store_failures: true`):**
  * Persist failing test rows into a dedicated **`AUDIT_DQ`** schema and aggregate them into **`AUDIT.dq_scorecard`** (pass rate %, failed rules by severity, impacted data product).

---

## Jinja Macros to Showcase (`macros/`)
Include a clean, modular macro library demonstrating DRY engineering:

| Macro | Purpose |
| :--- | :--- |
| **`generate_schema_name.sql`** | Routes models to exact schemas (`RAW`, `SILVER`, `GOLD`, `PLATINUM`, `AUDIT`, `AUDIT_DQ`) without target prefixes. |
| **`deduplicate_cdc(source_ref, pk_col, ts_col)`** | Generates standardized `QUALIFY ROW_NUMBER() OVER (PARTITION BY {{ pk_col }} ORDER BY {{ ts_col }} DESC) = 1` + soft-delete filtering. |
| **`log_dbt_results(results)`** | Iterates over dbt's `results` object in an `on-run-end` hook to insert execution telemetry into `AUDIT.dbt_run_audit`. |
| **`reconcile_layers(upstream, downstream, key_col, metric_col)`** | Dynamically builds SQL comparing row counts and `SUM(metric_col)` between two layers and outputs variance. |
| **`safe_divide(numerator, denominator)`** | Reusable null-safe division macro to avoid division-by-zero across all Data Product KPIs. |
| **`pivot_metrics(column_name, values)`** | Dynamically pivots order statuses or categories into wide summary columns using a Jinja `for` loop. |

---

## Complex SQL Queries to Include (`analyses/` & `PLATINUM` Marts)
Create an `analyses/` folder (plus materialized models) showcasing senior-level SQL:
1. **Monthly Cohort Retention Matrix:** Group users by first-order month (`DATE_TRUNC('month', MIN(order_date))`) and calculate Month 0, Month 1, Month 2… retention % using CTEs and conditional aggregation.
2. **RFM Customer Segmentation:** Combine Recency, Frequency, and Monetary quartiles (`NTILE(4)`) into actionable segments (`Champions`, `Loyal`, `At Risk`, `Hibernating`).
3. **7-Day & 30-Day Rolling Revenue + MoM Growth:** Window frames (`ROWS BETWEEN 6 PRECEDING AND CURRENT ROW`) paired with `LAG()` for period-over-period growth %.
4. **Pareto (80/20) Product Contribution:** Cumulative revenue share per category using `SUM(rev) OVER (PARTITION BY category ORDER BY rev DESC) / SUM(rev) OVER (PARTITION BY category)`.
5. **Product Price Change Audit (SCD2):** Join `snp_products` with `fct_orders` / `dp_order_fulfillment` to compare order revenue *before* vs. *after* each historical price change.

---

## Documentation & Governance
* **YAML Documentation:** Document every `GOLD` mart and `PLATINUM` Data Product with owner metadata (`meta: { owner: "Data Engineering", sla: "Daily 06:00 UTC", domain: "Sales" }`), column descriptions, and DQ rules.
* **Exposures (`models/platinum/exposures.yml`):** Link each `dp_*` model to downstream consumers (e.g., DuckDB UI, Streamlit Dashboard, Executive KPI Report).
* **Lineage & Artifact Publishing:** Run `dbt docs generate && dbt docs serve` to verify an unbroken DAG across `RAW` → `SILVER` → `GOLD` → `PLATINUM` → `exposures`.

---

## Resume-Ready Summary
> **Governed Retail Data Products & CDC Analytics Platform (`project-callisto`)**
> * Architected a 4-layer contract-enforced **dbt Core** + **DuckDB** platform (`RAW` → `SILVER` → `GOLD` → `PLATINUM`) transforming streaming Kafka/SeaweedFS CDC events across 6 relational entities into star-schema marts and 3 versioned **Data Products** (`dp_customer_360`, `dp_order_fulfillment`, `dp_product_performance`) with SCD Type 2 snapshots and incremental `delete+insert` facts.
> * Built a reusable **Audit, Control & Data Quality framework** using `on-run-end` **Jinja hooks**, `store_failures` DQ scorecards, custom referential integrity macros, and automated cross-layer reconciliation tests.
> * Delivered advanced analytical SQL models including **RFM customer segmentation**, **monthly cohort retention**, **Pareto 80/20 product ranking**, and rolling window KPIs.

---

## Acceptance Criteria
* `dbt build` runs end-to-end (`seeds` → `silver` → `snapshots` → `gold` → `platinum` → `tests` → `on-run-end` audit hook) with zero errors.
* Intentional schema drift or negative quantity injected by `entity_producer.py` triggers contract violations or DQ failures logged in `AUDIT.dq_scorecard`.
* `dbt docs generate` renders a complete lineage graph across all 4 layers plus `AUDIT` controls and `exposures`.