# Project Blueprint: Near-Real-Time Multi-Vendor E-Commerce Lakehouse

## 1. Project Overview & Goal
Build an end-to-end, multi-vendor e-commerce data engineering pipeline operating on **100% free-tier cloud infrastructure**:
- **Local Data Generation & CDC:** Dockerized PostgreSQL + Debezium Server + Multi-threaded Python Simulator.
- **Message Broker:** Aiven Cloud Kafka (Free Tier, `SASL_SSL` / `SCRAM-SHA-256`).
- **Processing & Lakehouse:** Apache Spark (Databricks Runtime + Photon) on Databricks Free Edition with Unity Catalog & Delta Lake Medallion Architecture, plus local IDE execution via **Databricks Connect**.
- **Local Storage Protection:** Automated WAL capping (`max_slot_wal_keep_size`), replication-slot health and lag verification (`pg_replication_slots`), and physical disk space reclamation (`DELETE` + `VACUUM FULL` with `skipped.operations=d` in Debezium).

**Freshness:** Spark jobs run in `availableNow` drain mode, so the lakehouse is as fresh as the job schedule (near-real-time, not continuous streaming).

### Free-tier constraints that shape the design
| Constraint | Consequence in this design |
|---|---|
| Aiven free Kafka: **5 topics, 2 partitions each**, no managed Kafka Connect | Debezium Server (no internal topics) + all CDC tables routed into **one** topic. Topic budget: 4 of 5 (see 3D). |
| Aiven free Kafka: throughput cap (docs say 125 KiB/s each way; marketing pages say 250) and fixed, short retention (about 3 days, unconfirmed) | Simulator is rate-limited; Debezium JSON schemas are disabled; Bronze job must run at least daily. |
| Databricks Free Edition: serverless only, daily quota, **outbound internet restricted to an unpublished allowlist** | Kafka reachability is tested first (Step 0). If blocked, use the file-landing fallback (Section 8). |
| Databricks Free Edition: default catalog is `workspace` (not `main`) | Catalog is configurable; default `workspace`. |

---

## 2. Target Repository Structure
Current layout:

```text
.
├── README.md                    # How to set up and run
├── .env.example                 # Template for Postgres, Aiven Kafka and Databricks settings (copy to .env)
├── docker-compose.yml           # Local Postgres 16 (logical WAL) + Debezium Server 2.7
├── certs/                       # Aiven project CA (ca.pem); never committed
├── docs/
│   ├── PROJECT_PLAN.md          # How the pipeline works, end to end
│   └── IMPLEMENT.md             # Design blueprint and the reasons behind each decision
├── postgres/
│   └── schema.sql               # Multi-vendor e-commerce tables
├── debezium/
│   └── application.properties   # Debezium Server: Postgres source -> Aiven Kafka sink
├── simulator/                   # Runs on the laptop
│   ├── config.py                # Settings: connections, rates, weights
│   ├── create_topics.py         # Creates the Kafka topics
│   ├── seed_master_data.py      # Sellers, products, offers, inventory, customers
│   ├── simulator.py             # Shoppers, sellers, order lifecycle, purger
│   └── requirements.txt
├── databricks/                  # Runs on Databricks (from the laptop or as a job)
│   ├── common.py                # Shared: catalog, Kafka options, Spark session, run log
│   ├── run_sql.py               # Runs a .sql file statement by statement
│   ├── requirements-spark.txt
│   ├── pipeline/                # The three layers, in run order
│   │   ├── bronze.py            # Kafka -> raw Delta tables (Structured Streaming, availableNow)
│   │   ├── silver.py            # Data quality, dedup, CDC merge, soft deletes, schema evolution, history
│   │   └── gold.py              # Star schema and scorecards, incremental
│   ├── sql/                     # Run with run_sql.py
│   │   ├── setup_unity_catalog.sql   # Schemas, volume, bronze and silver tables (once)
│   │   ├── dq_rules.sql              # Data quality rules (once, and after editing)
│   │   └── governance.sql            # PII masks and tags (once, after the first gold run)
│   └── ops/                     # Operating the pipeline
│       ├── kafka_smoke_test.py  # Proves Databricks can reach Kafka
│       ├── setup_secrets.py     # Kafka settings -> Databricks secret scope
│       ├── create_job.py        # Creates the Databricks jobs
│       ├── pipeline_status.py   # Last runs and data freshness
│       └── table_maintenance.py # OPTIMIZE and VACUUM
├── tests/                       # Unit tests (no Spark, Kafka or Postgres needed)
└── .github/workflows/tests.yml  # Runs the tests on every push
```

---

## 3. Infrastructure & Environment Configuration

### A. Environment Variables (`.env.example`)
```env
# Local PostgreSQL
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=ecommerce
POSTGRES_USER=ecom_user
POSTGRES_PASSWORD=ecom_password

# Aiven Cloud Kafka (SASL/SSL)
AIVEN_BOOTSTRAP_SERVERS=<your-service>.aivencloud.com:<SASL_PORT>
AIVEN_SASL_USERNAME=avnadmin
AIVEN_SASL_PASSWORD=<YOUR_AIVEN_PASSWORD>
AIVEN_SECURITY_PROTOCOL=SASL_SSL
AIVEN_SASL_MECHANISM=SCRAM-SHA-256
AIVEN_CA_CERT_PATH=./certs/ca.pem          # Aiven project CA, downloaded from the Aiven console

# Simulator limits (keep under the Aiven free-tier throughput cap)
SIM_MAX_KAFKA_KB_PER_SEC=80
PURGE_ENABLED=true
PURGE_MIN_AGE_MINUTES=5

# Databricks
DATABRICKS_CATALOG=workspace
# Optional: Local VS Code -> Databricks Spark Execution (Databricks Connect)
DATABRICKS_HOST=https://<YOUR_DATABRICKS_WORKSPACE_URL>
DATABRICKS_TOKEN=<YOUR_DATABRICKS_PAT>
DATABRICKS_SERVERLESS_COMPUTE_ID=auto
```

### B. `docker-compose.yml` Specifications
1. **`postgres` (`postgres:16-alpine`)**:
   - Mount `./postgres/schema.sql` to `/docker-entrypoint-initdb.d/schema.sql`.
   - **Named volume `pgdata`** for `/var/lib/postgresql/data`.
   - Start command flags to support Debezium CDC and prevent disk exhaustion:
     - `-c wal_level=logical`
     - `-c max_slot_wal_keep_size=512MB`
     - `-c autovacuum_naptime=10s`
     - `-c autovacuum_vacuum_scale_factor=0.05`
2. **`debezium` (`quay.io/debezium/server:2.7`)**:
   - Depends on `postgres` healthcheck. Connects to Postgres at hostname `postgres` (not `localhost`).
   - Mount `./debezium/application.properties` into `/debezium/conf/`, `./certs` read-only into `/certs`, and a **named volume `dbz_data`** at `/debezium/data` (file-based offsets).
   - Expose port `8080` (health endpoint `/q/health`).
   - Pass Aiven and Postgres credentials as environment variables; the properties file references them as `${VAR}`.
   - **Reset rule:** `pgdata` and `dbz_data` must always be deleted together (`docker compose down -v`). Deleting only one leaves the stored offset and the replication slot out of sync.

### C. `debezium/application.properties` Specifications
Debezium Server replaces Kafka Connect because Connect needs 3 internal topics, which does not fit the 5-topic limit.

**Source (`debezium.source.*`)**
- `connector.class`: `io.debezium.connector.postgresql.PostgresConnector`
- `plugin.name`: `pgoutput`
- `slot.name`: `debezium` *(set explicitly; the purger queries this name)*
- `publication.autocreate.mode`: `filtered`
- `topic.prefix`: `ecom_cdc`
- `decimal.handling.mode`: `string` *(money stays exact; Silver casts to `DECIMAL(18,2)`)*
- **`skipped.operations`: `t`** *(deletes are captured; Silver soft-deletes master data and ignores the purger's deletes on the ten purged tables, so it still retains every order; business cancellations use `UPDATE order_status = 'CANCELLED'`)*
- `table.include.list`: all 20 public transactional and master tables (not `debezium_heartbeat`).
- `heartbeat.interval.ms`: `10000` and `heartbeat.action.query`: `INSERT INTO public.debezium_heartbeat (id, ts) VALUES (1, now()) ON CONFLICT (id) DO UPDATE SET ts = now()` *(keeps `confirmed_flush_lsn` advancing when WAL comes from `VACUUM FULL` or other non-captured activity; without it the purger's lag check never clears)*
- `offset.storage.file.filename`: `/debezium/data/offsets.dat`, `offset.flush.interval.ms`: `5000`

**Single-topic routing (`debezium.transforms.*`)**
- `transforms`: `route`
- `route.type`: `io.debezium.transforms.ByLogicalTableRouter`
- `route.topic.regex`: `ecom_cdc\.public\.(.*)`
- `route.topic.replacement`: `ecom_cdc.all`
- The router adds the source table to the message key, so per-row ordering is preserved within a partition. Silver reads the table name from `source.table`.

**Format**
- `debezium.format.key`: `json`, `debezium.format.value`: `json`, with `schemas.enable=false` for both *(embedded schemas would multiply message size against the throughput cap)*.

**Sink (`debezium.sink.*`)**
- `type`: `kafka`
- `kafka.producer.bootstrap.servers`, `security.protocol=SASL_SSL`, `sasl.mechanism=SCRAM-SHA-256`, `sasl.jaas.config` using `org.apache.kafka.common.security.scram.ScramLoginModule`
- `kafka.producer.ssl.truststore.type=PEM`, `kafka.producer.ssl.truststore.location=/certs/ca.pem`
- `kafka.producer.key.serializer` / `value.serializer`: `org.apache.kafka.common.serialization.StringSerializer`

### D. Kafka Topic Budget (`simulator/create_topics.py`)
Topics are created explicitly (do not rely on auto-creation), 2 partitions each:

| # | Topic | Producer |
|---|---|---|
| 1 | `ecommerce.clickstream` | Simulator Worker 1 |
| 2 | `ecommerce.seller_events` | Simulator Worker 2 |
| 3 | `ecom_cdc.all` | Debezium Server (all tables) |
| 4 | `__debezium-heartbeat.ecom_cdc` | Debezium Server heartbeats |
| 5 | *(spare)* | |

All Kafka clients (simulator, topic script) set `ssl.ca.location` to `AIVEN_CA_CERT_PATH`.

---

## 4. Wide-Angle E-Commerce Data Model (`postgres/schema.sql`)
Implement a normalized multi-vendor marketplace schema of **20 captured tables across 6 domains** (Indian market localization: INR currency, GSTINs, Indian cities/tiers, UPI/COD/Card payments, Delhivery/BlueDart couriers).

Conventions: money columns are `NUMERIC(18,2)`; all timestamp columns are `TIMESTAMPTZ` (Debezium emits them as ISO-8601 strings).

1. **Catalog & Sellers:**
   - `sellers` (`seller_id` PK, `business_name`, `gstin`, `seller_tier`, `commission_rate`, `warehouse_city`, `warehouse_state`, `rating`, `account_status`, `onboarded_at`, `updated_at`)
   - `categories` (`category_id` PK, `category_name`, `parent_category_id`)
   - `products` (`product_id` PK, `category_id` FK, `product_name`, `brand`, `base_mrp`, `created_at`)
   - `product_variants` (`variant_id` PK, `product_id` FK, `sku_code`, `color`, `size`, `weight_grams`)
   - `seller_offers` (`offer_id` PK, `seller_id` FK, `variant_id` FK, `offer_price`, `cost_price`, `is_buy_box_winner`, `is_active`, `updated_at`)
   - `inventory` (`inventory_id` PK, `offer_id` FK, `seller_id` FK, `variant_id` FK, `stock_on_hand`, `reserved_stock`, `updated_at`)
2. **Customers:**
   - `customers` (`customer_id` PK, `full_name`, `email`, `phone`, `loyalty_segment`, `acquisition_channel`, `created_at`)
   - `customer_addresses` (`address_id` PK, `customer_id` FK, `address_type`, `city`, `state`, `city_tier`, `pincode`)
3. **Promotions & Carts:**
   - `promotions` (`promo_id` PK, `promo_code`, `discount_type`, `discount_value`, `min_order_value`, `is_active`)
   - `carts` (`cart_id` PK, `customer_id` FK, `cart_status` [`ACTIVE`, `CONVERTED`, `ABANDONED`], `updated_at`)
   - `cart_items` (`cart_item_id` PK, `cart_id` FK, `offer_id` FK, `quantity`, `added_at`)
4. **Orders & Financial Ledger:**
   - `orders` (`order_id` PK, `customer_id` FK, `address_id` FK, `promo_id` FK, **`session_id`**, **`utm_source`**, `order_status` [`CREATED`, `CONFIRMED`, `PARTIALLY_SHIPPED`, `DELIVERED`, `CANCELLED`], `gross_amount`, `discount_amount`, `net_amount`, `shipping_city`, `shipping_state`, `created_at`, `updated_at`, **`closed_at`** NULL)
     - `session_id` / `utm_source` link the order to its clickstream session (needed for the Gold funnel).
     - `closed_at` is set by Worker 3 only when the whole lifecycle is finished (see 5B); it is the purger's only eligibility signal.
   - `order_items` (`order_item_id` PK, `order_id` FK, `offer_id` FK, `seller_id` FK, `variant_id` FK, `quantity`, `unit_price`, `commission_fee`, `item_status` [`PENDING_PACK`, `PACKED`, `SHIPPED`, `DELIVERED`, `RETURN_REQUESTED`, `RETURNED`], `updated_at`)
   - `payments` (`payment_id` PK, `order_id` FK, `payment_method` [`UPI`, `CREDIT_CARD`, `DEBIT_CARD`, `COD`, `WALLET`], `payment_status` [`INITIATED`, `SUCCESS`, `FAILED`, `REFUNDED`], `gateway_name`, `paid_at`)
   - `seller_payouts` (`payout_id` PK, `seller_id` FK, `order_item_id` FK, `net_payout_amount`, `payout_status` [`PENDING`, `PROCESSED`, `HELD`], `settled_at`)
5. **Logistics & Post-Sale CRM:**
   - `shipments` (`shipment_id` PK, `order_item_id` FK, `seller_id` FK, `courier_partner`, `awb_number`, `sla_breached`, `shipped_at`, `delivered_at`)
   - `returns_refunds` (`return_id` PK, `order_item_id` FK, `return_reason`, `refund_amount`, `refund_status`, `requested_at`)
   - `product_reviews` (`review_id` PK, `order_item_id` FK, `customer_id` FK, `variant_id` FK, `seller_id` FK, `rating`, `review_text`, `created_at`)
   - `support_tickets` (`ticket_id` PK, `order_item_id` FK, `customer_id` FK, `seller_id` FK, `issue_category`, `ticket_status`, `resolution_time_mins`, `created_at`)
6. **Marketing:**
   - `marketing_spend` (`spend_id` PK, `spend_date`, `utm_source`, `spend_amount`) — daily ad spend per channel, required for ROAS.

**Not captured by CDC:** `debezium_heartbeat` (`id` PK, `ts`) — written by Debezium's heartbeat query only.

---

## 5. Multi-Worker Python Simulator (`simulator/`)

### A. Master Seeder (`seed_master_data.py`)
- Idempotently populates initial realistic Indian marketplace entities if tables are empty:
  - 50 `sellers` across major Indian hubs (Ahmedabad, Bengaluru, Mumbai, Delhi, Surat, Jaipur).
  - 15 `categories`, 200 `products`, 500 `product_variants`, 1,200 competing `seller_offers` (multiple sellers per variant), and initial `inventory`.
  - 2,000 `customers` with `customer_addresses` and 20 `promotions`.
  - `marketing_spend` rows for each `utm_source` (the simulator's Worker 1 appends one row per source per day).

### B. Multi-Threaded Streamer (`simulator.py`)
Runs **4 concurrent daemon threads**. **Each thread owns its own Postgres connection and uses normal transactions** — there is no global write lock; Postgres handles concurrency. Workers retry on lock timeouts and serialization errors. A shared token-bucket limiter keeps total Kafka output under `SIM_MAX_KAFKA_KB_PER_SEC`. The main thread handles shutdown and flushes the Kafka producer.

1. **Worker 1 — Direct Clickstream & Funnel Producer (`ecommerce.clickstream` Kafka topic):**
   - Simulates realistic user session state machines (`session_start` -> `search` -> `view_item` -> `add_to_cart` -> `checkout_start`).
   - Every event carries `event_id`, `session_id`, `customer_id`, `utm_source` and `event_ts`.
   - Sessions that reach `checkout_start` are handed to Worker 3 (in-memory queue) so the resulting order stores the same `session_id` and `utm_source`.
   - Injects realistic data engineering edge cases: 3% late-arriving events (timestamps delayed by 15–45 mins), 0.3% very late events (2–6 hours, like a phone that was offline; rate set by `SIM_VERY_LATE_EVENT_RATE`) and 1% duplicate `event_id` messages to test Databricks Silver deduplication.
2. **Worker 2 — Seller Portal & Buy-Box Telemetry (`ecommerce.seller_events` Kafka topic + Postgres updates):**
   - Simulates dynamic seller price drops, inventory restocks, and flips `is_buy_box_winner` in `seller_offers` when a seller undercuts competitors (the flip is a single transaction across the competing offers).
   - **Postgres is the source of truth:** commit the transaction first, then publish the telemetry event. The event is at-least-once and may be missing after a crash; the CDC stream is authoritative.
3. **Worker 3 — Order-to-Payout Lifecycle Engine (Postgres CDC):**
   - Creates multi-item orders (spanning multiple sellers in one checkout), decrements `inventory.stock_on_hand`, creates `payments`, and transitions existing orders through `CONFIRMED` -> `PACKED` -> `SHIPPED` -> `DELIVERED` / `CANCELLED` / `RETURNED` + `seller_payouts` + `product_reviews` + `support_tickets`.
   - **Closing an order:** sets `orders.closed_at = now()` only when nothing further will happen to it: the order is `CANCELLED`, or it is `DELIVERED` and the simulated return/review window has passed, every return is resolved, every ticket is closed and every payout is `PROCESSED` or `HELD`. Worker 3 never touches an order after closing it.
4. **Worker 4 — Physical Disk Cleanup & Lag-Safe Purger:**
   - Runs every 5 minutes on its own autocommit connection (`VACUUM FULL` cannot run inside a transaction). Skipped entirely when `PURGE_ENABLED=false`.
   - Slot check: `SELECT wal_status, pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) FROM pg_replication_slots WHERE slot_name = 'debezium';`
   - **Proceeds only if all hold:** exactly one row is returned, `wal_status` is not `lost` / `unreserved`, the lag is not NULL, and the lag is < 5 MB. No row, a lost slot or a NULL lag means "do not purge" and logs a warning.
   - Deletes orders with `closed_at < now() - PURGE_MIN_AGE_MINUTES` and their child rows (`order_items`, `payments`, `shipments`, `returns_refunds`, `product_reviews`, `support_tickets`, `seller_payouts`) in one transaction.
   - Also deletes finished carts (`CONVERTED` / `ABANDONED`) and their `cart_items` of the same age, since they are never touched again and would otherwise grow without limit.
   - `PURGE_REQUIRE_SLOT=false` skips the slot check for local testing without Debezium only.
   - Executes `VACUUM FULL` on the purged tables to physically shrink OS disk files. Each table is locked exclusively while it is rewritten; other workers simply wait or retry.
   - **Scope of the guarantee:** this check proves events reached Kafka, not Bronze. Kafka retention on the free tier is short, so the Bronze job (7B) must run at least daily or purged rows can be lost for good.

---

## 6. Apache Spark Integration & Execution Modes

### A. Built-In Databricks Runtime (Cloud Execution)
- Apache Spark (backed by Databricks Runtime & the Photon vectorized engine) is natively integrated inside Databricks Free Edition—no external Spark cluster installation or Delta Lake JAR setup is required when running inside Databricks notebooks or workflows.
- The Spark Structured Streaming jobs (Bronze) MUST use **`.trigger(availableNow=True)`** (micro-batch drain mode) to stay within Databricks Free Edition daily serverless compute quotas.
- Kafka authentication inside Spark MUST use Databricks' shaded Kafka client class: `kafkashaded.org.apache.kafka.common.security.scram.ScramLoginModule`.
- Kafka TLS inside Spark: `kafka.ssl.truststore.type=PEM` and `kafka.ssl.truststore.certificates=<CA PEM text>`. The PEM text and the SASL password come from a Databricks secret scope (`ecom`) in the workspace, or from `.env` when running locally.
- **Catalog:** every script resolves the catalog from `DATABRICKS_CATALOG` (default `workspace`). Python scripts read the env var; SQL scripts start with a single `USE CATALOG workspace;` line and use two-part names. Below, `{catalog}` stands for that value.
- Schedule `02` and `03` as one Databricks Job that runs **at least once a day**.

### B. Local VS Code Integration (`Databricks Connect`)
- Provide `databricks/requirements-spark.txt` containing `databricks-connect>=15.4.0` and `python-dotenv` so developers can write and execute PySpark code locally in VS Code while delegating compute to Databricks Serverless.
- Every Python script in `databricks/` must include a dual-mode SparkSession initializer:
  ```python
  import os
  from dotenv import load_dotenv

  load_dotenv()
  try:
      spark  # Already initialized inside Databricks Workspace
  except NameError:
      from databricks.connect import DatabricksSession
      spark = DatabricksSession.builder.serverless(True).getOrCreate()
  ```
- Avoid custom Python that runs on the server (`foreachBatch`, Python UDFs): its sandbox failed to start on Free Edition. Use Spark SQL / DataFrame operations only.
- Local Spark work uses a separate Python 3.12 virtual environment (`.venv-spark`) with `databricks-connect` 19.x; shared settings live in `databricks/common.py`, and `databricks/run_sql.py` runs the `.sql` files locally.

---

## 7. Databricks Delta Lake Medallion Pipelines (`databricks/`)

### 0. Connectivity Gate (`databricks/ops/kafka_smoke_test.py`)
- A batch `spark.read.format("kafka")` of a few records from `ecommerce.clickstream`. **Run this before building anything else in this section.** If it times out, Free Edition is blocking the Aiven endpoint; switch Bronze to the fallback in Section 8.

### A. Unity Catalog & Storage Setup (`databricks/sql/setup_unity_catalog.sql`)
- Creates `{catalog}.bronze`, `{catalog}.silver`, and `{catalog}.gold` schemas plus `/Volumes/{catalog}/bronze/checkpoints` for streaming state.
- Defines Delta tables with **Liquid Clustering (`CLUSTER BY`)** on high-cardinality filter keys (`seller_id`, `order_date`, `customer_id`). `order_date` is a derived column (`CAST(created_at AS DATE)`), not a source column.

### B. Bronze Layer (`databricks/pipeline/bronze.py`)
- **Stream 1 (Direct Events):** Reads `ecommerce.clickstream` and `ecommerce.seller_events` from Aiven Kafka and appends raw JSON payloads + Kafka metadata (`topic`, `partition`, `offset`, `timestamp`) into `{catalog}.bronze.clickstream_raw` and `{catalog}.bronze.seller_events_raw`.
- **Stream 2 (Unified Debezium CDC):** Subscribes to the single topic `ecom_cdc.all` and appends raw key/value + Kafka metadata into `{catalog}.bronze.cdc_postgres_raw`.

### C. Silver Layer (`databricks/pipeline/silver.py`)
- **Clickstream Deduplication:** an incremental batch job in plain Spark SQL. It takes the Bronze rows not processed before (read through Delta Change Data Feed: `table_changes` on the Bronze table from the last version applied, kept in `silver._cdf_progress`, to the current version), parses the JSON, keeps one copy per `event_id`, and runs `MERGE INTO {catalog}.silver.clickstream_events ... ON event_id WHEN NOT MATCHED THEN INSERT`. *Reason for a MERGE instead of a watermarked stream: a watermark removes duplicates only within its time limit and silently drops events that are later than it; the MERGE has no time limit, so one mechanism covers both.*
- **Late-arriving data:**
  - *Clickstream:* a late event is new to Silver whenever it arrives, so the MERGE inserts it however late it is.
  - *Effect on Gold:* a late event is a new row in Silver whenever it arrives, so the next Gold run recalculates its session and the funnel day it belongs to, including a past day.
  - *Database changes out of order:* handled by the LSN comparison in the CDC merge. An order line that arrives before its order is added to `fact_order_items` in the run where the order arrives.
- **CDC State Reconstruction (`MERGE INTO`):** an incremental batch job in plain Spark SQL (no `foreachBatch`). *Reason: `foreachBatch` runs custom Python in a server-side sandbox, and that sandbox failed to start on Free Edition through Databricks Connect (`ISOLATION_STARTUP_FAILURE`), tested 2026-12-02.*
  1. Stages the Bronze rows not yet applied, read through Delta Change Data Feed from the last Bronze version applied (`{catalog}.silver._cdf_progress`; a table version, not a Kafka offset, because offsets restart from zero if the Kafka service is recreated), into `{catalog}.silver._cdc_batch`, extracting `after`, `op`, `source.table`, `source.lsn` and `ts_ms`.
  2. For each of the **20** tables: filters to `op IN ('c', 'u', 'r')`, keeps the row with the highest `source.lsn` per primary key (tie-break: Kafka `offset`; `ts_ms` is **not** used because all changes in one transaction share it), and casts types (decimal strings to `DECIMAL`, ISO-8601 strings to `TIMESTAMP`, epoch-day integers to `DATE`).
  3. Executes Delta `MERGE INTO {catalog}.silver.<table>` storing `_lsn`, with `WHEN MATCHED AND s._lsn > t._lsn THEN UPDATE` and `WHEN NOT MATCHED THEN INSERT`, so replays never overwrite newer state.
  4. Advances the checkpoint to exactly what was staged.
- **Config-driven data quality:** rules are rows in `{catalog}.dq.validation_rules` (`rule_id, target_table, rule_name, rule_sql, action, is_active`), seeded from `databricks/sql/dq_rules.sql`. Before each MERGE, `check_quality()` stages the new typed rows in `{catalog}.silver._dq_batch` and evaluates every active rule for the table (a row fails when `rule_sql` is false or NULL).
  - `action = 'quarantine'`: failing rows are written to `{catalog}.dq.quarantine` (keyed by Kafka partition, offset and timestamp, with `failed_rules` and the raw payload) and excluded from the MERGE. `action = 'warn'`: rows are loaded and counted.
  - One row per rule per run is appended to `{catalog}.dq.results` (`rows_checked`, `rows_failed`, `status`).
  - A rule that fails to evaluate is recorded with status `error` and skipped, so a bad rule never stops the load.
  - Rules run before deduplication, so a quarantined newer version leaves the last good version in Silver.
  - The simulator injects failures for all 15 rules: `BAD_DATA_RATE` (env `SIM_BAD_DATA_RATE`, default 0.05) of click events, new orders and new order items get one defect. Orders and order items are corrected in the same transaction (bad version, then good version, both captured by CDC). `postgres/schema.sql` therefore leaves `orders.customer_id`, `orders.order_status`, `order_items.order_id` and `order_items.quantity` unenforced.
- **Soft deletes:** `op = 'd'` events mark the row (`_is_deleted`, `_deleted_at`) in the ten tables of `SOFT_DELETE_TABLES`; deletes on the ten purged tables are ignored.
- **Schema evolution:** `evolve_schema()` infers the fields of the incoming `after` JSON (`schema_of_json_agg`), adds missing columns to the Silver table and logs them in `{catalog}.ops.schema_changes`.
- **SCD Type 2:** `run_history()` maintains `seller_offers_history`, `sellers_history`, `customer_addresses_history` (`valid_from`, `valid_to`, `is_current`) with one MERGE per table; a new version only when a tracked column changes; own progress source `scd2`.
- **Run log:** every script wraps its work in `pipeline_run()` (`common.py`), which writes `{catalog}.ops.pipeline_runs`; `databricks/ops/pipeline_status.py` reports last runs and freshness.
- **Maintenance / governance / orchestration / tests:** `databricks/ops/table_maintenance.py`, `databricks/sql/governance.sql` (column masks + PII tags on `gold.dim_customers`), `databricks/ops/create_job.py` (Databricks jobs from Git source, serverless), `tests/` + `.github/workflows/tests.yml`.

### D. Gold Layer Dimensional Star Schema (`databricks/pipeline/gold.py`)
- **Dimensions:** `{catalog}.gold.dim_sellers`, `{catalog}.gold.dim_customers`, `{catalog}.gold.dim_products_variants`. These reflect current state only; history is kept in the Silver `*_history` tables (SCD Type 2).
- **Facts:** `{catalog}.gold.fact_sessions` (one row per clickstream session: funnel steps reached, orders and revenue) and `{catalog}.gold.fact_order_items` (line-item GMV, discount amount, platform commission fee, net seller payout, and shipment SLA breach flag).
  - Order-level `discount_amount` is allocated to line items pro rata: `discount * (quantity * unit_price) / gross_amount`.
- **Business Scorecards & Funnel Views:**
  - `{catalog}.gold.agg_seller_scorecard` (cancellation rate, SLA breach %, return rate, average review rating, total net payout).
  - `{catalog}.gold.agg_funnel_conversion` (session-to-order conversion by `utm_source`, calculated from `gold.fact_sessions`, which joins `silver.clickstream_events` to `silver.orders` on `session_id`; ROAS = attributed `net_amount` / `marketing_spend.spend_amount` per `utm_source` and day).
- **Incremental refresh (no full rebuilds):**
  1. The query that defines each Gold table is written once, in `GOLD_QUERIES` in `databricks/pipeline/gold.py`. No views are used.
  2. Change Data Feed is enabled on every Bronze and Silver table (`delta.enableChangeDataFeed`). The script reads, per Silver table, the last version processed (`gold._cdf_progress`) and selects the rows inserted or updated since then with `table_changes`; on the first run it takes the whole table.
  3. `gold._changed_*` tables list the keys touched by those rows (for example an order line changes when the line, its order, payment, shipment, payout or return changes).
  4. Each table is `MERGE`d from its defining query filtered to those keys. Aggregates are recalculated only for the affected sellers and days.
  5. The watermark is saved last, so a failed run is repeated in full by the next one; every `MERGE` is safe to repeat.
  - Versions are exact, so Silver may write while Gold runs. `TRUNCATE TABLE gold._cdf_progress` forces a full refresh. Change records are removed with old files after about 7 days, so each layer must run at least weekly.

---

## 8. Fallback if Databricks Cannot Reach Kafka
Only build this if `databricks/ops/kafka_smoke_test.py` fails.
- Add `bridge/kafka_to_volume.py`: a local Python consumer (consumer group with committed offsets) that reads the three data topics, writes newline-delimited JSON batches (value + topic/partition/offset/timestamp), and uploads them to `/Volumes/{catalog}/bronze/landing/<topic>/` with the Databricks SDK Files API. Offsets are committed only after a successful upload.
- `databricks/pipeline/bronze.py` then uses Auto Loader (`cloudFiles`, `availableNow=True`) on the landing folders instead of the Kafka source. Bronze table shapes, Silver and Gold are unchanged.
- In this mode the bridge must run at least daily, for the same retention reason as the Bronze job.

---

## 9. Execution Order & Verification Checklist for Claude Code
0. **Gate checks (before any pipeline code):** create the Aiven service, download `ca.pem`, run `create_topics.py`, produce a few test messages, and run `databricks/ops/kafka_smoke_test.py`. Confirm the current Aiven free-tier throughput and retention figures in the Aiven console. Decide Kafka source vs. Section 8 fallback.
1. **Infrastructure & Database:** Generate `.env.example`, `.gitignore`, `docker-compose.yml`, `postgres/schema.sql`, and `debezium/application.properties`.
2. **Data Simulation Engine:** Generate `simulator/requirements.txt`, `simulator/config.py`, `simulator/create_topics.py`, `simulator/seed_master_data.py`, and `simulator/simulator.py`.
3. **Spark & Databricks Medallion:** Generate `databricks/requirements-spark.txt` and all Medallion scripts (`00` through `04`) with dual-mode `DatabricksSession` support.
4. **Documentation & Runbook:** Generate `README.md` with step-by-step terminal commands to start Docker, check Debezium Server health and the replication slot, launch the simulator, verify replication lag / disk reclamation in Postgres, and execute the Spark Medallion jobs both in Databricks UI and locally via VS Code. Include the volume reset rule (3B) and the "run Bronze at least daily" rule (5B).
5. **End-to-end verification:**
   - Row-count reconciliation: orders ever created in Postgres (max `order_id`) equals `COUNT(*)` in `{catalog}.silver.orders` after a full drain, even after purges.
   - Duplicate `event_id` count in `silver.clickstream_events` is zero and late events are present.
   - Stopping Debezium makes the purger skip (lag grows); restarting it lets the purger resume.
   - Table file sizes in Postgres shrink after a purge cycle (`pg_total_relation_size`).
