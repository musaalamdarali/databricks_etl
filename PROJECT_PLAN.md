# Project Plan: How the E-Commerce Lakehouse Runs, End to End

This document explains the whole pipeline as it is built today: what generates the data, where it
is stored, how it travels, and which code runs each step. For setup commands see
[README.md](README.md); for design decisions and their reasons see [IMPLEMENT.md](IMPLEMENT.md).

## 1. The pipeline in one picture

```text
        LAPTOP (Docker + Python)                    CLOUD
 ┌──────────────────────────────────┐
 │ Simulator (4 threads)            │
 │   ├─ shopper clicks ─────────────┼──────────────┐
 │   ├─ seller events ──────────────┼──────────────┤
 │   └─ orders, payments, ... ──┐   │              ▼
 │                              ▼   │      ┌───────────────┐      ┌────────────────────────────┐
 │                         Postgres │      │  Aiven Kafka  │      │  Databricks (Spark, Delta) │
 │                              │   │      │   4 topics    │ ───► │  bronze → silver → gold    │
 │                              ▼   │      └───────────────┘      └────────────────────────────┘
 │                         Debezium ┼──────────────▲
 └──────────────────────────────────┘
```

There are two paths into Kafka:

- **Direct path:** the simulator sends clickstream and seller events straight to Kafka.
- **Database path:** the simulator writes business data to Postgres; Debezium reads every change
  from the Postgres log and sends it to Kafka.

Databricks then reads Kafka and builds three layers of tables: bronze (raw), silver (clean) and
gold (business).

## 2. Components at a glance

| Step | Component | Runs on | Code | Started by |
|---|---|---|---|---|
| Generate | Simulator | Laptop, Python | `simulator/simulator.py` | `.venv/bin/python simulator/simulator.py` |
| Store | Postgres 16 | Laptop, Docker | `postgres/schema.sql` | `sudo docker compose up -d` |
| Capture | Debezium Server 2.7 | Laptop, Docker | `debezium/application.properties` | `sudo docker compose up -d` |
| Transport | Aiven Kafka (free tier) | Cloud | `simulator/create_topics.py` | Always on |
| Bronze | Spark Structured Streaming | Databricks serverless | `databricks/02_bronze_kafka_ingestion.py` | Databricks job, or by hand |
| Silver | Spark SQL (`MERGE`) | Databricks serverless | `databricks/03_silver_cdc_and_streams.py` | Databricks job, or by hand |
| Gold | Spark SQL (`MERGE`) | Databricks serverless | `databricks/04_gold_star_schema_analytics.py` | Databricks job, or by hand |

The laptop side runs continuously. The Databricks side runs only when started; each run processes
what is new and then stops.

## 3. Simulator: what generates the data

**Code:** `simulator/simulator.py`, settings in `simulator/config.py`.
**Run:** `.venv/bin/python simulator/simulator.py` (Ctrl+C to stop).

Before the first run, `simulator/seed_master_data.py` fills Postgres with the starting catalogue:
50 sellers, 15 categories, 200 products, 500 variants, 1,200 seller offers with inventory, 2,000
customers, 20 promotions and daily marketing spend.

The simulator then runs four threads at the same time, each with its own database connection:

| Thread | What it simulates | Where the data goes |
|---|---|---|
| 1. Clickstream | Shoppers moving through a session: `session_start` → `search` → `view_item` → `add_to_cart` → `checkout_start` | Kafka topic `ecommerce.clickstream` (direct) |
| 2. Sellers | Price drops and increases, restocks, and which seller wins the buy box | Postgres (`seller_offers`, `inventory`) and Kafka topic `ecommerce.seller_events` |
| 3. Orders | A checked-out cart becomes an order, then is paid, shipped, delivered, and sometimes cancelled, returned, reviewed or raised as a support ticket | Postgres only |
| 4. Purger | Deletes finished orders from Postgres to keep the database small | Postgres only |

What makes the data realistic:

- **Traffic follows the clock in India:** 25% of peak at night, 100% from 18:00 to 23:00.
- **Sessions and orders are linked:** an order carries the `session_id` and `utm_source` of the
  session that created it, so clicks can be joined to sales.
- **Popular products sell more,** and most shoppers buy from the buy-box winner.
- **Data problems are injected on purpose:** 1% of clickstream events are sent twice, 3% arrive
  15 to 45 minutes late, and 0.3% arrive 2 to 6 hours late.
- **A rate limiter** keeps output to Kafka under 80 KB per second.

Rate at peak: about 22 clickstream events and 8 database changes per second.

## 4. Postgres: where business data is stored

**Code:** `postgres/schema.sql`. **Container:** `ecom-postgres`, on port 5433 of the laptop.

Postgres holds 20 business tables plus one small helper table:

| Group | Tables |
|---|---|
| Catalogue | `sellers`, `categories`, `products`, `product_variants`, `seller_offers`, `inventory` |
| Customers | `customers`, `customer_addresses` |
| Shopping | `promotions`, `carts`, `cart_items` |
| Orders | `orders`, `order_items`, `payments`, `shipments`, `seller_payouts` |
| After the sale | `returns_refunds`, `product_reviews`, `support_tickets` |
| Marketing | `marketing_spend` |
| Helper | `debezium_heartbeat` |

Postgres is the system of record for current activity only. The purger deletes an order (and its
related rows) once nothing more will happen to it, so the database stays a few megabytes in size.
The full history lives in the lakehouse.

Clickstream events are never stored in Postgres; they go straight to Kafka.

## 5. Debezium: how database changes are tracked

**Code:** `debezium/application.properties`. **Container:** `ecom-debezium`.
**Health check:** `curl -s localhost:8080/q/health`.

Debezium does not query the tables. It reads the Postgres write-ahead log, which records every
insert and update in order:

1. **First start:** it takes a snapshot, sending every existing row once.
2. **After that:** it follows the log through a replication slot named `debezium` and sends each
   new change within seconds.
3. **Position tracking:** Postgres remembers how far Debezium has confirmed (the slot), and Debezium
   saves its own position in a file on a Docker volume. After a restart or a Kafka outage it
   continues from where it stopped; nothing is skipped.
4. **Heartbeat:** every 10 seconds Debezium writes to `debezium_heartbeat` so its confirmed position
   keeps moving even when the business tables are quiet.

Two settings matter for the design:

- **Deletes are sent** (only truncates are skipped). Silver decides what a delete means: for
  master data (addresses, offers, sellers and the other tables the purger never touches) the row is
  marked deleted; for the ten tables the purger empties, the delete is ignored, so the lakehouse
  keeps every order.
- **All 20 tables go to one Kafka topic,** `ecom_cdc.all`, because the Aiven free tier allows only
  5 topics. Each message says which table it came from.

The purger checks the replication slot before deleting: it only purges when Debezium is connected
and less than 5 MB behind, so a row is never deleted before it has been sent.

Each message Debezium sends is JSON with the row after the change (`after`), the operation
(`c` create, `u` update, `r` snapshot read), the source table, and the log position (`lsn`).

## 6. Kafka: what is streamed

**Service:** Aiven for Apache Kafka, free tier. **Topics created by:** `simulator/create_topics.py`.

| Topic | Written by | Contents |
|---|---|---|
| `ecommerce.clickstream` | Simulator | One JSON message per shopper action |
| `ecommerce.seller_events` | Simulator | One JSON message per price change, restock or buy-box win |
| `ecom_cdc.all` | Debezium | One JSON message per row change, from all 20 tables |
| `__debezium-heartbeat.ecom_cdc` | Debezium | Heartbeat messages (not loaded into the lakehouse) |

Each topic has 2 partitions. Connections use SASL over SSL with the Aiven project certificate
(`certs/ca.pem`); the address and password are in `.env`.

Kafka is a buffer between the laptop and Databricks. Free-tier limits: 250 KiB per second, 5
topics, data kept for about 3 days, and the service is powered off (losing its data) if left idle.
That is why bronze must run at least once a day.

## 7. Bronze: raw data in Databricks

**Code:** `databricks/02_bronze_kafka_ingestion.py`
**Source:** the three Kafka data topics.
**Run:** `.venv-spark/bin/python databricks/02_bronze_kafka_ingestion.py`

| Kafka topic | Bronze table |
|---|---|
| `ecommerce.clickstream` | `workspace.bronze.clickstream_raw` |
| `ecommerce.seller_events` | `workspace.bronze.seller_events_raw` |
| `ecom_cdc.all` | `workspace.bronze.cdc_postgres_raw` |

- **What is stored:** the message exactly as received (`key`, `value` as text) plus the Kafka
  metadata (`topic`, `partition`, `offset`, `kafka_timestamp`) and the load time (`_ingested_at`).
  Nothing is parsed, filtered or deduplicated.
- **How it runs:** three Spark streams read Kafka with the `availableNow` trigger: read everything
  new, write it, stop.
- **How it knows what is new:** each stream keeps a checkpoint in the volume
  `workspace.bronze.checkpoints` with the last Kafka position it read.

Bronze is the permanent raw copy. If a later step has a bug, silver and gold can be rebuilt from it.

## 8. Silver: clean, current data

**Code:** `databricks/03_silver_cdc_and_streams.py` (Python that runs Spark SQL)
**Source:** the bronze tables.
**Run:** `.venv-spark/bin/python databricks/03_silver_cdc_and_streams.py`

Silver has two parts. Both take only the rows added to bronze since the last run, read through
Delta Change Data Feed. The last bronze version applied is kept in `workspace.silver._cdf_progress`.

**Part 1: clickstream** → `workspace.silver.clickstream_events`

- Parses the JSON into typed columns.
- Inserts an event only if its `event_id` is not already in the table (`MERGE`). This removes
  duplicates and keeps late events however late they arrive.
- Stamps each row with `_loaded_at`.

**Part 2: database changes** → 20 tables, one per Postgres table (for example
`workspace.silver.orders`)

- Splits the mixed `ecom_cdc.all` data by source table.
- Keeps the newest version of each row (highest log position, `lsn`).
- `MERGE`s into the silver table, updating a row only when the incoming version is newer.
- Stamps each row with `_merged_at`.

The result is the current state of every row ever created. Silver keeps orders that the purger has
already removed from Postgres, because deletes on those tables are ignored.

### Deletes (soft delete)

A delete arrives from Debezium as a message with `op = 'd'`. For the ten master-data tables
(`SOFT_DELETE_TABLES` in the script) silver keeps the row and sets `_is_deleted = true` and
`_deleted_at`, using the same "only if newer" rule as updates. Gold ignores a deleted address when
it picks a customer's city. The simulator produces real deletes: a customer removes a spare address
that no order uses.

### Schema evolution

Before merging a table, silver compares the fields in the incoming JSON with the columns of the
silver table. A field that is new is added with `ALTER TABLE ... ADD COLUMNS` and recorded in
`workspace.ops.schema_changes`. Example: `orders.gift_wrap` was added in Postgres after go-live and
appeared in `silver.orders` on the next run with no code change. Numbers, booleans and text get
their type from the JSON; decimals and timestamps arrive as text and are added as `STRING`. Gold
only uses a new column once its query is changed.

### History (SCD Type 2)

The silver tables above hold only the latest version of each row. For three tables every version
is also kept, in `silver.seller_offers_history`, `silver.sellers_history` and
`silver.customer_addresses_history`:

| Column | Meaning |
|---|---|
| `valid_from` | When this version started (time of the change in Postgres) |
| `valid_to` | When the next version replaced it; NULL for the current version |
| `is_current` | True for the latest version of the row |

A new version is recorded only when a tracked column changes (for an offer: `offer_price`,
`cost_price`, `is_active`), so an update that touches nothing of interest adds no row. One `MERGE`
inserts the new versions and closes the one they replace. History has its own progress marker
(`scd2` in `silver._cdf_progress`), so its first run rebuilt the full history from bronze.

Seller events stay in bronze; no silver table uses them yet.

### Data quality checks

Bronze stores messages exactly as received, so validation happens here, before each `MERGE`.

- **Rules are data, not code.** They are rows in `workspace.dq.validation_rules`
  (`rule_id, target_table, rule_name, rule_sql, action, is_active`), loaded from
  `databricks/05_dq_rules.sql`. `rule_sql` is a condition a good row satisfies, such as `quantity > 0`.
- **How they are applied.** Silver reads the active rules for the table, puts the new typed rows in
  a staging table (`silver._dq_batch`), and counts the rows failing each rule. A row fails when the
  condition is false or NULL.
- **Two actions.** `quarantine`: the row is written to `workspace.dq.quarantine` with the list of
  rules it failed and the raw message, and is left out of silver. `warn`: the row is loaded and counted.
- **Validation record.** Each run writes one row per rule to `workspace.dq.results`: rows checked,
  rows failed, and status (`passed`, `warned`, `quarantined`, `error`).
- **A bad rule cannot stop the load.** A rule with wrong SQL or an unknown action gets status
  `error` and is skipped.
- **Order of steps.** Rules run before deduplication. If the newest version of an order is bad, it is
  quarantined and the last good version stays in silver.
- **Coverage today:** 15 rules on `clickstream_events`, `orders` and `order_items`. A rule for any
  other silver table works without a code change. Checks across tables (for example, the customer of
  an order exists) are not included.

- **Test data for the rules.** The simulator gives 5% of click events, new orders and new order
  items one defect that breaks one rule (`SIM_BAD_DATA_RATE`, default `0.05`). A bad order or order
  item is written wrong and corrected in the same Postgres transaction, so CDC carries the bad
  version and then the good one. For this, four constraints are not enforced in Postgres
  (`orders.customer_id` and `order_items.order_id` may be NULL; `order_status` and `quantity` have no CHECK).

Run `.venv-spark/bin/python databricks/run_sql.py databricks/05_dq_rules.sql` once, and again after editing the rules.

## 9. Gold: business tables

**Code:** `databricks/04_gold_star_schema_analytics.py` (Python that runs Spark SQL)
**Source:** the silver tables.
**Run:** `.venv-spark/bin/python databricks/04_gold_star_schema_analytics.py`

| Gold table | One row per | Built from |
|---|---|---|
| `dim_sellers` | Seller | `silver.sellers` |
| `dim_customers` | Customer, with main address | `silver.customers`, `customer_addresses` |
| `dim_products_variants` | Product variant, with product and category | `silver.product_variants`, `products`, `categories` |
| `fact_order_items` | Order line: sales, discount share, commission, payout, delivery, return | `silver.order_items`, `orders`, `payments`, `shipments`, `seller_payouts`, `returns_refunds` |
| `fact_sessions` | Shopper session: funnel steps reached, orders, revenue | `silver.clickstream_events`, `orders` |
| `agg_seller_scorecard` | Seller: sales, cancellation, late delivery and return rates, rating, payout | `fact_order_items`, `dim_sellers`, `silver.product_reviews` |
| `agg_funnel_conversion` | Day and traffic source: funnel counts, conversion, return on ad spend | `fact_sessions`, `silver.marketing_spend` |

Gold is updated incrementally:

1. Change Data Feed is enabled on the silver tables, so Delta records every inserted or updated row
   by table version.
2. The script reads the last version processed for each silver table from `gold._cdf_progress` and
   asks Delta for the rows that changed after it (`table_changes`).
3. The order lines, sessions, sellers and days those rows affect are listed in `gold._changed_*`.
4. Only those are recalculated and `MERGE`d into the gold tables.
5. The versions read are saved last, so a failed run is simply repeated.

A late event is loaded now but belongs to an earlier time, so gold recalculates that earlier
session and day. The file ends by printing how many keys changed in the run.

## 10. How progress is tracked at each step

| Step | What it remembers | Where |
|---|---|---|
| Debezium | Position in the Postgres log | Replication slot `debezium` and a file on the `dbz_data` volume |
| Bronze | Last Kafka position per topic and partition | Stream checkpoints in the volume `workspace.bronze.checkpoints` |
| Silver | Last bronze table version applied (Change Data Feed) | `workspace.silver._cdf_progress` |
| Gold | Last silver table version read, per table (Change Data Feed) | `workspace.gold._cdf_progress` |

Every step can be run again safely: a repeated run finds nothing new and changes nothing.

## 11. Running the whole pipeline

From the project folder:

```bash
# Laptop side (once, then leave running)
sudo docker compose up -d                          # Postgres + Debezium
.venv/bin/python simulator/seed_master_data.py     # starting catalogue (safe to re-run)
.venv/bin/python simulator/simulator.py            # generate data; Ctrl+C to stop

# Databricks side (whenever fresh data is wanted, at least once a day)
.venv-spark/bin/python databricks/02_bronze_kafka_ingestion.py
.venv-spark/bin/python databricks/03_silver_cdc_and_streams.py
.venv-spark/bin/python databricks/04_gold_star_schema_analytics.py
```

One-time setup steps (topics, schemas, the Kafka connection test) are in [README.md](README.md).

Started from the laptop, the Spark work still runs on Databricks serverless compute; the laptop
only sends the instructions.

### Orchestration: the Databricks job

`databricks/create_job.py` creates two jobs in the workspace:

| Job | Tasks | Schedule |
|---|---|---|
| `ecom_lakehouse_refresh` | `bronze` → `silver` → `gold` → `status` | Every 30 minutes |
| `ecom_lakehouse_maintenance` | `maintenance` (OPTIMIZE and VACUUM) | Daily at 03:30 IST |

- The jobs take the code from the GitHub repository (branch `dev`), so what runs is what was pushed.
- A task starts only when the one before it succeeded, and is retried twice.
- Only one run at a time, so two runs never write the same tables together.
- A failed run emails the person who created the job.
- Kafka settings come from the Databricks secret scope `ecom` (`databricks/setup_secrets.py`).
- Both schedules are created paused. Unpause them in **Jobs & Pipelines** when the simulator and
  Kafka are running.

### Run log and freshness

Every script records its run in `workspace.ops.pipeline_runs`: a row with status `running` at the
start, then `success` or `failed` with rows read, rows written and the error text. The three layers
of one job run share a `run_id`. `databricks/07_pipeline_status.py` prints the latest run of each
layer and how old the newest data is in bronze, silver and gold, and marks anything older than the
limit as stale.

### Table maintenance

`databricks/06_table_maintenance.py` runs `OPTIMIZE` (merges the many small files left by frequent
MERGEs) and `VACUUM` (removes files older than 7 days that are no longer used) on every table.
VACUUM also removes old change records, so it is skipped when silver or gold has not completed a
run in the last 6 days.

### Governance: customer personal data

`databricks/08_governance.sql` puts column masks on `gold.dim_customers`: name, email and phone are
shown in full only to members of the account group `pii_readers`; everyone else sees `F***`,
`f***@example.com`, `******4803`. PII columns in silver and gold carry a `pii` tag. Analysts should
be given the gold schema only, because bronze and silver hold the raw values.

### Tests and CI

`tests/` holds unit tests that need no Spark, Kafka or Postgres: the quality-check logic (with a
stand-in for Spark), the SQL builders, the rule file, and the simulator's bad-data logic. GitHub
Actions (`.github/workflows/tests.yml`) runs them on every push and pull request.

## 12. One order, followed end to end

1. A shopper session produces click events; each goes to `ecommerce.clickstream`.
2. The shopper checks out. The orders thread writes rows to `orders`, `order_items` and `payments`
   in Postgres, carrying the session's `session_id`.
3. Debezium reads those inserts from the Postgres log and sends them to `ecom_cdc.all`.
4. Over the next minutes the order is shipped and delivered; each status change is an update in
   Postgres and another message in Kafka.
5. The order is closed, and a few minutes later the purger deletes it from Postgres.
6. Bronze loads all of those messages as raw rows, including the delete.
7. Silver keeps the latest version of the order and its lines. The purger's delete is ignored, so
   the order stays.
8. Gold adds the order lines to `fact_order_items`, updates the seller's scorecard, marks the
   session as converted in `fact_sessions`, and updates that day's funnel numbers.

## 13. Current status and known gaps

**Working and verified:**

- Data flows end to end on the current Aiven service.
- Every distinct event in bronze is in silver exactly once.
- Silver holds every order ever created, with no gaps.
- All seven gold tables match a full recalculation after incremental runs.

**Not done yet:**

- Seller events are loaded into bronze but not used in silver or gold.
- Rates above the current one have not been load-tested.
- `.env.example` is missing, although the README refers to it.

**Limits to remember:**

- Simulated time is compressed, so delivery times are minutes and return on ad spend is inflated.
- Kafka data is kept for about 3 days and is lost if Aiven powers the idle service off.
- Silver and gold must each run at least once a week, or the change records they read are cleaned up and a full rebuild is needed.
