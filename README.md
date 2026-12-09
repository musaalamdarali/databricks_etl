# Near-Real-Time Multi-Vendor E-Commerce Lakehouse

A simulated Indian marketplace whose data flows from a local Postgres database to a Databricks
lakehouse, entirely on free tiers.

```text
Python simulator ──► Postgres (Docker) ──► Debezium Server ──► Aiven Kafka ──► Databricks
        │                                                          ▲            bronze → silver → gold
        └────────── clickstream + seller events ───────────────────┘
```

How the pipeline works end to end is in [docs/PROJECT_PLAN.md](docs/PROJECT_PLAN.md); the design and the reasons behind it are in [docs/IMPLEMENT.md](docs/IMPLEMENT.md).

## Project layout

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

## What you need

- Docker (the commands below use `sudo docker`; drop `sudo` if your user is in the `docker` group)
- Python 3.10+ for the simulator, and Python 3.12 for the Databricks scripts
- An Aiven free-tier Kafka service with SASL enabled
- A Databricks Free Edition workspace and a personal access token (all APIs)

## 1. Configure

```bash
cp .env.example .env
mkdir -p certs
```

Fill in `.env`:

| Setting | Where to find it |
|---|---|
| `AIVEN_BOOTSTRAP_SERVERS` | Aiven console → service → Connection information → SASL (host and SASL port) |
| `AIVEN_SASL_PASSWORD` | Same page, `avnadmin` password |
| `DATABRICKS_HOST` | Workspace URL up to `.cloud.databricks.com` |
| `DATABRICKS_TOKEN` | Workspace → Settings → Developer → Access tokens |

Download the Aiven CA certificate from the same Aiven page and save it as `certs/ca.pem`.
`.env` and `certs/` are git-ignored; never commit them.

## 2. Install

```bash
python3 -m venv .venv && .venv/bin/pip install -r simulator/requirements.txt
python3.12 -m venv .venv-spark && .venv-spark/bin/pip install -r databricks/requirements-spark.txt
```

## 3. Start the local side

```bash
.venv/bin/python simulator/create_topics.py        # 4 Kafka topics, 2 partitions each
sudo docker compose up -d                          # Postgres on port 5433 + Debezium
.venv/bin/python simulator/seed_master_data.py     # sellers, products, customers (safe to re-run)
.venv/bin/python simulator/simulator.py            # Ctrl+C to stop
```

Simulator options: `--no-kafka` (database side only) and `--duration 120` (stop after 120 seconds).
Every behaviour rate is a setting in [simulator/config.py](simulator/config.py).

## 4. Check the local side

```bash
sudo docker compose ps                      # both running, postgres healthy
curl -s localhost:8080/q/health             # Debezium: "status": "UP"
sudo docker compose logs -f debezium        # follow the Debezium log
```

Replication lag (should stay well under 5 MB while Debezium is running):

```bash
sudo docker exec ecom-postgres psql -U ecom_user -d ecommerce -c \
  "SELECT active, wal_status, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS lag FROM pg_replication_slots;"
```

Disk reclamation: the simulator logs a line like
`purger: deleted 40 orders and 95 carts; disk 1.9 MB -> 0.6 MB` every 5 minutes. Table sizes:

```bash
sudo docker exec ecom-postgres psql -U ecom_user -d ecommerce -c \
  "SELECT relname, pg_size_pretty(pg_total_relation_size(oid)) FROM pg_class WHERE relname IN ('orders','order_items','carts') ORDER BY 1;"
```

## 5. Run the lakehouse jobs

From VS Code or a terminal (compute runs on Databricks serverless):

```bash
.venv-spark/bin/python databricks/ops/kafka_smoke_test.py                                # once: proves Databricks can reach Kafka
.venv-spark/bin/python databricks/run_sql.py databricks/sql/setup_unity_catalog.sql      # once: schemas and tables
.venv-spark/bin/python databricks/run_sql.py databricks/sql/dq_rules.sql                 # once, and after editing the rules
.venv-spark/bin/python databricks/pipeline/bronze.py                          # Kafka -> bronze
.venv-spark/bin/python databricks/pipeline/silver.py                          # bronze -> silver
.venv-spark/bin/python databricks/pipeline/gold.py   # silver -> gold
```

Bronze, silver and gold are the regular refresh; each processes only what is new and then stops.

| Layer | How it finds what is new |
|---|---|
| Bronze | Kafka offsets saved in the stream checkpoint |
| Silver (clickstream and database tables) | Delta Change Data Feed of the bronze tables; last bronze version applied is kept in `silver._cdf_progress` |
| Gold | Delta Change Data Feed of the silver tables; last silver version read is kept in `gold._cdf_progress`. Only the affected order lines, sessions, sellers and days are recalculated |

**Duplicates and late events.** Silver adds a clickstream event only if its `event_id` is not
already there, so duplicates are removed and a late event is kept however late it arrives. Gold
then recalculates the sessions and days that event belongs to. The simulator sends 1% of events
twice, 3% of events 15 to 45 minutes late and 0.3% of events 2 to 6 hours late
(`SIM_VERY_LATE_EVENT_RATE` changes the last rate).

The gold script ends by printing how many keys changed in that run. To rebuild gold in full, run
`TRUNCATE TABLE workspace.gold._cdf_progress` and then the gold script.

Change Data Feed is switched on for every bronze and silver table by the setup script. Delta then records
each inserted or updated row by table version, and each layer asks only for the changes after the
version it last read. Run silver and gold at least once a week: the change records are cleaned up
with old table files after about 7 days, and a layer that falls further behind needs a full rebuild.

## Running inside Databricks (scheduled job)

```bash
.venv-spark/bin/python databricks/ops/setup_secrets.py        # once: Kafka settings -> secret scope `ecom`
git push origin dev                                        # the jobs run the code on GitHub, branch dev
.venv-spark/bin/python databricks/ops/create_job.py           # creates or updates both jobs (schedules paused)
.venv-spark/bin/python databricks/ops/create_job.py --run     # same, then runs the refresh once and waits
```

- `ecom_lakehouse_refresh`: bronze → silver → gold → status, every 30 minutes.
- `ecom_lakehouse_maintenance`: OPTIMIZE and VACUUM, daily.
- Each task is retried twice, runs only if the previous one succeeded, and a failed run sends an email.
- Schedules start paused: unpause them in **Jobs & Pipelines** (or pass `--unpause`).
- After changing code, push to `dev`; the next run uses it.

## Other pipeline features

| Feature | Where | How to see it |
|---|---|---|
| Run log | `workspace.ops.pipeline_runs` | `.venv-spark/bin/python databricks/ops/pipeline_status.py` |
| History (SCD Type 2) | `silver.seller_offers_history`, `sellers_history`, `customer_addresses_history` | query below |
| Soft deletes | `_is_deleted`, `_deleted_at` on the ten master-data silver tables | `SELECT * FROM workspace.silver.customer_addresses WHERE _is_deleted` |
| Schema evolution | new source columns are added to silver automatically | `SELECT * FROM workspace.ops.schema_changes` |
| Maintenance | OPTIMIZE and VACUUM on every table | `.venv-spark/bin/python databricks/ops/table_maintenance.py` |
| PII masking | masks on `gold.dim_customers` (name, email, phone) | `.venv-spark/bin/python databricks/run_sql.py databricks/sql/governance.sql` (once, after the first gold run) |
| Unit tests | `tests/`, run by GitHub Actions on every push | `.venv-spark/bin/python -m pytest -q` |

```sql
-- Price history of one offer, and the price that was valid when each order line was placed
SELECT offer_id, offer_price, valid_from, valid_to, is_current
FROM workspace.silver.seller_offers_history WHERE offer_id = 1 ORDER BY valid_from;

SELECT f.order_item_id, f.ordered_at, f.unit_price, h.offer_price AS list_price_at_order
FROM workspace.gold.fact_order_items f
JOIN workspace.silver.seller_offers_history h
  ON h.offer_id = f.offer_id AND f.ordered_at >= h.valid_from
 AND (h.valid_to IS NULL OR f.ordered_at < h.valid_to)
LIMIT 20;
```

After changing `debezium/application.properties`, restart Debezium: `sudo docker compose restart debezium`.

## Rules that protect your data

- **Run the bronze script at least once a day while the simulator is running.** The simulator deletes old
  orders from Postgres once Debezium has sent them to Kafka, and Aiven's free tier keeps Kafka data
  for only a few days. Anything not read into bronze before it expires is gone.
- **Reset both Docker volumes together** with `sudo docker compose down -v`. Removing only one
  leaves Debezium's saved position and the Postgres replication slot out of step. After a reset,
  seed again; the lakehouse keeps its history.
- The purger skips its run and logs a warning whenever Debezium is stopped, behind by more than
  5 MB, or its replication slot is missing. That is the safety check working.

## Moving to a new Kafka service

If the Aiven service is replaced (for example the free service expired):

1. Put the new address and password in `.env` and the new certificate in `certs/ca.pem`.
2. `.venv/bin/python simulator/create_topics.py`
3. `sudo docker compose up -d --force-recreate debezium`
4. Delete the three `bronze_*` folders in the `workspace.bronze.checkpoints` volume. They hold
   positions in the old Kafka; without this the bronze script fails.

Silver and gold need no reset: they track progress by Delta table version, not by Kafka position.
Debezium continues from its saved position in Postgres and sends what it could not deliver.

## Data quality rules

Silver checks every new row before loading it. The rules are rows in the table
`workspace.dq.validation_rules`, not code, so a rule is added or changed without touching the pipeline.
They are kept in `databricks/sql/dq_rules.sql`; edit that file and run it again.

- `rule_sql` is a condition a good row satisfies, for example `quantity > 0`. A row fails when it is false or NULL.
- `action = quarantine`: the row goes to `workspace.dq.quarantine` (with the rules it failed and the raw message) and is not loaded.
- `action = warn`: the row is loaded and the failure is only counted.
- Every run writes one row per rule to `workspace.dq.results` (rows checked, rows failed, status).
- A rule that cannot be evaluated (wrong SQL, unknown action) is recorded with status `error` and skipped; the load continues.

Rules exist for `clickstream_events`, `orders` and `order_items`. Any of the other silver tables is
checked as soon as a rule names it in `target_table`.

When a newer version of an order is quarantined, silver keeps the last good version of that order.

The simulator produces failures for every rule: 5% of click events, new orders and new order items
carry one defect (`SIM_BAD_DATA_RATE` in `.env`, default `0.05`; `0` gives clean data). A bad order or
order item is corrected in Postgres in the same transaction, so CDC delivers the bad version
(quarantined or warned) followed by the good one (loaded). Bad click events are never corrected.

```sql
SELECT * FROM workspace.dq.results ORDER BY run_ts DESC, rule_id;
SELECT target_table, record_key, failed_rules, payload FROM workspace.dq.quarantine ORDER BY quarantined_at DESC;
```

## What to look at in Databricks

```sql
SELECT * FROM workspace.gold.agg_seller_scorecard ORDER BY gmv DESC;
SELECT * FROM workspace.gold.agg_funnel_conversion ORDER BY session_date DESC, sessions DESC;
-- Purged rows are kept: silver has every order ever created, Postgres only the recent ones.
SELECT count(*), max(order_id) FROM workspace.silver.orders;
-- Late events: how many arrived more than 1 hour after they happened.
SELECT count_if(unix_timestamp(kafka_timestamp) - unix_timestamp(event_ts) > 3600) AS over_1_hour_late,
       count(*) AS events
FROM workspace.silver.clickstream_events;
```

Simulated time is compressed (an order is delivered in minutes), so durations in gold are minutes
rather than days, and ROAS compares a few hours of revenue with a full day's ad spend.
