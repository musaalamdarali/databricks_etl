# Near-Real-Time Multi-Vendor E-Commerce Lakehouse

A simulated Indian marketplace whose data flows from a local Postgres database to a Databricks
lakehouse, entirely on free tiers.

```text
Python simulator ──► Postgres (Docker) ──► Debezium Server ──► Aiven Kafka ──► Databricks
        │                                                          ▲            bronze → silver → gold
        └────────── clickstream + seller events ───────────────────┘
```

The full design and the reasons behind it are in [IMPLEMENT.md](IMPLEMENT.md).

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
.venv-spark/bin/python databricks/00_kafka_smoke_test.py                                # once: proves Databricks can reach Kafka
.venv-spark/bin/python databricks/run_sql.py databricks/01_setup_unity_catalog.sql      # once: schemas and tables
.venv-spark/bin/python databricks/02_bronze_kafka_ingestion.py                          # Kafka -> bronze
.venv-spark/bin/python databricks/03_silver_cdc_and_streams.py                          # bronze -> silver
.venv-spark/bin/python databricks/run_sql.py databricks/04_gold_star_schema_analytics.sql   # silver -> gold
```

Steps 02 to 04 are the regular refresh; each processes only what is new and then stops.

| Layer | How it finds what is new |
|---|---|
| Bronze | Kafka offsets saved in the stream checkpoint |
| Silver clickstream | Last bronze offset applied, kept in `silver._clickstream_checkpoint` |
| Silver database tables | Last bronze offset applied, kept in `silver._cdc_checkpoint` |
| Gold | Silver rows loaded since the time saved in `gold._watermark`; only the affected order lines, sessions, sellers and days are recalculated |

**Duplicates and late events.** Silver adds a clickstream event only if its `event_id` is not
already there, so duplicates are removed and a late event is kept however late it arrives. Gold
then recalculates the sessions and days that event belongs to. The simulator sends 1% of events
twice, 3% of events 15 to 45 minutes late and 0.3% of events 2 to 6 hours late
(`SIM_VERY_LATE_EVENT_RATE` changes the last rate).

Step 04 ends by printing how many keys changed in that run. To rebuild gold in full, run
`TRUNCATE TABLE workspace.gold._watermark` and then step 04. Do not run steps 03 and 04 at the
same time.

**In the Databricks UI:** link the GitHub repo as a Git folder (branch `dev`), run
`python databricks/setup_secrets.py` once locally to store the Aiven settings in the `ecom` secret
scope, then open and run the same files in order. This path has not been tested yet.

## Rules that protect your data

- **Run step 02 at least once a day while the simulator is running.** The simulator deletes old
  orders from Postgres once Debezium has sent them to Kafka, and Aiven's free tier keeps Kafka data
  for only a few days. Anything not read into bronze before it expires is gone.
- **Reset both Docker volumes together** with `sudo docker compose down -v`. Removing only one
  leaves Debezium's saved position and the Postgres replication slot out of step. After a reset,
  seed again; the lakehouse keeps its history.
- The purger skips its run and logs a warning whenever Debezium is stopped, behind by more than
  5 MB, or its replication slot is missing. That is the safety check working.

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
