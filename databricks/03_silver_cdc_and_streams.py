"""Silver: deduplicated clickstream + current state of the 20 Postgres tables rebuilt from CDC.

Both parts are incremental batch jobs in plain Spark SQL.

Part 1 - Clickstream: takes the Bronze rows not processed before (tracked per Kafka partition in
silver._clickstream_checkpoint), parses the JSON, and MERGEs them into silver.clickstream_events on
event_id. An event that is already there is skipped, so duplicates are removed however far apart the
copies arrive, and a late event is kept however late it is. Every row gets _loaded_at, which is how
Gold finds the new events and recalculates the sessions and days they belong to.

Part 2 - CDC merge:
  1. Stage the Bronze rows that arrived since the last run (tracked per Kafka partition in
     silver._cdc_checkpoint).
  2. For each table: keep creates/updates/snapshot reads (op c/u/r), keep only the newest version of
     each primary key (highest Postgres LSN, then highest Kafka offset), cast the types, and MERGE.
     The MERGE only overwrites a row when the incoming LSN is newer, so replays are harmless.
  3. Advance the checkpoint.
Deletes never arrive (Debezium skips them), so purged rows stay in Silver.

Why not foreachBatch: it runs custom Python inside a server-side sandbox, which failed to start on
Databricks Free Edition when called through Databricks Connect. Plain SQL works in both modes.

Local:      python databricks/03_silver_cdc_and_streams.py
Workspace:  run this file from the Git folder.
"""
import os
import sys

try:
    from dotenv import find_dotenv, load_dotenv

    load_dotenv(find_dotenv(usecwd=True))
except ImportError:
    pass

try:
    spark  # Already initialized inside Databricks Workspace
except NameError:
    from databricks.connect import DatabricksSession

    spark = DatabricksSession.builder.serverless(True).getOrCreate()

from pyspark.sql.types import DateType  # noqa: E402

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else os.getcwd())
from common import CATALOG  # noqa: E402

BRONZE = f"{CATALOG}.bronze"
SILVER = f"{CATALOG}.silver"

# ---------------------------------------------------------------------------
# Part 1: clickstream deduplication
# ---------------------------------------------------------------------------
CLICK_SCHEMA = (
    "event_id STRING, event_type STRING, session_id STRING, customer_id BIGINT, utm_source STRING, "
    "device STRING, city STRING, event_ts STRING, search_query STRING, offer_id BIGINT, variant_id BIGINT, "
    "seller_id BIGINT, price DOUBLE, quantity INT, cart_items INT"
)


def run_clickstream():
    checkpoint = f"{SILVER}._clickstream_checkpoint"
    # Pin one version of Bronze so the rows merged and the checkpoint saved are exactly the same set.
    version = spark.sql(f"SELECT max(version) AS v FROM (DESCRIBE HISTORY {BRONZE}.clickstream_raw)").first().v
    bronze = f"{BRONZE}.clickstream_raw VERSION AS OF {version}"
    event_columns = [c.split()[0] for c in CLICK_SCHEMA.split(", ")]
    columns = event_columns + ["event_date", "kafka_partition", "kafka_offset", "kafka_timestamp", "_loaded_at"]

    result = spark.sql(f"""
        MERGE INTO {SILVER}.clickstream_events AS t
        USING (
          WITH parsed AS (
            SELECT from_json(b.value, '{CLICK_SCHEMA}') AS e, b.partition, b.offset, b.kafka_timestamp
            FROM {bronze} b
            LEFT JOIN {checkpoint} c ON c.partition = b.partition
            WHERE b.offset > COALESCE(c.last_offset, -1)
          ),
          typed AS (
            SELECT e.* EXCEPT (event_ts), to_timestamp(e.event_ts) AS event_ts,
                   partition AS kafka_partition, offset AS kafka_offset, kafka_timestamp
            FROM parsed
          ),
          first_copy AS (
            SELECT *, row_number() OVER (PARTITION BY event_id ORDER BY kafka_offset) AS rn
            FROM typed WHERE event_id IS NOT NULL AND event_ts IS NOT NULL
          )
          SELECT * EXCEPT (rn), CAST(event_ts AS DATE) AS event_date, current_timestamp() AS _loaded_at
          FROM first_copy WHERE rn = 1
        ) AS s
        ON t.event_id = s.event_id AND t.event_date = s.event_date
        WHEN NOT MATCHED THEN INSERT ({", ".join(columns)}) VALUES ({", ".join("s." + c for c in columns)})
    """).first()
    spark.sql(f"""
        MERGE INTO {checkpoint} AS t
        USING (SELECT partition, max(offset) AS last_offset FROM {bronze} GROUP BY partition) AS s
        ON t.partition = s.partition
        WHEN MATCHED AND s.last_offset > t.last_offset THEN UPDATE SET t.last_offset = s.last_offset
        WHEN NOT MATCHED THEN INSERT (partition, last_offset) VALUES (s.partition, s.last_offset)
    """).collect()
    print(f"silver.clickstream_events: {result['num_inserted_rows']} new events, "
          f"{spark.table(f'{SILVER}.clickstream_events').count()} rows total")


# ---------------------------------------------------------------------------
# Part 2: CDC merge
# ---------------------------------------------------------------------------
PRIMARY_KEYS = {
    "sellers": "seller_id", "categories": "category_id", "products": "product_id",
    "product_variants": "variant_id", "seller_offers": "offer_id", "inventory": "inventory_id",
    "customers": "customer_id", "customer_addresses": "address_id", "promotions": "promo_id",
    "carts": "cart_id", "cart_items": "cart_item_id", "orders": "order_id", "order_items": "order_item_id",
    "payments": "payment_id", "seller_payouts": "payout_id", "shipments": "shipment_id",
    "returns_refunds": "return_id", "product_reviews": "review_id", "support_tickets": "ticket_id",
    "marketing_spend": "spend_id",
}
META_COLUMNS = ["_lsn", "_op", "_source_ts", "_merged_at"]
# Columns that do not exist in Postgres and are computed from other columns during the merge.
DERIVED_COLUMNS = {"orders": {"order_date": "CAST(created_at AS DATE)"}}


def cast_expression(field):
    """Debezium JSON value (read as text) -> Silver column type."""
    source = f"a.`{field.name}`"
    if isinstance(field.dataType, DateType):
        return f"date_from_unix_date(CAST({source} AS INT)) AS `{field.name}`"   # Debezium sends days since 1970
    return f"CAST({source} AS {field.dataType.simpleString()}) AS `{field.name}`"  # decimals and ISO timestamps arrive as text


def merge_table(table):
    target = f"{SILVER}.{table}"
    key = PRIMARY_KEYS[table]
    derived = DERIVED_COLUMNS.get(table, {})
    source_fields = [f for f in spark.table(target).schema.fields
                     if f.name not in META_COLUMNS and f.name not in derived]
    json_schema = ", ".join(f"`{f.name}` STRING" for f in source_fields)
    casts = ",\n               ".join(cast_expression(f) for f in source_fields)
    derived_sql = "".join(f", {expr} AS `{name}`" for name, expr in derived.items())

    spark.sql(f"""
        MERGE INTO {target} AS t
        USING (
          WITH parsed AS (
            SELECT from_json(after, '{json_schema}') AS a, lsn, op, ts_ms, offset
            FROM {SILVER}._cdc_batch
            WHERE src_table = '{table}' AND op IN ('c', 'u', 'r') AND after IS NOT NULL
          ),
          latest AS (
            SELECT *, row_number() OVER (PARTITION BY a.`{key}` ORDER BY lsn DESC, offset DESC) AS rn
            FROM parsed
          ),
          typed AS (
            SELECT {casts},
                   lsn AS _lsn, op AS _op, timestamp_millis(ts_ms) AS _source_ts
            FROM latest WHERE rn = 1
          )
          SELECT * {derived_sql}, current_timestamp() AS _merged_at FROM typed
        ) AS s
        ON t.`{key}` = s.`{key}`
        WHEN MATCHED AND s._lsn > t._lsn THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """).collect()


def run_cdc_merge():
    # 1. Stage everything in Bronze that Silver has not applied yet.
    spark.sql(f"""
        CREATE OR REPLACE TABLE {SILVER}._cdc_batch AS
        SELECT b.partition, b.offset,
               get_json_object(b.value, '$.source.table') AS src_table,
               get_json_object(b.value, '$.op') AS op,
               COALESCE(CAST(get_json_object(b.value, '$.source.lsn') AS BIGINT), 0) AS lsn,
               CAST(get_json_object(b.value, '$.ts_ms') AS BIGINT) AS ts_ms,
               get_json_object(b.value, '$.after') AS after
        FROM {BRONZE}.cdc_postgres_raw b
        LEFT JOIN {SILVER}._cdc_checkpoint c ON c.partition = b.partition
        WHERE b.value IS NOT NULL AND b.offset > COALESCE(c.last_offset, -1)
    """).collect()

    counts = spark.sql(f"""
        SELECT src_table, count(*) AS n FROM {SILVER}._cdc_batch
        WHERE op IN ('c', 'u', 'r') GROUP BY src_table ORDER BY src_table
    """).collect()
    if not counts:
        print("CDC merge: no new changes.")
        return

    # 2. Merge table by table.
    for row in counts:
        if row.src_table not in PRIMARY_KEYS:
            print(f"  skipping unknown table {row.src_table} ({row.n} changes)")
            continue
        merge_table(row.src_table)
        print(f"  silver.{row.src_table}: applied {row.n} changes")

    # 3. Advance the checkpoint to exactly what was staged.
    spark.sql(f"""
        MERGE INTO {SILVER}._cdc_checkpoint AS t
        USING (SELECT partition, max(offset) AS last_offset FROM {SILVER}._cdc_batch GROUP BY partition) AS s
        ON t.partition = s.partition
        WHEN MATCHED THEN UPDATE SET t.last_offset = s.last_offset
        WHEN NOT MATCHED THEN INSERT (partition, last_offset) VALUES (s.partition, s.last_offset)
    """).collect()
    print(f"CDC merge: {sum(r.n for r in counts)} changes applied across {len(counts)} tables.")


run_clickstream()
run_cdc_merge()
