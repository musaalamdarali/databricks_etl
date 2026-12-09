"""Silver: deduplicated clickstream, current state of the 20 Postgres tables, and their history.

Everything is an incremental batch job in plain Spark SQL. Each part reads only the Bronze rows
added since it last ran, through Delta Change Data Feed (last Bronze version applied is kept in
silver._cdf_progress).

Part 1 - Clickstream: parses the JSON and MERGEs into silver.clickstream_events on event_id. An event
that is already there is skipped, so duplicates are removed however far apart the copies arrive, and
a late event is kept however late it is. Every row gets _loaded_at, which is how Gold finds the new
events and recalculates the sessions and days they belong to.

Part 2 - CDC merge (current state):
  1. Stage the new Bronze rows.
  2. For each table: add any column that is new in the source (schema evolution), keep
     creates/updates/snapshot reads (op c/u/r), keep only the newest version of each primary key
     (highest Postgres LSN), cast the types, and MERGE. The MERGE only overwrites a row when the
     incoming LSN is newer, so replays are harmless.
  3. Apply deletes (op d) as soft deletes: the row stays, marked _is_deleted. Only for tables the
     simulator's purger never touches; the purger's clean-up of closed orders is ignored, so Silver
     keeps every order ever created.
  4. Save the Bronze version that was applied.

Part 3 - History (SCD Type 2): for seller_offers, sellers and customer_addresses, every version of
a row is kept in silver.<table>_history with valid_from, valid_to and is_current. A new version is
recorded only when one of the tracked columns changes.

Data quality: before the MERGEs of parts 1 and 2, the new rows are checked against the active rules
in dq.validation_rules (a table, so rules change without touching this code). Rows failing a
'quarantine' rule go to dq.quarantine instead of Silver; rows failing a 'warn' rule are loaded and
counted. Every rule's result for the run is written to dq.results.

Why not foreachBatch: it runs custom Python inside a server-side sandbox, which failed to start on
Databricks Free Edition when called through Databricks Connect. Plain SQL works in both modes.

Local:      python databricks/pipeline/silver.py
Workspace:  task `silver` of the job created by databricks/ops/create_job.py.
"""
import os
import sys

# common.py is one folder up. Inside a Databricks job __file__ is not defined; the working directory is this folder.
HERE = os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else os.getcwd()
sys.path.insert(0, os.path.dirname(HERE))
from common import CATALOG, RUN_ID, get_spark, pipeline_run  # noqa: E402

BRONZE = f"{CATALOG}.bronze"
SILVER = f"{CATALOG}.silver"
DQ = f"{CATALOG}.dq"
OPS = f"{CATALOG}.ops"

spark = None   # set in main()
RULES = {}     # target_table -> active rules, loaded in main()

# ---------------------------------------------------------------------------
# Incremental reads with Delta Change Data Feed (CDF)
# The Bronze tables have CDF enabled, so Delta itself records which rows each table version added.
# Silver remembers the last Bronze version it applied (silver._cdf_progress) and asks only for the
# rows added after it. Versions are exact: a commit is either fully included or not at all.
# ---------------------------------------------------------------------------
PROGRESS = f"{SILVER}._cdf_progress"


def new_bronze_rows(source, table):
    """Rows added to a Bronze table since Silver last read it.

    Returns (sql, version): `sql` selects the new rows, or is None when there are none;
    `version` is the Bronze version this run reads up to, to be saved once the rows are applied.
    """
    version = spark.sql(f"SELECT max(version) AS v FROM (DESCRIBE HISTORY {table})").first().v
    last = spark.sql(f"SELECT max(last_version) AS v FROM {PROGRESS} WHERE source = '{source}'").first().v
    if last is None:                       # first run: no change history to rely on, take the whole table
        return f"SELECT * FROM {table} VERSION AS OF {version}", version
    if last >= version:
        return None, version
    return (f"SELECT * FROM table_changes('{table}', {last + 1}, {version}) "
            f"WHERE _change_type = 'insert'"), version


def save_progress(source, version):
    spark.sql(f"""
        MERGE INTO {PROGRESS} AS t
        USING (SELECT '{source}' AS source, CAST({version} AS BIGINT) AS last_version) AS s
        ON t.source = s.source
        WHEN MATCHED THEN UPDATE SET t.last_version = s.last_version
        WHEN NOT MATCHED THEN INSERT (source, last_version) VALUES (s.source, s.last_version)
    """).collect()


# ---------------------------------------------------------------------------
# Data quality: rules are rows in dq.validation_rules, applied to the new rows before they are merged
# ---------------------------------------------------------------------------
DQ_STAGE = f"{SILVER}._dq_batch"
RESULT_SCHEMA = ("run_id STRING, target_table STRING, rule_id STRING, rule_name STRING, action STRING, "
                 "status STRING, rows_checked BIGINT, rows_failed BIGINT, error STRING")


def active_rules():
    rules = {}
    for rule in spark.sql(f"""
        SELECT rule_id, target_table, rule_name, rule_sql, action
        FROM {DQ}.validation_rules WHERE is_active ORDER BY rule_id
    """).collect():
        rules.setdefault(rule.target_table, []).append(rule)
    return rules


def check_quality(table, typed_sql, key):
    """Apply the table's rules to the new rows and return SQL selecting the rows allowed into Silver.

    `typed_sql` selects the new rows with their Silver column names and types, plus kafka_partition,
    kafka_offset, kafka_timestamp and _payload (the raw message). It is checked before deduplication,
    so a bad newest version of a row does not hide a good earlier one.
    A row fails a rule when rule_sql is false or NULL. A rule that cannot be evaluated (bad SQL,
    unknown action) is recorded with status 'error' and skipped; it never stops the load.
    """
    rules = RULES.get(table, [])
    if not rules:
        return typed_sql
    spark.sql(f"CREATE OR REPLACE TABLE {DQ_STAGE} AS {typed_sql}").collect()
    checked = spark.table(DQ_STAGE).count()

    results, usable = [], []
    for rule in rules:
        failed, error = None, None
        try:
            if rule.action not in ("quarantine", "warn"):
                raise ValueError(f"unknown action '{rule.action}' (use quarantine or warn)")
            failed = spark.sql(
                f"SELECT count(*) AS n FROM {DQ_STAGE} WHERE NOT COALESCE(({rule.rule_sql}), false)").first().n
            usable.append(rule)
        except Exception as problem:  # noqa: BLE001 - a broken rule must not break the pipeline
            error = str(problem).strip().splitlines()[0][:500]
        status = "error" if error else "passed" if failed == 0 else {"quarantine": "quarantined", "warn": "warned"}[rule.action]
        results.append((RUN_ID, table, rule.rule_id, rule.rule_name, rule.action, status, checked, failed, error))
        if status != "passed":
            detail = error if error else f"{failed} of {checked} rows"
            print(f"  DQ {table} {rule.rule_id} {rule.rule_name}: {status} - {detail}")

    (spark.createDataFrame(results, RESULT_SCHEMA).selectExpr("*", "current_timestamp() AS run_ts")
     .write.mode("append").saveAsTable(f"{DQ}.results"))

    blocking = [r for r in usable if r.action == "quarantine"]
    passes = " AND ".join(f"COALESCE(({r.rule_sql}), false)" for r in blocking) or "true"
    if any(r[5] == "quarantined" for r in results):
        failed_rules = ", ".join(
            f"CASE WHEN NOT COALESCE(({r.rule_sql}), false) THEN '{r.rule_id}' END" for r in usable)
        spark.sql(f"""
            MERGE INTO {DQ}.quarantine AS t
            USING (
              SELECT '{table}' AS target_table, kafka_partition, kafka_offset, kafka_timestamp,
                     CAST(`{key}` AS STRING) AS record_key,
                     filter(array({failed_rules}), x -> x IS NOT NULL) AS failed_rules,
                     _payload AS payload, current_timestamp() AS quarantined_at, '{RUN_ID}' AS run_id
              FROM {DQ_STAGE} WHERE NOT ({passes})
            ) AS s
            ON t.target_table = s.target_table AND t.kafka_partition = s.kafka_partition
               AND t.kafka_offset = s.kafka_offset AND t.kafka_timestamp = s.kafka_timestamp
            WHEN NOT MATCHED THEN INSERT *
        """).collect()
    return f"SELECT * FROM {DQ_STAGE} WHERE {passes}"


# ---------------------------------------------------------------------------
# Part 1: clickstream deduplication
# ---------------------------------------------------------------------------
CLICK_SCHEMA = (
    "event_id STRING, event_type STRING, session_id STRING, customer_id BIGINT, utm_source STRING, "
    "device STRING, city STRING, event_ts STRING, search_query STRING, offer_id BIGINT, variant_id BIGINT, "
    "seller_id BIGINT, price DOUBLE, quantity INT, cart_items INT"
)


def run_clickstream(run):
    new_rows, version = new_bronze_rows("clickstream", f"{BRONZE}.clickstream_raw")
    if new_rows is None:
        print("silver.clickstream_events: no new events.")
        return
    event_columns = [c.split()[0] for c in CLICK_SCHEMA.split(", ")]
    columns = event_columns + ["event_date", "kafka_partition", "kafka_offset", "kafka_timestamp", "_loaded_at"]

    # A message that is not valid JSON, or has an unreadable timestamp, becomes NULLs here and is
    # then caught by the rules instead of failing the run.
    good_rows = check_quality("clickstream_events", f"""
        SELECT e.* EXCEPT (event_ts), try_to_timestamp(e.event_ts) AS event_ts,
               partition AS kafka_partition, offset AS kafka_offset, kafka_timestamp, value AS _payload
        FROM (SELECT from_json(b.value, '{CLICK_SCHEMA}') AS e, b.* FROM ({new_rows}) b)
    """, key="event_id")

    result = spark.sql(f"""
        MERGE INTO {SILVER}.clickstream_events AS t
        USING (
          WITH first_copy AS (
            SELECT *, row_number() OVER (PARTITION BY event_id ORDER BY kafka_offset) AS rn
            FROM ({good_rows}) WHERE event_id IS NOT NULL AND event_ts IS NOT NULL
          )
          SELECT * EXCEPT (rn), CAST(event_ts AS DATE) AS event_date, current_timestamp() AS _loaded_at
          FROM first_copy WHERE rn = 1
        ) AS s
        ON t.event_id = s.event_id AND t.event_date = s.event_date
        WHEN NOT MATCHED THEN INSERT ({", ".join(columns)}) VALUES ({", ".join("s." + c for c in columns)})
    """).first()
    save_progress("clickstream", version)
    run["rows_read"] += spark.sql(f"SELECT count(*) AS n FROM ({new_rows})").first().n
    run["rows_written"] += result["num_inserted_rows"]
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
# Tables where a delete in Postgres is a real business event and is applied as a soft delete.
# The other ten are the ones the simulator's purger empties to save disk; their deletes are ignored.
SOFT_DELETE_TABLES = {"sellers", "categories", "products", "product_variants", "seller_offers", "inventory",
                      "customers", "customer_addresses", "promotions", "marketing_spend"}
SOFT_DELETE_COLUMNS = ["_is_deleted", "_deleted_at"]
META_COLUMNS = ["_lsn", "_op", "_source_ts", "_merged_at"] + SOFT_DELETE_COLUMNS
# Columns that do not exist in Postgres and are computed from other columns during the merge.
DERIVED_COLUMNS = {"orders": {"order_date": "CAST(created_at AS DATE)"}}
CDC_BATCH = f"{SILVER}._cdc_batch"


def cast_expression(field):
    """Debezium JSON value (read as text) -> Silver column type."""
    source = f"a.`{field.name}`"
    if field.dataType.typeName() == "date":
        return f"date_from_unix_date(CAST({source} AS INT)) AS `{field.name}`"   # Debezium sends days since 1970
    return f"CAST({source} AS {field.dataType.simpleString()}) AS `{field.name}`"  # decimals and ISO timestamps arrive as text


def stage_cdc(new_rows, target, tables=None):
    """Unpack the new Bronze CDC messages into a staging table."""
    only = "AND get_json_object(b.value, '$.source.table') IN ({})".format(
        ", ".join(f"'{t}'" for t in tables)) if tables else ""
    spark.sql(f"""
        CREATE OR REPLACE TABLE {target} AS
        SELECT b.partition, b.offset, b.kafka_timestamp, b._ingested_at AS ingested_at,
               get_json_object(b.value, '$.source.table') AS src_table,
               get_json_object(b.value, '$.op') AS op,
               COALESCE(CAST(get_json_object(b.value, '$.source.lsn') AS BIGINT), 0) AS lsn,
               CAST(get_json_object(b.value, '$.ts_ms') AS BIGINT) AS ts_ms,
               get_json_object(b.value, '$.after') AS after,
               get_json_object(b.value, '$.before') AS before
        FROM ({new_rows}) b
        WHERE b.value IS NOT NULL {only}
    """).collect()


def source_fields(target):
    """Columns of a Silver table that come from Postgres."""
    table = target.split(".")[-1]
    return [f for f in spark.table(target).schema.fields
            if f.name not in META_COLUMNS and f.name not in DERIVED_COLUMNS.get(table, {})]


def new_source_columns(inferred, existing):
    """Columns present in the incoming JSON but not in the Silver table: [(name, type)].

    Debezium sends decimals and timestamps as text, so those arrive as STRING; change the type by
    hand afterwards if needed. Nested values are kept as JSON text.
    """
    simple = {"bigint", "double", "boolean", "string"}
    return [(f.name, f.dataType.simpleString() if f.dataType.simpleString() in simple else "string")
            for f in inferred if f.name not in existing]


def evolve_schema(table):
    """Schema evolution: add columns that appeared in the source table since the last run."""
    target = f"{SILVER}.{table}"
    inferred = spark.sql(f"""
        SELECT schema_of_json_agg(after) AS s FROM {CDC_BATCH}
        WHERE src_table = '{table}' AND op IN ('c', 'u', 'r') AND after IS NOT NULL
    """).first().s
    if not inferred or not inferred.upper().startswith("STRUCT"):
        return
    incoming = spark.sql(f"SELECT from_json('{{}}', '{inferred}') AS x").schema["x"].dataType.fields
    existing = {f.name for f in spark.table(target).schema.fields}
    for name, data_type in new_source_columns(incoming, existing):
        spark.sql(f"ALTER TABLE {target} ADD COLUMNS (`{name}` {data_type})").collect()
        spark.sql(f"""INSERT INTO {OPS}.schema_changes VALUES
                      ('{table}', '{name}', '{data_type}', current_timestamp(), '{RUN_ID}')""").collect()
        print(f"  SCHEMA silver.{table}: new source column `{name}` added as {data_type}")


def merge_table(table):
    """Upsert the newest version of each changed row. Returns the number of rows written."""
    target = f"{SILVER}.{table}"
    key = PRIMARY_KEYS[table]
    evolve_schema(table)
    derived = DERIVED_COLUMNS.get(table, {})
    fields = source_fields(target)
    json_schema = ", ".join(f"`{f.name}` STRING" for f in fields)
    casts = ",\n               ".join(cast_expression(f) for f in fields)
    derived_sql = "".join(f", {expr} AS `{name}`" for name, expr in derived.items())
    if table in SOFT_DELETE_TABLES:
        derived_sql += ", false AS _is_deleted, CAST(NULL AS TIMESTAMP) AS _deleted_at"

    good_rows = check_quality(table, f"""
        SELECT {casts},
               lsn AS _lsn, op AS _op, timestamp_millis(ts_ms) AS _source_ts,
               partition AS kafka_partition, offset AS kafka_offset, kafka_timestamp,
               ingested_at AS _ingested_at, after AS _payload
        FROM (SELECT from_json(after, '{json_schema}') AS a, * FROM {CDC_BATCH}
              WHERE src_table = '{table}' AND op IN ('c', 'u', 'r') AND after IS NOT NULL)
    """, key=key)

    result = spark.sql(f"""
        MERGE INTO {target} AS t
        USING (
          WITH latest AS (
            SELECT *, row_number() OVER (PARTITION BY `{key}`
                                         ORDER BY _lsn DESC, _ingested_at DESC, kafka_offset DESC) AS rn
            FROM ({good_rows})
          )
          SELECT * EXCEPT (rn, kafka_partition, kafka_offset, kafka_timestamp, _ingested_at, _payload)
                 {derived_sql}, current_timestamp() AS _merged_at
          FROM latest WHERE rn = 1
        ) AS s
        ON t.`{key}` = s.`{key}`
        WHEN MATCHED AND s._lsn > t._lsn THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """).first()
    return result["num_affected_rows"]


def deletes_sql(batch, table, key):
    """One row per deleted primary key in the batch: key, LSN and time of the delete."""
    return f"""
        SELECT CAST(get_json_object(before, '$.{key}') AS BIGINT) AS `{key}`,
               max(lsn) AS _lsn, max(timestamp_millis(ts_ms)) AS _deleted_at
        FROM {batch} WHERE src_table = '{table}' AND op = 'd' AND before IS NOT NULL
        GROUP BY 1"""


def apply_deletes(table):
    """Soft delete: mark the row, keep its data. Returns the number of rows marked."""
    key = PRIMARY_KEYS[table]
    result = spark.sql(f"""
        MERGE INTO {SILVER}.{table} AS t
        USING ({deletes_sql(CDC_BATCH, table, key)}) AS s
        ON t.`{key}` = s.`{key}`
        WHEN MATCHED AND s._lsn > t._lsn THEN UPDATE SET
          t._is_deleted = true, t._deleted_at = s._deleted_at, t._lsn = s._lsn, t._op = 'd',
          t._merged_at = current_timestamp()
    """).first()
    return result["num_affected_rows"]


def run_cdc_merge(run):
    # 1. Stage everything in Bronze that Silver has not applied yet.
    new_rows, version = new_bronze_rows("cdc", f"{BRONZE}.cdc_postgres_raw")
    if new_rows is None:
        print("CDC merge: no new changes.")
        return
    stage_cdc(new_rows, CDC_BATCH)
    counts = spark.sql(f"""
        SELECT src_table, count_if(op IN ('c', 'u', 'r')) AS upserts, count_if(op = 'd') AS deletes
        FROM {CDC_BATCH} WHERE src_table IS NOT NULL GROUP BY src_table ORDER BY src_table
    """).collect()

    # 2 and 3. Merge table by table, then apply its deletes.
    for row in counts:
        table = row.src_table
        if table not in PRIMARY_KEYS:
            print(f"  skipping unknown table {table} ({row.upserts + row.deletes} changes)")
            continue
        notes = []
        if row.upserts:
            run["rows_written"] += merge_table(table)
            notes.append(f"{row.upserts} changes read")
        if row.deletes and table in SOFT_DELETE_TABLES:
            marked = apply_deletes(table)
            run["rows_written"] += marked
            notes.append(f"{marked} rows marked deleted")
        elif row.deletes:
            notes.append(f"{row.deletes} purge deletes ignored")
        run["rows_read"] += row.upserts + row.deletes
        print(f"  silver.{table}: {', '.join(notes)}")

    # 4. Save the Bronze version that was staged.
    save_progress("cdc", version)
    print(f"CDC merge: {sum(r.upserts + r.deletes for r in counts)} changes read across {len(counts)} tables.")


# ---------------------------------------------------------------------------
# Part 3: history (SCD Type 2)
# table -> the columns whose change starts a new version
# ---------------------------------------------------------------------------
HISTORY_TABLES = {
    "seller_offers": ["offer_price", "cost_price", "is_active"],
    "sellers": ["seller_tier", "commission_rate", "account_status"],
    "customer_addresses": ["address_type", "city", "state", "city_tier", "pincode"],
}
HISTORY_COLUMNS = ["_lsn", "valid_from", "valid_to", "is_current"]
SCD_BATCH = f"{SILVER}._scd_batch"


def history_merge_sql(table, key, columns, casts, json_schema, tracked):
    """One MERGE that inserts the new versions of each row and closes the version they replace.

    incoming  the changes in this batch, one row per (key, LSN)
    anchor    the newest version already stored for each key
    versions  the anchor followed by the incoming changes that are newer than it
    kept      a change is a new version only if a tracked column differs from the version before it
    Each kept row gets valid_to = valid_from of the next one; the last one stays open (is_current).
    """
    history = f"{SILVER}.{table}_history"
    cols = ", ".join(f"`{c}`" for c in columns)
    fingerprint = "hash({})".format(", ".join(f"`{c}`" for c in tracked))
    return f"""
        MERGE INTO {history} AS t
        USING (
          WITH incoming AS (
            SELECT {casts}, lsn AS _lsn, timestamp_millis(ts_ms) AS valid_from
            FROM (SELECT from_json(after, '{json_schema}') AS a, lsn, ts_ms,
                         row_number() OVER (PARTITION BY get_json_object(after, '$.{key}'), lsn ORDER BY offset) AS rn
                  FROM {SCD_BATCH}
                  WHERE src_table = '{table}' AND op IN ('c', 'u', 'r') AND after IS NOT NULL)
            WHERE rn = 1
          ),
          anchor AS (
            SELECT {cols}, _lsn, valid_from
            FROM (SELECT *, row_number() OVER (PARTITION BY `{key}` ORDER BY _lsn DESC) AS rn FROM {history})
            WHERE rn = 1
          ),
          versions AS (
            SELECT i.*, false AS _stored FROM incoming i
            LEFT JOIN anchor a ON a.`{key}` = i.`{key}`
            WHERE a.`{key}` IS NULL OR i._lsn > a._lsn
            UNION ALL
            SELECT a.*, true AS _stored FROM anchor a WHERE a.`{key}` IN (SELECT `{key}` FROM incoming)
          ),
          marked AS (
            SELECT *, {fingerprint} AS _now,
                   lag({fingerprint}) OVER (PARTITION BY `{key}` ORDER BY _lsn) AS _before
            FROM versions
          ),
          kept AS (SELECT * FROM marked WHERE _stored OR _before IS NULL OR _before <> _now)
          SELECT {cols}, _lsn, valid_from,
                 lead(valid_from) OVER (PARTITION BY `{key}` ORDER BY _lsn) AS valid_to
          FROM kept
        ) AS s
        ON t.`{key}` = s.`{key}` AND t._lsn = s._lsn
        WHEN MATCHED AND t.is_current AND s.valid_to IS NOT NULL THEN
          UPDATE SET t.valid_to = s.valid_to, t.is_current = false
        WHEN NOT MATCHED THEN
          INSERT ({cols}, _lsn, valid_from, valid_to, is_current)
          VALUES ({", ".join("s.`" + c + "`" for c in columns)}, s._lsn, s.valid_from, s.valid_to, s.valid_to IS NULL)"""


def run_history(run):
    new_rows, version = new_bronze_rows("scd2", f"{BRONZE}.cdc_postgres_raw")
    for table in HISTORY_TABLES:           # same Postgres columns as the Silver table, plus the validity range
        columns = ", ".join(f"`{f.name}`" for f in source_fields(f"{SILVER}.{table}"))
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {SILVER}.{table}_history CLUSTER BY ({PRIMARY_KEYS[table]}) AS
            SELECT {columns}, _lsn, _source_ts AS valid_from, _source_ts AS valid_to, true AS is_current
            FROM {SILVER}.{table} WHERE false""").collect()
    if new_rows is None:
        print("History: no new changes.")
        return
    stage_cdc(new_rows, SCD_BATCH, tables=HISTORY_TABLES)
    for table, tracked in HISTORY_TABLES.items():
        key = PRIMARY_KEYS[table]
        history = f"{SILVER}.{table}_history"
        fields = [f for f in spark.table(history).schema.fields if f.name not in HISTORY_COLUMNS]
        result = spark.sql(history_merge_sql(
            table, key, [f.name for f in fields],
            casts=", ".join(cast_expression(f) for f in fields),
            json_schema=", ".join(f"`{f.name}` STRING" for f in fields),
            tracked=tracked)).first()
        # A deleted row has no current version any more.
        closed = spark.sql(f"""
            MERGE INTO {history} AS t
            USING ({deletes_sql(SCD_BATCH, table, key)}) AS s
            ON t.`{key}` = s.`{key}` AND t.is_current
            WHEN MATCHED AND s._lsn > t._lsn THEN UPDATE SET t.valid_to = s._deleted_at, t.is_current = false
        """).first()["num_affected_rows"]
        run["rows_written"] += result["num_inserted_rows"]
        print(f"  silver.{table}_history: {result['num_inserted_rows']} new versions, "
              f"{result['num_updated_rows'] + closed} versions closed")
    save_progress("scd2", version)


def main():
    global spark, RULES
    spark = get_spark()
    with pipeline_run(spark, "silver") as run:
        RULES = active_rules()
        run_clickstream(run)
        run_cdc_merge(run)
        run_history(run)


if __name__ == "__main__":
    main()
