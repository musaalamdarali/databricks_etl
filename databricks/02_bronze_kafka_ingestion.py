"""Bronze: land raw Kafka payloads from Aiven into Delta, with Kafka metadata.

Three streams, all in availableNow (drain and stop) mode to stay inside the Free Edition quota:
  ecommerce.clickstream   -> bronze.clickstream_raw
  ecommerce.seller_events -> bronze.seller_events_raw
  ecom_cdc.all            -> bronze.cdc_postgres_raw   (all Postgres tables, routed by Debezium)

Run this at least once a day: Aiven free-tier retention is short, and anything that expires
before it is read here is lost. If that ever happens the stream fails loudly (failOnDataLoss)
rather than skipping the gap silently.

Local:      python databricks/02_bronze_kafka_ingestion.py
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

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else os.getcwd())
from common import CATALOG, TOPIC_CDC, TOPIC_CLICKSTREAM, TOPIC_SELLER_EVENTS, kafka_options  # noqa: E402

CHECKPOINTS = f"/Volumes/{CATALOG}/bronze/checkpoints"

STREAMS = [
    (TOPIC_CLICKSTREAM, "clickstream_raw"),
    (TOPIC_SELLER_EVENTS, "seller_events_raw"),
    (TOPIC_CDC, "cdc_postgres_raw"),
]


def start_stream(topic, table):
    raw = (
        spark.readStream.format("kafka")
        .options(**kafka_options())
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
    )
    shaped = raw.selectExpr(
        "CAST(key AS STRING) AS key",
        "CAST(value AS STRING) AS value",
        "topic",
        "partition",
        "offset",
        "timestamp AS kafka_timestamp",
        "current_timestamp() AS _ingested_at",
    )
    return (
        shaped.writeStream.format("delta")
        .option("checkpointLocation", f"{CHECKPOINTS}/bronze_{table}")
        .trigger(availableNow=True)
        .toTable(f"{CATALOG}.bronze.{table}")
    )


queries = [(table, start_stream(topic, table)) for topic, table in STREAMS]
for table, query in queries:
    query.awaitTermination()
    if query.exception() is not None:
        raise query.exception()
    print(f"bronze.{table}: {spark.table(f'{CATALOG}.bronze.{table}').count()} rows total")
