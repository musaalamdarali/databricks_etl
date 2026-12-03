"""Step 0: prove that Databricks serverless compute can reach Aiven Kafka.

Reads a handful of records from each data topic with a plain batch read.
If this times out, Free Edition is blocking the Aiven endpoint and Bronze must use
the file-landing fallback (IMPLEMENT.md, section 8) instead of the Kafka source.

Local:      python databricks/00_kafka_smoke_test.py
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
from common import TOPIC_CDC, TOPIC_CLICKSTREAM, TOPIC_SELLER_EVENTS, kafka_options  # noqa: E402

for topic in (TOPIC_CDC, TOPIC_CLICKSTREAM, TOPIC_SELLER_EVENTS):
    df = (
        spark.read.format("kafka")
        .options(**kafka_options())
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )
    total = df.count()
    print(f"{topic}: {total} records readable from Databricks")
    df.selectExpr("partition", "offset", "timestamp", "substring(CAST(value AS STRING), 1, 120) AS value_start") \
        .orderBy("partition", "offset").limit(3).show(truncate=False)

print("Kafka smoke test passed: Databricks can read from Aiven Kafka.")
