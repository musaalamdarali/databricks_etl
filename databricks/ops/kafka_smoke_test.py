"""Step 0: prove that Databricks serverless compute can reach Aiven Kafka.

Reads a handful of records from each data topic with a plain batch read.
If this times out, Free Edition is blocking the Aiven endpoint and Bronze must use
the file-landing fallback (docs/IMPLEMENT.md, section 8) instead of the Kafka source.

Local:      python databricks/ops/kafka_smoke_test.py
Workspace:  run it as a one-off job task if needed.
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))   # databricks/, where common.py is
from common import TOPIC_CDC, TOPIC_CLICKSTREAM, TOPIC_SELLER_EVENTS, get_spark, kafka_options  # noqa: E402

spark = get_spark()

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
