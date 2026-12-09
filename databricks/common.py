"""Shared settings for the Databricks scripts: catalog name and Aiven Kafka connection options.

Secrets are read from environment variables when running locally (loaded from .env),
and from the Databricks secret scope `ecom` when running inside the workspace.

Secret scope keys: aiven_bootstrap_servers, aiven_sasl_username, aiven_sasl_password, aiven_ca_pem
"""
import os
import sys
import uuid
from contextlib import contextmanager
from pathlib import Path

try:
    from dotenv import find_dotenv, load_dotenv

    load_dotenv(find_dotenv(usecwd=True))   # local runs; inside the workspace there is no .env
except ImportError:
    pass

SECRET_SCOPE = "ecom"
CATALOG = os.getenv("DATABRICKS_CATALOG", "workspace")

TOPIC_CLICKSTREAM = "ecommerce.clickstream"
TOPIC_SELLER_EVENTS = "ecommerce.seller_events"
TOPIC_CDC = "ecom_cdc.all"


def _setting(env_name, secret_key):
    value = os.getenv(env_name)
    if value:
        return value
    from databricks.sdk.runtime import dbutils  # only available inside the workspace

    return dbutils.secrets.get(SECRET_SCOPE, secret_key)


def _ca_pem():
    """Aiven project CA as PEM text: from the local file if present, otherwise from the secret scope."""
    path = Path(os.getenv("AIVEN_CA_CERT_PATH", "./certs/ca.pem"))
    for candidate in (path, Path(__file__).resolve().parent.parent / path):
        if candidate.is_file():
            return candidate.read_text()
    return _setting("AIVEN_CA_PEM", "aiven_ca_pem")


def kafka_options():
    """Options for spark.read / spark.readStream .format("kafka") against Aiven (SASL_SSL, SCRAM-SHA-256)."""
    username = _setting("AIVEN_SASL_USERNAME", "aiven_sasl_username")
    password = _setting("AIVEN_SASL_PASSWORD", "aiven_sasl_password")
    return {
        "kafka.bootstrap.servers": _setting("AIVEN_BOOTSTRAP_SERVERS", "aiven_bootstrap_servers"),
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "SCRAM-SHA-256",
        # Databricks ships a shaded Kafka client, hence the kafkashaded prefix.
        "kafka.sasl.jaas.config": (
            "kafkashaded.org.apache.kafka.common.security.scram.ScramLoginModule required "
            f'username="{username}" password="{password}";'
        ),
        "kafka.ssl.truststore.type": "PEM",
        "kafka.ssl.truststore.certificates": _ca_pem(),
    }


# ---------------------------------------------------------------------------
# Spark session: the same scripts run on a laptop (Databricks Connect) and inside the workspace
# ---------------------------------------------------------------------------
def get_spark():
    if "DATABRICKS_RUNTIME_VERSION" in os.environ:        # inside a Databricks job or notebook
        from pyspark.sql import SparkSession

        return SparkSession.builder.getOrCreate()
    from databricks.connect import DatabricksSession

    return DatabricksSession.builder.serverless(True).getOrCreate()


def arg_value(name, default=None):
    """Value of a `--name value` command-line argument."""
    if name in sys.argv and sys.argv.index(name) + 1 < len(sys.argv):
        return sys.argv[sys.argv.index(name) + 1]
    return default


# One id per pipeline run. The Databricks job passes its own run id to every task (--run-id), so
# Bronze, Silver and Gold of one run share it; a script started by hand gets a fresh one.
RUN_ID = arg_value("--run-id") or uuid.uuid4().hex
RUN_LOG = f"{CATALOG}.ops.pipeline_runs"


@contextmanager
def pipeline_run(spark, layer):
    """Record one layer's run in ops.pipeline_runs: a 'running' row at the start, the outcome at the end.

    Usage:  with pipeline_run(spark, "silver") as run:  ...  run["rows_read"] += n
    A failure is recorded with its error text and then raised again, so the job still fails.
    """
    spark.sql(f"""INSERT INTO {RUN_LOG} (run_id, layer, started_at, status)
                  VALUES (:run_id, :layer, current_timestamp(), 'running')""",
              args={"run_id": RUN_ID, "layer": layer}).collect()
    run = {"rows_read": 0, "rows_written": 0}
    status, error = "success", None
    try:
        yield run
    except BaseException as problem:
        status, error = "failed", (str(problem).strip() or type(problem).__name__)[:1000]
        raise
    finally:
        spark.sql(f"""UPDATE {RUN_LOG}
                      SET ended_at = current_timestamp(), status = :status, error = :error,
                          rows_read = :rows_read, rows_written = :rows_written
                      WHERE run_id = :run_id AND layer = :layer AND status = 'running'""",
                  args={"status": status, "error": error, "rows_read": int(run["rows_read"]),
                        "rows_written": int(run["rows_written"]), "run_id": RUN_ID, "layer": layer}).collect()
        print(f"[run {RUN_ID[:8]}] {layer}: {status}, read {run['rows_read']}, wrote {run['rows_written']}")
