"""Shared settings for the Databricks scripts: catalog name and Aiven Kafka connection options.

Secrets are read from environment variables when running locally (loaded from .env),
and from the Databricks secret scope `ecom` when running inside the workspace.

Secret scope keys: aiven_bootstrap_servers, aiven_sasl_username, aiven_sasl_password, aiven_ca_pem
"""
import os
from pathlib import Path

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
