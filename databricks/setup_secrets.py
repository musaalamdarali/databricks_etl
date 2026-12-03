"""Copy the Aiven Kafka settings from the local .env into the Databricks secret scope `ecom`.

Only needed for running the scripts INSIDE the workspace (Git folder or scheduled job), where
there is no .env file. Local runs through Databricks Connect read .env directly.

Usage:  python databricks/setup_secrets.py
"""
import os
from pathlib import Path

from databricks.sdk import WorkspaceClient
from dotenv import find_dotenv, load_dotenv

load_dotenv(find_dotenv(usecwd=True))
SCOPE = "ecom"


def main():
    client = WorkspaceClient(host=os.environ["DATABRICKS_HOST"], token=os.environ["DATABRICKS_TOKEN"])
    if SCOPE not in {scope.name for scope in client.secrets.list_scopes()}:
        client.secrets.create_scope(scope=SCOPE)
        print(f"Created secret scope '{SCOPE}'")

    ca_path = Path(os.getenv("AIVEN_CA_CERT_PATH", "./certs/ca.pem"))
    secrets = {
        "aiven_bootstrap_servers": os.environ["AIVEN_BOOTSTRAP_SERVERS"],
        "aiven_sasl_username": os.environ["AIVEN_SASL_USERNAME"],
        "aiven_sasl_password": os.environ["AIVEN_SASL_PASSWORD"],
        "aiven_ca_pem": ca_path.read_text(),
    }
    for key, value in secrets.items():
        client.secrets.put_secret(scope=SCOPE, key=key, string_value=value)
        print(f"Stored {SCOPE}/{key}")


if __name__ == "__main__":
    main()
