"""Load the pipeline scripts as modules. None of them connects to Spark, Kafka or Postgres at import."""
import importlib.util
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "simulator"))
sys.path.insert(0, str(ROOT / "databricks"))


def load(relative_path):
    path = ROOT / relative_path
    spec = importlib.util.spec_from_file_location(path.stem.lstrip("0123456789_"), path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="session")
def silver():
    return load("databricks/03_silver_cdc_and_streams.py")


@pytest.fixture(scope="session")
def gold():
    return load("databricks/04_gold_star_schema_analytics.py")


@pytest.fixture(scope="session")
def rules():
    """The rules in 05_dq_rules.sql as dicts."""
    import re

    text = (ROOT / "databricks" / "05_dq_rules.sql").read_text()
    pattern = re.compile(r"\('(\w+)',\s*'(\w+)',\s*'(\w+)',\s*\"(.*?)\",\s*'(\w+)',\s*(true|false)\)")
    return [dict(zip(("rule_id", "target_table", "rule_name", "rule_sql", "action", "is_active"), m.groups()))
            for m in pattern.finditer(text)]
