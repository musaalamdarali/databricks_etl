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
    spec = importlib.util.spec_from_file_location(path.stem, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="session")
def silver():
    return load("databricks/pipeline/silver.py")


@pytest.fixture(scope="session")
def gold():
    return load("databricks/pipeline/gold.py")


@pytest.fixture(scope="session")
def rules():
    """The rules in sql/dq_rules.sql as dicts."""
    import re

    text = (ROOT / "databricks" / "sql/dq_rules.sql").read_text()
    pattern = re.compile(r"\('(\w+)',\s*'(\w+)',\s*'(\w+)',\s*\"(.*?)\",\s*'(\w+)',\s*(true|false)\)")
    return [dict(zip(("rule_id", "target_table", "rule_name", "rule_sql", "action", "is_active"), m.groups()))
            for m in pattern.finditer(text)]
