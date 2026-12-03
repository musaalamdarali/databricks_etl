"""Run a .sql file statement by statement through Databricks Connect.

Usage:  python databricks/run_sql.py databricks/01_setup_unity_catalog.sql
"""
import sys
import time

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


def statements(sql_text):
    """Split on semicolons at line ends, dropping full-line comments."""
    lines = [line for line in sql_text.splitlines() if not line.strip().startswith("--")]
    return [s.strip() for s in "\n".join(lines).split(";\n") if s.strip().rstrip(";").strip()]


def main(path):
    with open(path, encoding="utf-8") as handle:
        todo = statements(handle.read())
    for number, statement in enumerate(todo, start=1):
        statement = statement.rstrip(";")
        first_line = statement.splitlines()[0][:90]
        started = time.time()
        result = spark.sql(statement)
        if statement.upper().startswith("SELECT"):
            result.show(100, truncate=False)   # queries are printed; everything else just runs
        else:
            result.collect()
        print(f"[{number}/{len(todo)}] {first_line}  ({time.time() - started:.1f}s)")
    print(f"Done: {len(todo)} statements from {path}")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit(__doc__)
    main(sys.argv[1])
