"""Pipeline status: did the last runs succeed, and how fresh is the data in each layer?

Prints the latest run of every layer from ops.pipeline_runs, then the age of the newest data in
Bronze, Silver and Gold. With --strict the script fails (exit code 1) when the latest run of a layer
failed or data is older than --max-age-minutes (default 120), so a job can alert on it.

Run:  python databricks/ops/pipeline_status.py [--strict] [--max-age-minutes 120]
"""
import os
import sys

# common.py is one folder up. Inside a Databricks job __file__ is not defined; the working directory is this folder.
HERE = os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else os.getcwd()
sys.path.insert(0, os.path.dirname(HERE))
from common import CATALOG, arg_value, get_spark  # noqa: E402

# (layer, what, table, timestamp column): the newest value of the column says how fresh the table is.
FRESHNESS = [
    ("bronze", "click events landed", "bronze.clickstream_raw", "_ingested_at"),
    ("bronze", "database changes landed", "bronze.cdc_postgres_raw", "_ingested_at"),
    ("silver", "click events loaded", "silver.clickstream_events", "_loaded_at"),
    ("silver", "orders merged", "silver.orders", "_merged_at"),
    ("gold", "newest order line", "gold.fact_order_items", "ordered_at"),
    ("gold", "newest session event", "gold.fact_sessions", "last_event_at"),
]


def main():
    spark = get_spark()
    limit = int(arg_value("--max-age-minutes", "120"))
    problems = []

    print("Latest run per layer:")
    print(f"  {'layer':12}{'status':9}{'started':21}{'seconds':>8}{'read':>9}{'written':>9}  error")
    for r in spark.sql(f"""
        SELECT layer, status, date_format(started_at, 'yyyy-MM-dd HH:mm:ss') AS started,
               timestampdiff(SECOND, started_at, ended_at) AS seconds, rows_read, rows_written, error
        FROM {CATALOG}.ops.pipeline_runs
        QUALIFY row_number() OVER (PARTITION BY layer ORDER BY started_at DESC) = 1
        ORDER BY CASE layer WHEN 'bronze' THEN 1 WHEN 'silver' THEN 2 WHEN 'gold' THEN 3 ELSE 4 END""").collect():
        print(f"  {r.layer:12}{r.status:9}{r.started:21}{str(r.seconds if r.seconds is not None else '-'):>8}"
              f"{str(r.rows_read if r.rows_read is not None else '-'):>9}"
              f"{str(r.rows_written if r.rows_written is not None else '-'):>9}  {(r.error or '')[:80]}")
        if r.status != "success":
            problems.append(f"latest {r.layer} run is '{r.status}'")

    print(f"\nFreshness (limit {limit} minutes):")
    print(f"  {'layer':8}{'what':26}{'newest (UTC)':21}{'age (min)':>10}")
    query = " UNION ALL ".join(
        f"""SELECT {n} AS n, '{layer}' AS layer, '{what}' AS what,
                   date_format(max({column}), 'yyyy-MM-dd HH:mm:ss') AS newest,
                   timestampdiff(MINUTE, max({column}), current_timestamp()) AS age
            FROM {CATALOG}.{table}""" for n, (layer, what, table, column) in enumerate(FRESHNESS))
    for r in spark.sql(f"SELECT * FROM ({query}) ORDER BY n").collect():
        stale = r.age is None or r.age > limit
        print(f"  {r.layer:8}{r.what:26}{str(r.newest):21}{str(r.age):>10}{'  STALE' if stale else ''}")
        if stale:
            problems.append(f"{r.layer} '{r.what}' is {r.age} minutes old")

    print("\nAll good." if not problems else "\nProblems:\n  " + "\n  ".join(problems))
    if problems and "--strict" in sys.argv:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
