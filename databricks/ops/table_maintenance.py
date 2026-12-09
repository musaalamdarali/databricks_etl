"""Table maintenance: compact small files (OPTIMIZE) and remove files no longer referenced (VACUUM).

Frequent small MERGEs leave many small files; OPTIMIZE rewrites them into fewer, larger ones (and
applies the tables' clustering). VACUUM then deletes files that are older than the retention period
(7 days) and no longer part of the table.

Safety: Silver and Gold read Change Data Feed, and VACUUM also removes change records older than
the retention period. If Silver or Gold has not completed a run in the last 6 days, VACUUM is
skipped so that the changes they have not read yet are not lost (use --force to vacuum anyway).

Run about once a day:  python databricks/ops/table_maintenance.py
Workspace:             job `ecom_lakehouse_maintenance` created by databricks/ops/create_job.py.
"""
import os
import sys
import time

# common.py is one folder up. Inside a Databricks job __file__ is not defined; the working directory is this folder.
HERE = os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else os.getcwd()
sys.path.insert(0, os.path.dirname(HERE))
from common import CATALOG, get_spark, pipeline_run  # noqa: E402

SCHEMAS = ["bronze", "silver", "gold", "dq", "ops"]
MAX_DAYS_SINCE_LAST_RUN = 6


def consumers_up_to_date(spark):
    """True when both CDF readers (Silver and Gold) completed a run recently."""
    rows = spark.sql(f"""
        SELECT layer, timestampdiff(HOUR, max(ended_at), current_timestamp()) / 24.0 AS days
        FROM {CATALOG}.ops.pipeline_runs WHERE status = 'success' AND layer IN ('silver', 'gold')
        GROUP BY layer""").collect()
    age = {r.layer: r.days for r in rows}
    late = [layer for layer in ("silver", "gold") if age.get(layer) is None or age[layer] > MAX_DAYS_SINCE_LAST_RUN]
    if late:
        print(f"VACUUM skipped: no successful {' / '.join(late)} run in the last {MAX_DAYS_SINCE_LAST_RUN} days. "
              f"Run the pipeline first, or use --force.")
    return not late


def main():
    spark = get_spark()
    with pipeline_run(spark, "maintenance") as run:
        vacuum = "--force" in sys.argv or consumers_up_to_date(spark)
        for schema in SCHEMAS:
            tables = [r.tableName for r in spark.sql(f"SHOW TABLES IN {CATALOG}.{schema}").collect()
                      if not r.isTemporary]
            for table in tables:
                name = f"{CATALOG}.{schema}.{table}"
                started = time.time()
                metrics = spark.sql(f"OPTIMIZE {name}").first().metrics
                if vacuum:
                    spark.sql(f"VACUUM {name}").collect()
                run["rows_read"] += 1
                print(f"  {schema}.{table:32} files compacted: {metrics.numFilesRemoved:>4} -> {metrics.numFilesAdded:<3} "
                      f"{'vacuumed' if vacuum else 'not vacuumed'}  ({time.time() - started:.1f}s)")


if __name__ == "__main__":
    main()
