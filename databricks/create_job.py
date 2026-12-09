"""Create (or update) the Databricks jobs that run the pipeline inside the workspace.

  ecom_lakehouse_refresh      bronze -> silver -> gold -> status, every 30 minutes
  ecom_lakehouse_maintenance  OPTIMIZE and VACUUM, once a day

The jobs read the code straight from the Git repository (branch `dev`), so what runs is what is
pushed. Each task runs on serverless compute, is retried twice, and starts only when the task
before it succeeded. A failed run sends an email to the user who created the job.
Both schedules are created PAUSED: start them in the Jobs UI (or with --unpause) when the simulator
and Kafka are running, otherwise they only burn free-tier quota.

Before the first run:  python databricks/setup_secrets.py   (Kafka settings -> secret scope `ecom`)

Usage:  python databricks/create_job.py [--unpause] [--run]
        --run starts the refresh job once and waits for the result.
"""
import os
import sys

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import compute, jobs

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import common  # noqa: E402,F401  (loads .env)

GIT_URL = os.getenv("PIPELINE_GIT_URL", "https://github.com/musaalamdarali/databricks_etl")
GIT_BRANCH = os.getenv("PIPELINE_GIT_BRANCH", "dev")
ENVIRONMENT = "default"


def task(key, python_file, depends_on=None, parameters=None):
    return jobs.Task(
        task_key=key,
        spark_python_task=jobs.SparkPythonTask(python_file=python_file, source=jobs.Source.GIT,
                                               parameters=parameters or []),
        depends_on=[jobs.TaskDependency(task_key=depends_on)] if depends_on else None,
        environment_key=ENVIRONMENT,
        max_retries=2,
        min_retry_interval_millis=60_000,
    )


def job_settings(name, tasks, cron, paused, email):
    return dict(
        name=name,
        tasks=tasks,
        git_source=jobs.GitSource(git_url=GIT_URL, git_provider=jobs.GitProvider.GIT_HUB, git_branch=GIT_BRANCH),
        environments=[jobs.JobEnvironment(environment_key=ENVIRONMENT, spec=compute.Environment(client="2"))],
        schedule=jobs.CronSchedule(quartz_cron_expression=cron, timezone_id="Asia/Kolkata",
                                   pause_status=jobs.PauseStatus.PAUSED if paused else jobs.PauseStatus.UNPAUSED),
        max_concurrent_runs=1,                      # two runs must never MERGE into the same tables together
        email_notifications=jobs.JobEmailNotifications(on_failure=[email]),
        timeout_seconds=3600,
    )


def upsert(client, settings):
    existing = [j for j in client.jobs.list(name=settings["name"])]
    if existing:
        client.jobs.reset(job_id=existing[0].job_id, new_settings=jobs.JobSettings(**settings))
        print(f"Updated job {settings['name']} (id {existing[0].job_id})")
        return existing[0].job_id
    job_id = client.jobs.create(**settings).job_id
    print(f"Created job {settings['name']} (id {job_id})")
    return job_id


def main():
    client = WorkspaceClient()
    email = client.current_user.me().user_name
    paused = "--unpause" not in sys.argv
    run_id = ["--run-id", "{{job.run_id}}"]         # the three layers of one run share this id in ops.pipeline_runs

    refresh = upsert(client, job_settings("ecom_lakehouse_refresh", [
        task("bronze", "databricks/02_bronze_kafka_ingestion.py", parameters=run_id),
        task("silver", "databricks/03_silver_cdc_and_streams.py", depends_on="bronze", parameters=run_id),
        task("gold", "databricks/04_gold_star_schema_analytics.py", depends_on="silver", parameters=run_id),
        task("status", "databricks/07_pipeline_status.py", depends_on="gold"),
    ], cron="0 0/30 * * * ?", paused=paused, email=email))
    upsert(client, job_settings("ecom_lakehouse_maintenance", [
        task("maintenance", "databricks/06_table_maintenance.py"),
    ], cron="0 30 3 * * ?", paused=paused, email=email))

    if "--run" in sys.argv:
        print("Starting ecom_lakehouse_refresh and waiting for it to finish ...")
        run = client.jobs.run_now(job_id=refresh).result()
        for t in run.tasks:
            print(f"  {t.task_key:8} {t.state.result_state.value if t.state.result_state else t.state.life_cycle_state.value}")
        print(f"Run {run.run_id}: {run.state.result_state.value}  {run.run_page_url.split('?')[0].split('/')[-1] and ''}".rstrip())


if __name__ == "__main__":
    main()
