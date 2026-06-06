"""
Airflow DAG for Medallion Pipeline — Atlas sample_training collections
"""
import subprocess
import logging
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from airflow.utils.task_group import TaskGroup

log = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "start_date": days_ago(1),
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

SPARK_SUBMIT = "/home/airflow/.local/lib/python3.12/site-packages/pyspark/bin/spark-submit"
PIPELINE_HOME = "/opt/medallion_pipeline"
SPARK_ARGS = [
    "--master", "local[2]",
    "--driver-memory", "1g",
    "--packages", "org.mongodb.spark:mongo-spark-connector_2.12:10.3.0",
    "--py-files", f"{PIPELINE_HOME}/spark/utils.zip",
]
COLLECTIONS = ["posts","companies","grades","routes","inspections","trips","zips"]

def run_spark(script, extra_args, **context):
    import uuid
    cmd = [SPARK_SUBMIT] + SPARK_ARGS + [script] + extra_args + [
        "--run-id", str(uuid.uuid4()),
        "--dag-id", context["dag"].dag_id,
        "--task-id", context["task"].task_id,
    ]
    log.info("Running: %s", " ".join(cmd))
    result = subprocess.run(cmd, capture_output=True, text=True)
    log.info("STDOUT: %s", result.stdout[-3000:])
    if result.returncode != 0:
        log.error("STDERR: %s", result.stderr[-2000:])
        raise RuntimeError(f"Spark failed: {result.stderr[-500:]}")

def bronze_task(collection, **context):
    run_spark(
        f"{PIPELINE_HOME}/spark/jobs/bronze_ingestion.py",
        ["--collection", collection],
        **context
    )

def silver_task(collection, **context):
    run_spark(
        f"{PIPELINE_HOME}/spark/jobs/silver_processing.py",
        ["--collection", collection,
         "--load-date", context["ds"]],
        **context
    )

def gold_task(**context):
    run_spark(
        f"{PIPELINE_HOME}/spark/jobs/gold_aggregations.py",
        ["--report-date", context["ds"]],
        **context
    )

with DAG(
    dag_id="medallion_data_pipeline",
    description="MongoDB Atlas sample_training -> Bronze -> Silver -> Gold",
    default_args=DEFAULT_ARGS,
    schedule_interval="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["medallion","mongodb","spark","hdfs"],
) as dag:

    start = EmptyOperator(task_id="start")
    all_silver = []

    for col in COLLECTIONS:
        with TaskGroup(group_id=f"collection_{col}") as tg:
            bt = PythonOperator(
                task_id=f"bronze_{col}",
                python_callable=bronze_task,
                op_kwargs={"collection": col},
                provide_context=True,
            )
            st = PythonOperator(
                task_id=f"silver_{col}",
                python_callable=silver_task,
                op_kwargs={"collection": col},
                provide_context=True,
            )
            bt >> st
        all_silver.append(tg)

    gold = PythonOperator(
        task_id="gold_aggregations",
        python_callable=gold_task,
        provide_context=True,
    )
    end = EmptyOperator(task_id="end")

    start >> all_silver >> gold >> end
