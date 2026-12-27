from datetime import UTC, datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    "liquiditygraph_cloud_batch",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    dagrun_timeout=timedelta(minutes=20),
) as dag:
    spark = BashOperator(
        task_id="spark_delta",
        bash_command="python /runner/airflow_batch_task.py spark",
        execution_timeout=timedelta(minutes=12),
        do_xcom_push=False,
    )
    trino = BashOperator(
        task_id="trino_verify",
        bash_command="python /runner/airflow_batch_task.py trino",
        execution_timeout=timedelta(minutes=6),
        do_xcom_push=False,
    )
    spark >> trino
