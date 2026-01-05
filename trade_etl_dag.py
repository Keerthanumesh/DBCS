
from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="trade_etl_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
    catchup=False
) as dag:

    run_pipeline = BashOperator(
        task_id="run_beam_pipeline",
        bash_command="python pipeline/beam_pipeline.py"
    )

    run_pipeline
