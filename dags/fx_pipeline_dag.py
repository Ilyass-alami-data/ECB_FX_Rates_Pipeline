from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

SCRIPTS_DIR = "/opt/airflow/fx_pipeline"

default_args = {
    "retries": 2, 
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="fx_pipeline",
    start_date=datetime(2026, 12, 1),
    schedule="0 16 * * 1-5",
    catchup=False,
    default_args=default_args,
    tags=["fx", "ecb"],

)as dag: 
    init_database = BashOperator(
        task_id="init_database",
        bash_command=f"python {SCRIPTS_DIR}/1_init_database.py",
    )

    load_rates = BashOperator(
        task_id="load_rates",
        bash_command=f"python {SCRIPTS_DIR}/2_load_incremental_rates.py",
    )

    report = BashOperator(
        task_id="report",
        bash_command=f"python {SCRIPTS_DIR}/3_report.py",
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"cd {SCRIPTS_DIR}/fx_dbt && /home/airflow/dbt_venv/bin/dbt build --profiles-dir .",
    )

    init_database >> load_rates >> report >> dbt_build