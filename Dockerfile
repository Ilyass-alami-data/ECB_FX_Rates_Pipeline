FROM apache/airflow:3.4.1

RUN python -m venv /home/airflow/dbt_venv \
    && /home/airflow/dbt_venv/bin/pip install --no-cache-dir dbt-core==1.11.17 dbt-postgres==1.11.0