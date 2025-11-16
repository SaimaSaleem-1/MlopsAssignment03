from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
import os
from pathlib import Path
import sys
sys.path.append('/opt/airflow/scripts')
from etl_apod import run_etl

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

CSV_PATH = "/opt/airflow/apod_data/apod_data.csv"
DB_URL = "postgresql+psycopg2://airflow:airflow@postgres:5432/apod_db"
REPO_DIR = "/opt/airflow"  # repo root inside container

with DAG(
    dag_id='apod_etl_dvc_git',
    default_args=default_args,
    schedule_interval='@daily',
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
) as dag:

    def etl_callable(**kwargs):
        run_etl(CSV_PATH, DB_URL)

    t1_extract_transform_load = PythonOperator(
        task_id='etl_run',
        python_callable=etl_callable,
    )

    # DVC add
    t2_dvc_add = BashOperator(
        task_id='dvc_add',
        bash_command=f"cd {REPO_DIR} && dvc add {CSV_PATH} --file {CSV_PATH}.dvc || true"
    )

    # Optional: push to remote configured for DVC
    t3_dvc_push = BashOperator(
        task_id='dvc_push',
        bash_command=f"cd {REPO_DIR} && dvc push || echo 'dvc push skipped or failed'"
    )

    # Git commit .dvc file and push
    # NOTE: Requires git remote & credentials set up in container (SSH key or token)
    t4_git_commit = BashOperator(
    task_id='git_commit_dvc',
    bash_command=(
        "cd /opt/airflow && "
        "git add /opt/airflow/apod_data/apod_data.csv.dvc || true && "
        "git commit -m 'chore: add apod_data.dvc for {{ ds_nodash }}' || true && "
        "git push origin main || echo 'git push failed, check credentials'"
    )
)

    t1_extract_transform_load >> t2_dvc_add >> t3_dvc_push >> t4_git_commit
