from datetime import datetime,timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

# Stop realtime before triggering retraining: one writer per Delta table/checkpoint.
with DAG("bank_fraud_kappa",start_date=datetime(2025,1,1),schedule=None,catchup=False,
         max_active_runs=1,default_args={"retries":1,"retry_delay":timedelta(seconds=30)},
         tags=["fraud","kappa","bigdata"]) as dag:
    connector=BashOperator(task_id="configure_cdc",bash_command="cd /app && /usr/local/bin/python -m src.connector")
    seed=BashOperator(task_id="seed_history",bash_command="cd /app && /usr/local/bin/python -m src.generator seed")
    ingest=BashOperator(task_id="bronze_silver_quality",bash_command='cd /app && /usr/local/bin/python -m src.pipeline ingest --expected "$HISTORICAL_COUNT"')
    train=BashOperator(task_id="train_track_mlflow",bash_command="cd /app && /usr/local/bin/python -m src.pipeline train")
    score=BashOperator(task_id="gold_cube_publish",bash_command="cd /app && /usr/local/bin/python -m src.pipeline score")
    connector >> seed >> ingest >> train >> score
