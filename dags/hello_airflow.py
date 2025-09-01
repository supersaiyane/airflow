from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id='hello_airflow',
    start_date=datetime(2025, 1, 1),
    schedule_interval='@daily',
    catchup=False
) as dag:

    task1 =    BashOperator(
        task_id = "say_hello",
        bash_command = "echo 'Hello, Airflow!'"
    )

    task2 = BashOperator(
        task_id="say_bye",
        bash_command="echo 'Bye, Airflow!'"
    )