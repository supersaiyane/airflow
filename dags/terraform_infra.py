from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="terraform_infra",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["devops", "terraform"],
) as dag:

    terraform_init = BashOperator(
        task_id="terraform_init",
        bash_command="cd /opt/airflow/dags/terraform && terraform init"
    )

    terraform_plan = BashOperator(
        task_id="terraform_plan",
        bash_command="cd /opt/airflow/dags/terraform && terraform plan -out=tfplan"
    )

    terraform_apply = BashOperator(
        task_id="terraform_apply",
        bash_command="cd /opt/airflow/dags/terraform && terraform apply -auto-approve tfplan"
    )

    terraform_init >> terraform_plan >> terraform_apply
