from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="kube_autoremediation",
    start_date=datetime(2025, 1, 1),
    schedule="*/30 * * * *",  # run every 30 mins
    catchup=False,
    tags=["sre", "k8s"],
) as dag:

    check_service = BashOperator(
        task_id="check_service",
        bash_command="curl -f http://myapp:8080/health || exit 1"
    )

    restart_service = BashOperator(
        task_id="restart_service",
        bash_command="kubectl rollout restart deployment myapp -n prod"
    )

    notify_slack = BashOperator(
        task_id="notify_slack",
        bash_command=(
            "curl -X POST -H 'Content-type: application/json' "
            "--data '{\"text\":\"[AutoRemediation] myapp restarted due to healthcheck failure\"}' "
            "https://hooks.slack.com/services/YOUR/TOKEN/HERE"
        )
    )

    check_service >> restart_service >> notify_slack
