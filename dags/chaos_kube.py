from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime
import random

# Namespace & app to target
NAMESPACE = "prod"
APP_NAME = "myapp"

with DAG(
    dag_id="chaos_kube",
    start_date=datetime(2025, 1, 1),
    schedule="0 */6 * * *",  # run every 6 hours
    catchup=False,
    tags=["sre", "chaos", "k8s"],
) as dag:

    # 1. Randomly pick chaos action
    choose_action = BashOperator(
        task_id="choose_action",
        bash_command=(
            "ACTIONS=('delete_pod' 'restart_deployment' 'network_loss'); "
            "echo ${ACTIONS[$((RANDOM % ${#ACTIONS[@]}))]}"
        )
    )

    # 2. Kill a random pod
    delete_pod = BashOperator(
        task_id="delete_pod",
        bash_command=(
            f"POD=$(kubectl get pod -n {NAMESPACE} -l app={APP_NAME} "
            f"-o jsonpath='{{.items[0].metadata.name}}'); "
            f"kubectl delete pod $POD -n {NAMESPACE}"
        )
    )

    # 3. Restart the entire deployment
    restart_deployment = BashOperator(
        task_id="restart_deployment",
        bash_command=f"kubectl rollout restart deployment {APP_NAME} -n {NAMESPACE}"
    )

    # 4. Simulate network chaos (requires Chaos Mesh or tc)
    network_loss = BashOperator(
        task_id="network_loss",
        bash_command="echo '⚠️ Simulate network packet loss here (needs Chaos Mesh or tc)'"
    )

    # 5. Notify Slack
    notify_slack = BashOperator(
        task_id="notify_slack",
        bash_command=(
            "curl -X POST -H 'Content-type: application/json' "
            "--data '{\"text\":\"[ChaosTest] Chaos experiment executed on Kubernetes cluster\"}' "
            "https://hooks.slack.com/services/YOUR/TOKEN/HERE"
        )
    )

    # Orchestration
    choose_action >> [delete_pod, restart_deployment, network_loss] >> notify_slack
