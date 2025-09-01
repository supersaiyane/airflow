from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator
from datetime import datetime
import random
import requests

# Namespace & app to target
NAMESPACE = "prod"
APP_NAME = "myapp"

SLACK_WEBHOOK = "https://hooks.slack.com/services/YOUR/TOKEN/HERE"

@dag(
    dag_id="chaos_kube_with_slo",
    start_date=datetime(2025, 1, 1),
    schedule="0 */6 * * *",  # every 6 hours
    catchup=False,
    tags=["sre", "chaos", "slo", "k8s"],
)
def chaos_kube_slo():

    # -------- Pre Chaos: Measure SLOs --------
    @task
    def measure_slos(phase: str):
        """Fake SLO check - replace with real metrics queries (Prometheus, Datadog, etc.)"""
        # Simulated metrics
        availability = round(random.uniform(99.0, 99.99), 2)
        latency_ms = random.randint(100, 400)
        report = {"phase": phase, "availability": availability, "latency_ms": latency_ms}
        print(f"📊 {phase} SLOs: {report}")
        return report

    # -------- Chaos Actions --------
    choose_action = BashOperator(
        task_id="choose_action",
        bash_command=(
            "ACTIONS=('delete_pod' 'restart_deployment' 'network_loss'); "
            "echo ${ACTIONS[$((RANDOM % ${#ACTIONS[@]}))]}"
        )
    )

    delete_pod = BashOperator(
        task_id="delete_pod",
        bash_command=(
            f"POD=$(kubectl get pod -n {NAMESPACE} -l app={APP_NAME} "
            f"-o jsonpath='{{.items[0].metadata.name}}'); "
            f"kubectl delete pod $POD -n {NAMESPACE}"
        )
    )

    restart_deployment = BashOperator(
        task_id="restart_deployment",
        bash_command=f"kubectl rollout restart deployment {APP_NAME} -n {NAMESPACE}"
    )

    network_loss = BashOperator(
        task_id="network_loss",
        bash_command="echo '⚠️ Simulate network chaos here (requires Chaos Mesh or tc)'"
    )

    # -------- Post Chaos: Measure SLOs --------
    @task
    def compare_slos(pre: dict, post: dict):
        slo_met = post["availability"] >= 99.9 and post["latency_ms"] < 300
        impact = {
            "availability_drop": round(pre["availability"] - post["availability"], 2),
            "latency_increase": post["latency_ms"] - pre["latency_ms"],
            "slo_met": slo_met,
        }
        print(f"⚖️ Impact: {impact}")
        return impact

    # -------- Notify Slack --------
    @task
    def notify(pre: dict, post: dict, impact: dict):
        text = (
            f"*Chaos Test Report*\n"
            f"Phase: Pre → Post\n"
            f"Availability: {pre['availability']}% → {post['availability']}%\n"
            f"Latency: {pre['latency_ms']}ms → {post['latency_ms']}ms\n"
            f"Availability Drop: {impact['availability_drop']}%\n"
            f"Latency Increase: {impact['latency_increase']}ms\n"
            f"SLO Met After Chaos: {'✅ Yes' if impact['slo_met'] else '❌ No'}"
        )
        requests.post(SLACK_WEBHOOK, json={"text": text})

    # -------- Orchestration --------
    pre = measure_slos("Pre-Chaos")

    chaos_result = choose_action >> [delete_pod, restart_deployment, network_loss]

    post = measure_slos("Post-Chaos")

    impact = compare_slos(pre, post)

    notify(pre, post, impact)


chaos_kube_slo()
