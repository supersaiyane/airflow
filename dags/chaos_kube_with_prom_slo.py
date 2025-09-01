from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator
from datetime import datetime
import requests

# Namespace & app to target
NAMESPACE = "prod"
APP_NAME = "myapp"

# Prometheus endpoint (adjust to your cluster)
PROM_URL = "http://prometheus.monitoring.svc.cluster.local:9090"

# Slack webhook
SLACK_WEBHOOK = "https://hooks.slack.com/services/YOUR/TOKEN/HERE"


@dag(
    dag_id="chaos_kube_with_prom_slo",
    start_date=datetime(2025, 1, 1),
    schedule="0 */6 * * *",  # every 6 hours
    catchup=False,
    tags=["sre", "chaos", "slo", "prometheus"],
)
def chaos_kube_slo():

    # -------- Helper: Query Prometheus --------
    def prom_query(query: str):
        url = f"{PROM_URL}/api/v1/query"
        response = requests.get(url, params={"query": query})
        response.raise_for_status()
        result = response.json()["data"]["result"]
        if not result:
            return None
        return float(result[0]["value"][1])

    # -------- Pre Chaos: Measure SLOs --------
    @task
    def measure_slos(phase: str):
        """Query Prometheus for availability & latency SLOs"""
        # Example PromQL queries (adjust to your metrics!)
        availability_query = (
            'sum(rate(http_requests_total{app="%s",status!~"5.."}[5m])) '
            '/ sum(rate(http_requests_total{app="%s"}[5m]))'
        ) % (APP_NAME, APP_NAME)

        latency_query = (
            'histogram_quantile(0.95, sum(rate(http_request_duration_seconds_bucket{app="%s"}[5m])) by (le))'
        ) % APP_NAME

        availability = prom_query(availability_query) * 100
        latency_ms = prom_query(latency_query) * 1000

        report = {
            "phase": phase,
            "availability": round(availability, 2),
            "latency_ms": round(latency_ms, 2),
        }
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
            f"*Chaos Test Report (with Prometheus)*\n"
            f"Availability: {pre['availability']}% → {post['availability']}%\n"
            f"Latency (95th): {pre['latency_ms']}ms → {post['latency_ms']}ms\n"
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
