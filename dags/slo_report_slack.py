from airflow.decorators import dag, task
from datetime import datetime
import random
import requests

SLACK_WEBHOOK = "https://hooks.slack.com/services/YOUR/TOKEN/HERE"

@dag(
    dag_id="slo_report_slack",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["sre", "slo"],
)
def slo_report():

    @task
    def collect_metrics():
        # Simulate metrics collection
        return {
            "availability": round(random.uniform(99.0, 99.99), 2),
            "latency_ms": random.randint(100, 400)
        }

    @task
    def evaluate(metrics):
        slo_met = metrics["availability"] >= 99.9 and metrics["latency_ms"] < 300
        return {"slo_met": slo_met, **metrics}

    @task
    def send_report(report):
        text = (
            f"*Daily SLO Report*\n"
            f"Availability: {report['availability']}%\n"
            f"Latency: {report['latency_ms']} ms\n"
            f"SLO Met: {'✅ Yes' if report['slo_met'] else '❌ No'}"
        )
        requests.post(SLACK_WEBHOOK, json={"text": text})

    send_report(evaluate(collect_metrics()))

slo_report()
