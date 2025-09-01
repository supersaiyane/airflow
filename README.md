# 🚀 Airflow for DevOps & SRE — Chaos Engineering & SLO Observability

This repo demonstrates how to use **Apache Airflow** beyond ETL — as a **DevOps & SRE automation platform**.  
You’ll learn how to orchestrate infra workflows, automate remediation, run chaos experiments, and monitor SLOs with **Prometheus + Grafana + Slack alerts**.

---

## 📂 Folder Structure
```
airflow/
├── dags/
│   ├── diagnostic_dag.py           # Simple test DAG
│   ├── etl_pipeline.py             # API → Transform → SQLite ETL
│   ├── terraform_infra.py          # Terraform infra automation
│   ├── kube_autoremediation.py     # K8s healthcheck + restart
│   ├── slo_report_slack.py         # Daily SLO report to Slack
│   ├── chaos_kube_with_prom_slo.py # Chaos experiments with Prometheus SLO checks
│
├── logs/                           # Airflow logs
├── plugins/                        # Custom plugins
├── prometheus.yml                  # Prometheus scrape config
├── slo_alerts.yaml                 # Grafana alerting rules
├── contact_points.yaml             # Grafana Slack contact config
└── docker-compose.yaml             # Full stack (Airflow + Prometheus + Grafana)
```

---

## 🛠️ Stack Components

- **Airflow** → Orchestrates workflows, DAGs, and chaos experiments.  
- **Postgres + Redis** → Backend for Airflow (CeleryExecutor).  
- **Airflow Exporter** → Exposes DAG metrics to Prometheus.  
- **Prometheus** → Collects service & Airflow metrics.  
- **Grafana** → Visualizes SLOs, chaos impact, and sends alerts.  
- **Slack** → Notifies SREs of SLO violations.

---

## ⚡ Getting Started (Windows + Podman)

1. Clone this repo and create required folders:
   ```powershell
   mkdir C:\Users\<YourUser>\Documents\airflow\dags
   mkdir C:\Users\<YourUser>\Documents\airflow\logs
   mkdir C:\Users\<YourUser>\Documents\airflow\plugins
   ```

2. Place DAG files under `dags/`.

3. Update `docker-compose.yaml` with absolute Windows paths for `dags/`, `logs/`, `plugins`.

4. Start the full stack:
   ```powershell
   cd C:\Users\<YourUser>\Documents\airflow
   podman-compose up -d
   ```

5. Access UIs:
   - Airflow → http://localhost:8080 (user: `airflow`, pass: `airflow`)
   - Prometheus → http://localhost:9090
   - Grafana → http://localhost:3000 (user: `admin`, pass: `admin`)

---

## ✅ Included DAGs

### 🔹 `etl_pipeline.py`
A simple ETL:
- Extracts JSON data from API.
- Transforms titles to uppercase.
- Loads into SQLite.

### 🔹 `terraform_infra.py`
Runs Terraform init → plan → apply via Airflow.

### 🔹 `kube_autoremediation.py`
Checks service health → restarts deployment → notifies Slack.

### 🔹 `slo_report_slack.py`
Collects fake SLO metrics → evaluates → sends report to Slack.

### 🔹 `chaos_kube_with_prom_slo.py`
Injects chaos into K8s (`delete pod`, `restart deployment`, `network chaos`) and compares SLOs (availability, latency) **before & after** using Prometheus.

---

## 📊 Observability

- **Prometheus** scrapes:
  - App metrics (`http_requests_total`, `http_request_duration_seconds`).
  - Airflow metrics via `airflow-exporter`.
- **Grafana Dashboard** shows:
  - Availability & Latency (p95).
  - SLO compliance.
  - Chaos experiment annotations (Airflow DAG runs).

---

## 🔔 Alerts

- **Grafana Alerting** rules (`slo_alerts.yaml`) trigger when:
  - Availability < 99.9%
  - Latency > 300ms
- **Slack Contact** (`contact_points.yaml`) sends alerts like:

```
🚨 Alert: SLO Violation - Latency above 300ms
Chaos DAG: chaos_kube_with_prom_slo
Chaos Action: delete_pod
Run ID: manual__2025-09-01T18:45:00+00:00
🔗 Logs: http://localhost:8080/log?dag_id=chaos_kube_with_prom_slo&task_id=delete_pod&execution_date=2025-09-01T18:45:00Z
```

---

## 🎯 Summary

With this setup you get:
- **Airflow as a DevOps/SRE orchestrator**.  
- **Terraform + K8s auto-remediation DAGs**.  
- **Chaos Engineering DAGs with SLO validation**.  
- **Prometheus + Grafana dashboards**.  
- **Slack alerts with direct Airflow log links**.

This is a complete **Chaos Engineering & SLO Observability toolkit** for SREs 🚀.
