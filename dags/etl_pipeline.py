from airflow.decorators import dag, task
from datetime import datetime
import requests
import sqlite3
import os

DB_PATH = "/opt/airflow/dags/example.db"

@dag(
    dag_id="etl_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["example", "etl"]
)
def etl_dag():

    # -------- Extract --------
    @task
    def extract():
        url = "https://jsonplaceholder.typicode.com/posts"
        response = requests.get(url)
        response.raise_for_status()
        data = response.json()
        return data[:5]   # keep only 5 records for demo

    # -------- Transform --------
    @task
    def transform(data):
        # Keep only id & title fields
        transformed = [{"id": d["id"], "title": d["title"].upper()} for d in data]
        return transformed

    # -------- Load --------
    @task
    def load(data):
        if not os.path.exists(DB_PATH):
            conn = sqlite3.connect(DB_PATH)
            cursor = conn.cursor()
            cursor.execute("CREATE TABLE posts (id INTEGER, title TEXT)")
            conn.commit()
            conn.close()

        conn = sqlite3.connect(DB_PATH)
        cursor = conn.cursor()
        cursor.executemany("INSERT INTO posts (id, title) VALUES (?, ?)",
                           [(d["id"], d["title"]) for d in data])
        conn.commit()
        conn.close()
        print(f"✅ Loaded {len(data)} records into {DB_PATH}")

    # Workflow (order of tasks)
    load(transform(extract()))


etl_dag()
