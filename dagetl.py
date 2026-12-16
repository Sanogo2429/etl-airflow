from datetime import datetime
import csv
import io
from airflow import DAG
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import PythonOperator

COUNTRIES = ["FR", "DE", "GB", "ES", "IT", "BE"]

def extract_and_load():
    http_hook = HttpHook(method="GET", http_conn_id="http_default")
    resp = http_hook.run(endpoint="/data.csv")
    content = resp.text

    reader = csv.DictReader(io.StringIO(content))
    sums = {c: 0 for c in COUNTRIES}

    for row in reader:
        country = row["country"].strip()
        if country in sums:
            sums[country] += int(row["packet_size"])

    pg_hook = PostgresHook(postgres_conn_id="postgres_default")
    conn = pg_hook.get_conn()
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE IF NOT EXISTS dim_pays (
            id SERIAL PRIMARY KEY,
            code VARCHAR(2) UNIQUE NOT NULL
        );
        CREATE TABLE IF NOT EXISTS dim_mesure (
            id SERIAL PRIMARY KEY,
            nom VARCHAR(50) UNIQUE NOT NULL
        );
        CREATE TABLE IF NOT EXISTS fait_packet_size (
            id SERIAL PRIMARY KEY,
            pays_id INT REFERENCES dim_pays(id),
            mesure_id INT REFERENCES dim_mesure(id),
            valeur BIGINT
        );
    """)

    for c in COUNTRIES:
        cur.execute("INSERT INTO dim_pays (code) VALUES (%s) ON CONFLICT DO NOTHING;", (c,))
    cur.execute("INSERT INTO dim_mesure (nom) VALUES ('packet_size') ON CONFLICT DO NOTHING;")

    cur.execute("SELECT id FROM dim_mesure WHERE nom = 'packet_size';")
    mesure_id = cur.fetchone()[0]

    cur.execute("DELETE FROM fait_packet_size;")
    for c, total in sums.items():
        cur.execute("SELECT id FROM dim_pays WHERE code = %s;", (c,))
        pays_id = cur.fetchone()[0]
        cur.execute(
            "INSERT INTO fait_packet_size (pays_id, mesure_id, valeur) VALUES (%s, %s, %s);",
            (pays_id, mesure_id, total)
        )

    conn.commit()
    cur.close()
    conn.close()

with DAG(
    dag_id="etl_packet_size",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
) as dag:

    etl_task = PythonOperator(
        task_id="extract_transform_load",
        python_callable=extract_and_load,
    )
