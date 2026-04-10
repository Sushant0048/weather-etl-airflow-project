from datetime import datetime, timedelta
import json
import urllib.request

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

LATITUDE = 51.5074
LONGITUDE = -0.1278
BASE_URL = "https://api.open-meteo.com"
ENDPOINT = f"/v1/forecast?latitude={LATITUDE}&longitude={LONGITUDE}&current_weather=true"

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="weather_etl_simple",
    default_args=default_args,
    start_date=datetime(2025, 9, 11),
    schedule_interval="@daily",
    catchup=False,
    tags=["weather", "example"],
) as dag:

    # Step 1: Create table
    create_table = PostgresOperator(
        task_id="create_weather_table",
        postgres_conn_id="weather_db",
        sql="""
        CREATE TABLE IF NOT EXISTS weather (
            id SERIAL PRIMARY KEY,
            time TIMESTAMP,
            latitude DOUBLE PRECISION,
            longitude DOUBLE PRECISION,
            temperature DOUBLE PRECISION,
            windspeed DOUBLE PRECISION,
            winddirection DOUBLE PRECISION,
            weathercode INTEGER,
            fetched_at TIMESTAMP DEFAULT now()
        );
        """,
    )

    # Step 2: Fetch data and push to XCom
    def fetch_weather_data(**kwargs):
        url = BASE_URL + ENDPOINT
        with urllib.request.urlopen(url) as resp:
            data = json.load(resp)

        current = data.get("current_weather", {})
        if not current:
            raise ValueError("No current_weather data found!")

        kwargs["ti"].xcom_push(key="weather_data", value=current)

    fetch_task = PythonOperator(
        task_id="fetch_weather_data",
        python_callable=fetch_weather_data,
        provide_context=True,
    )

    # Step 3: Save data into Postgres
    def save_weather_data(**kwargs):
        data = kwargs["ti"].xcom_pull(task_ids="fetch_weather_data", key="weather_data")
        if not data:
            raise ValueError("No weather data found in XCom!")

        pg = PostgresHook(postgres_conn_id="weather_db")
        pg.run(
            "INSERT INTO weather (time, latitude, longitude, temperature, windspeed, winddirection, weathercode, fetched_at) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,NOW())",
            parameters=(
                data["time"],
                LATITUDE,
                LONGITUDE,
                data["temperature"],
                data["windspeed"],
                data["winddirection"],
                data["weathercode"],
            ),
        )

    save_task = PythonOperator(
        task_id="save_weather_data",
        python_callable=save_weather_data,
        provide_context=True,
    )

    create_table >> fetch_task >> save_task