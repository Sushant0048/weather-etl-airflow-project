from airflow import DAG
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.decorators import task
from airflow.utils.dates import days_ago

# Airflow Connections
API_CONN_ID = "open_meteo_api"  # HTTP connection in Airflow
POSTGRES_CONN_ID = "weather_db"  # Postgres connection in Airflow

# Location details
LATITUDE = "51.5074"
LONGITUDE = "-0.1278"

# Default arguments
default_args = {
    "owner": "airflow",
    "start_date": days_ago(1)
}

# DAG definition
with DAG(
    dag_id="weather_etl_enhanced",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False,
    tags=["weather", "etl"]
) as dag:

    @task()
    def extract_weather_data():
        """Extract weather data from Open-Meteo API using HTTPHook."""
        http_hook = HttpHook(http_conn_id=API_CONN_ID, method="GET")
        endpoint = f"/v1/forecast?latitude={LATITUDE}&longitude={LONGITUDE}&current_weather=true"
        response = http_hook.run(endpoint)

        if response.status_code == 200:
            return response.json()
        else:
            raise Exception(f"Failed to fetch weather data: {response.status_code}")

    @task()
    def transform_weather_data(weather_data):
        """Transform the raw API data."""
        current_weather = weather_data.get("current_weather", {})
        if not current_weather:
            raise ValueError("No current_weather data found!")

        return {
            "latitude": LATITUDE,
            "longitude": LONGITUDE,
            "temperature": current_weather["temperature"],
            "windspeed": current_weather["windspeed"],
            "winddirection": current_weather["winddirection"],
            "weathercode": current_weather["weathercode"]
        }

    @task()
    def load_weather_data(transformed_data):
        """Create table if not exists and load transformed data into PostgreSQL."""
        pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        conn = pg_hook.get_conn()
        cursor = conn.cursor()

        # Create table if it doesn't exist
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS weather_data (
            id SERIAL PRIMARY KEY,
            latitude FLOAT,
            longitude FLOAT,
            temperature FLOAT,
            windspeed FLOAT,
            winddirection FLOAT,
            weathercode INT,
            timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """)

        # Insert transformed data
        cursor.execute("""
        INSERT INTO weather_data (latitude, longitude, temperature, windspeed, winddirection, weathercode)
        VALUES (%s, %s, %s, %s, %s, %s);
        """, (
            transformed_data['latitude'],
            transformed_data['longitude'],
            transformed_data['temperature'],
            transformed_data['windspeed'],
            transformed_data['winddirection'],
            transformed_data['weathercode']
        ))

        conn.commit()
        cursor.close()
        conn.close()


    # Define DAG flow
    weather_data = extract_weather_data()
    transformed_data = transform_weather_data(weather_data)
    load_weather_data(transformed_data)
