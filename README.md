Simple Weather ETL Pipeline with Apache Airflow

This project demonstrates a simple **ETL (Extract, Transform, Load)** pipeline using **Apache Airflow**.
It extracts **real-time weather data** from the [Open-Meteo API](https://open-meteo.com/), transforms it, and loads it into a **PostgreSQL database** automatically.

---

 Features

* Extracts real-time weather data using **HTTPHook** in Airflow
* Transforms raw data into a structured format
* Loads data into **PostgreSQL** automatically
* Creates the table if it doesn’t exist (no manual SQL required)
* Fully automated pipeline scheduled to run daily

---

 Architecture

```
Open-Meteo API → Extract → Transform → Load → PostgreSQL → Airflow UI Monitoring
```

![Weather ETL Pipeline](images/pipeline.png)

---

 Project Structure

```
Weather-ETL-Airflow/
│
├── dags/
│   ├── dags.py        # Basic ETL DAG with PostgresHook
│   ├── ETLWeather.py  # Enhanced DAG with Airflow connections & hooks
│
├── docker-compose.yaml              # Airflow + Postgres + PgAdmin setup
├── requirements.txt                 # Python dependencies
├── README.md                        # Project documentation
```

---


The sets up:

* **Airflow Webserver** → [http://localhost:8080](http://localhost:8080)
* **PostgreSQL** → `localhost:5432`
* **pgAdmin** → [http://localhost:5050](http://localhost:5050)


---


 Scheduling

The DAG runs **daily** by default:

```python
schedule_interval="@daily"
```

You can modify this in the DAG file.

---

 Technologies Used

* **Apache Airflow** for workflow orchestration
* **PostgreSQL** for data storage
* **Docker & Docker Compose** for environment setup
* **Open-Meteo API** for weather data

---

 Future Enhancements

* Add data quality checks
* Store historical weather data
* Build dashboards using **Metabase** or **Grafana**
* Integrate with **cloud services** like AWS/GCP

---
