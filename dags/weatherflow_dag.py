import json
import logging
from datetime import datetime, timedelta

import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

# -------------------------------------------------------------------
# DAG-level configuration
# -------------------------------------------------------------------

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

# Chicago coordinates
LATITUDE = 41.8781
LONGITUDE = -87.6298
CITY_NAME = "Chicago"
SOURCE_NAME = "Open-Meteo"

API_URL = (
    "https://api.open-meteo.com/v1/forecast"
    f"?latitude={LATITUDE}"
    f"&longitude={LONGITUDE}"
    "&current=temperature_2m,relative_humidity_2m,weathercode,wind_speed_10m"
    "&timezone=UTC"
)

with DAG(
    dag_id="weatherflow_etl",
    description="Simple Weather ETL from Open-Meteo into Postgres",
    default_args=default_args,
    schedule_interval=None,
    start_date=datetime(2025, 11, 19),
    catchup=False,
    max_active_runs=1,
    tags=["etl", "weather"],
) as dag:
    # -------------------------------------------------------------------
    # Task 1 – Extract
    # -------------------------------------------------------------------
    def extract_weather(ti, **context):
        log = logging.getLogger("airflow.task.extract_weather")
        log.info("Starting extraction from Open-Meteo API for city=%s", CITY_NAME)
        log.info("Request URL: %s", API_URL)

        try:
            response = requests.get(API_URL, timeout=15)
        except Exception as ex:
            log.exception("Network error while calling Open-Meteo")
            raise

        log.info("API response status code: %s", response.status_code)
        response.raise_for_status()

        payload = response.json()
        log.info(
            "Raw payload top-level keys: %s",
            list(payload.keys()),
        )

        # Push to XCom
        ti.xcom_push(key="raw_payload", value=payload)
        log.info("Raw payload pushed to XCom with key='raw_payload'")

    extract_weather_task = PythonOperator(
        task_id="extract_weather",
        python_callable=extract_weather,
        provide_context=True,
    )

    # -------------------------------------------------------------------
    # Task 2 – Validate raw payload
    # -------------------------------------------------------------------
    def validate_raw_payload(ti, **context):
        log = logging.getLogger("airflow.task.validate_raw_payload")
        raw_payload = ti.xcom_pull(task_ids="extract_weather", key="raw_payload")

        log.info("Starting payload validation")
        if raw_payload is None:
            log.error("No payload found in XCom from extract_weather")
            raise ValueError("Missing payload from extract_weather")

        current = raw_payload.get("current")
        if current is None:
            log.error("Payload missing 'current' key – payload=%s", raw_payload)
            raise ValueError("Invalid payload: missing 'current'")

        required_fields = [
            "time",
            "temperature_2m",
            "relative_humidity_2m",
            "wind_speed_10m",
            "weathercode",
        ]
        missing = [f for f in required_fields if f not in current]
        if missing:
            log.error("Missing required fields in 'current': %s", missing)
            raise ValueError(f"Invalid payload: missing fields {missing}")

        log.info("Payload validation successful; all required fields present")

    validate_raw_payload_task = PythonOperator(
        task_id="validate_raw_payload",
        python_callable=validate_raw_payload,
        provide_context=True,
    )

    # -------------------------------------------------------------------
    # Task 3 – Transform
    # -------------------------------------------------------------------
    def transform_weather(ti, **context):
        log = logging.getLogger("airflow.task.transform_weather")
        raw_payload = ti.xcom_pull(task_ids="extract_weather", key="raw_payload")
        current = raw_payload["current"]

        obs_time_str = current["time"]  # e.g. '2025-11-19T18:00'
        log.info("Raw observation_time string from API: %s", obs_time_str)

        try:
            obs_time = datetime.fromisoformat(obs_time_str)
        except Exception:
            log.exception(
                "Failed to parse observation_time string '%s' from API",
                obs_time_str,
            )
            raise

        temp_c = current["temperature_2m"]
        humidity = current["relative_humidity_2m"]
        wind_speed = current["wind_speed_10m"]
        weather_code = current["weathercode"]

        log.info(
            "Transformed values – temp_c=%.2f, humidity=%.2f, wind_speed=%.2f, "
            "weather_code=%s, obs_time=%s",
            temp_c,
            humidity,
            wind_speed,
            weather_code,
            obs_time.isoformat(),
        )

        record = {
            "city": CITY_NAME,
            "latitude": LATITUDE,
            "longitude": LONGITUDE,
            "observation_time_utc": obs_time,
            "temperature_c": temp_c,
            "humidity_pct": humidity,
            "wind_speed_kmh": wind_speed,
            "weather_code": weather_code,
            "ingestion_time_utc": datetime.utcnow(),
            "source": SOURCE_NAME,
        }

        log.info("Transformed record:\n%s", json.dumps(record, default=str))

        ti.xcom_push(key="transformed_record", value=record)
        log.info("Transformed record pushed to XCom with key='transformed_record'")

    transform_weather_task = PythonOperator(
        task_id="transform_weather",
        python_callable=transform_weather,
        provide_context=True,
    )

    # -------------------------------------------------------------------
    # Task 4 – Load to Postgres
    # -------------------------------------------------------------------
    def load_to_postgres(ti, **context):
        log = logging.getLogger("airflow.task.load_to_postgres")
        record = ti.xcom_pull(task_ids="transform_weather", key="transformed_record")

        if not record:
            log.error("No transformed_record found in XCom")
            raise ValueError("Missing transformed_record from transform_weather")

        log.info("Connecting to Postgres via connection 'weather_postgres'")
        hook = PostgresHook(postgres_conn_id="weather_postgres")

        insert_sql = """
            INSERT INTO weather_readings (
                city,
                latitude,
                longitude,
                observation_time_utc,
                temperature_c,
                humidity_pct,
                wind_speed_kmh,
                weather_code,
                ingestion_time_utc,
                source
            ) VALUES (
                %(city)s,
                %(latitude)s,
                %(longitude)s,
                %(observation_time_utc)s,
                %(temperature_c)s,
                %(humidity_pct)s,
                %(wind_speed_kmh)s,
                %(weather_code)s,
                %(ingestion_time_utc)s,
                %(source)s
            );
        """

        log.info("Record to be inserted into weather_readings: %s", record)

        try:
            hook.run(insert_sql, parameters=record)
        except Exception:
            log.exception("Error while inserting record into weather_readings")
            raise

        # Optional – log current row count as a metric
        row_count = hook.get_first("SELECT COUNT(*) FROM weather_readings;")[0]
        log.info("Insert successful. weather_readings row_count=%s", row_count)

    load_to_postgres_task = PythonOperator(
        task_id="load_to_postgres",
        python_callable=load_to_postgres,
        provide_context=True,
    )

    # -------------------------------------------------------------------
    # Task dependencies
    # -------------------------------------------------------------------
    (
        extract_weather_task
        >> validate_raw_payload_task
        >> transform_weather_task
        >> load_to_postgres_task
    )
