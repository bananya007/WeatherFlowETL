## WeatherFlow ETL

Automated Weather Data Pipeline using Airflow, Docker, and PostgreSQL.

## Features

* Dockerized Airflow environment
* Modular ETL DAG with Extract, Validate, Transform, Load tasks
* Data quality validations to ensure correct API response
* Structured logging inside every task
* Manual/ad-hoc triggering via Airflow UI
* PostgreSQL warehouse with analytics-ready schema

## Project Structure

```
WeatherFlowETL/
│
├── dags/
│   └── weatherflow_dag.py
├── sql/
│   └── create_weather_table.sql
├── logs/
├── plugins/
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
└── README.md
```

## Architecture Overview

```
            +------------------+
            |   Open-Meteo API |
            +---------+--------+
                      |
                      v
        +-------------+-------------+
        |   Airflow: extract task   |
        +-------------+-------------+
                      |
                      v
        +-------------+-------------+
        |  Airflow: validate task   |
        +-------------+-------------+
                      |
                      v
        +-------------+-------------+
        |  Airflow: transform task  |
        +-------------+-------------+
                      |
                      v
            +---------+---------+
            |   PostgreSQL DB  |
            | weather_readings |
            +------------------+
```

## Setup & Installation

### 1. Install Dependencies

* Docker Desktop
* VS Code (optional)

### 2. Clone the Repository

```
git clone https://github.com/bananya007/WeatherFlowETL.git
cd WeatherFlowETL
```

### 3. Build the Airflow Image

```
docker compose build
```

### 4. Start the Services

```
docker compose up
```

### 5. Access Airflow UI

```
http://localhost:8081
```

* Username: admin
* Password: admin

## Warehouse Schema

```
CREATE TABLE weather_readings (
    id SERIAL PRIMARY KEY,
    city TEXT,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    temperature_c DOUBLE PRECISION,
    humidity_pct INTEGER,
    wind_speed_kmh DOUBLE PRECISION,
    weather_code INTEGER,
    observation_time_utc TIMESTAMP,
    ingestion_time_utc TIMESTAMP DEFAULT NOW(),
    source TEXT
);
```

## Running the ETL DAG

* Open Airflow UI
* Enable the `weatherflow_etl` DAG
* Click **Trigger DAG** to run ad-hoc

## Verifying Data in Postgres

```
docker exec -it weatherflow_db bash
psql -U weather_user -d weather_db
SELECT * FROM weather_readings ORDER BY id DESC LIMIT 10;
```

## Logging

* Structured logs included in each task
* Logs stored in `logs/` directory

## Future Enhancements

* Slack alerts on failure
* dbt transformations
* Dashboards with Metabase
* Forecasting models
