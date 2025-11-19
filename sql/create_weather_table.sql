CREATE TABLE IF NOT EXISTS weather_readings (
    id SERIAL PRIMARY KEY,
    city TEXT,
    country TEXT,
    lat DOUBLE PRECISION,
    lon DOUBLE PRECISION,
    temperature_c DOUBLE PRECISION,
    feels_like_c DOUBLE PRECISION,
    humidity_pct INTEGER,
    pressure_hpa INTEGER,
    wind_speed_ms DOUBLE PRECISION,
    weather_main TEXT,
    weather_description TEXT,
    observation_time_utc TIMESTAMP,
    ingestion_time_utc TIMESTAMP DEFAULT NOW(),
    source TEXT DEFAULT 'OpenWeather'
);
