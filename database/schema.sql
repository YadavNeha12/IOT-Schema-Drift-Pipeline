-- Tables for the IoT ingestion pipeline.
-- Created automatically by Docker the first time, or by:  python -m database.setup_database

-- Clean, validated, transformed sensor readings
CREATE TABLE IF NOT EXISTS sensor_readings (
    id                SERIAL PRIMARY KEY,
    sensor_id         VARCHAR(50)      NOT NULL,
    temperature       DOUBLE PRECISION NOT NULL,   -- degrees Celsius
    humidity          DOUBLE PRECISION NOT NULL,   -- percent
    location          VARCHAR(100)     NOT NULL,
    event_time        TIMESTAMPTZ      NOT NULL,   -- time the sensor measured the value
    battery_level     DOUBLE PRECISION,            -- only in schema v2 (optional)
    firmware_version  VARCHAR(50),                 -- only in schema v2 (optional)
    temperature_f     DOUBLE PRECISION,            -- added by enrichment
    comfort_status    VARCHAR(20),                 -- added by enrichment
    schema_version    VARCHAR(10),                 -- which structure the record came in (v1, v2 ...)
    extra_data        JSONB DEFAULT '{}'::jsonb,   -- unknown new fields (schema drift) are kept here
    processed_at      TIMESTAMPTZ DEFAULT NOW()    -- time the pipeline saved the record
);

-- Bad records are NOT lost: they are stored here with the reason
CREATE TABLE IF NOT EXISTS rejected_records (
    id              SERIAL PRIMARY KEY,
    raw_data        TEXT,
    error_reason    TEXT,
    schema_version  VARCHAR(10),
    rejected_at     TIMESTAMPTZ DEFAULT NOW()
);

-- ANALYTICS-READY VIEW: hourly summary per sensor (ready for charts / BI tools / SQL reports)
CREATE OR REPLACE VIEW sensor_hourly_summary AS
SELECT
    sensor_id,
    location,
    date_trunc('hour', event_time)         AS hour,
    COUNT(*)                               AS readings,
    ROUND(AVG(temperature)::numeric, 2)    AS avg_temperature_c,
    MIN(temperature)                       AS min_temperature_c,
    MAX(temperature)                       AS max_temperature_c,
    ROUND(AVG(humidity)::numeric, 2)       AS avg_humidity
FROM sensor_readings
GROUP BY sensor_id, location, date_trunc('hour', event_time);
