CREATE TABLE IF NOT EXISTS weather_agg (
    window_start TIMESTAMP,
    window_end   TIMESTAMP,
    avg_temp     DOUBLE PRECISION,
    avg_humidity DOUBLE PRECISION
);
