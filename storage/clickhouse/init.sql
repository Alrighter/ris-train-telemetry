CREATE DATABASE IF NOT EXISTS telemetry;

CREATE TABLE IF NOT EXISTS telemetry.telemetry_raw
(
    train_id           String,
    seq                UInt64,
    ts                 DateTime64(3, 'UTC'),
    lat                Float64,
    lon                Float64,
    speed_kmh          Float64,
    motor_temp_c       Float64,
    brake_pressure_bar Float64,
    line_voltage_v     Float64,
    received_at        Nullable(DateTime64(3, 'UTC')),
    written_at         DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY (train_id, ts);
