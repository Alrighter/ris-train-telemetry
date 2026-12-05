-- Виконується на кожному вузлі кластера (clickhouse1, clickhouse2).

CREATE DATABASE IF NOT EXISTS telemetry;

-- Локальна частина даних на шарді. Однакові (train_id, seq) склеюються в один рядок під час merge.
CREATE TABLE IF NOT EXISTS telemetry.telemetry_local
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
ENGINE = ReplacingMergeTree
PARTITION BY toDate(ts)
ORDER BY (train_id, seq);

-- Точка входу для запису і читання. Усі показання одного поїзда потрапляють на один шард,
-- тому дублі (train_id, seq) завжди опиняються в одній таблиці і склеюються.
CREATE TABLE IF NOT EXISTS telemetry.telemetry_raw AS telemetry.telemetry_local
ENGINE = Distributed(telemetry, telemetry, telemetry_local, cityHash64(train_id));
