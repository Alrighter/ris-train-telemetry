-- Поточний стан поїзда: один рядок на поїзд. Writer оновлює його UPSERT-ом лише свіжішим показанням.
CREATE TABLE IF NOT EXISTS train_state
(
    train_id           text PRIMARY KEY,
    last_seq           bigint           NOT NULL,
    last_ts            timestamptz      NOT NULL,
    lat                double precision NOT NULL,
    lon                double precision NOT NULL,
    speed_kmh          double precision NOT NULL,
    motor_temp_c       double precision NOT NULL,
    brake_pressure_bar double precision NOT NULL,
    line_voltage_v     double precision NOT NULL,
    received_at        timestamptz,
    updated_at         timestamptz      NOT NULL DEFAULT now()
);
