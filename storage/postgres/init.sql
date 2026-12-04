CREATE TABLE IF NOT EXISTS train_state
(
    train_id   text PRIMARY KEY,
    last_seq   bigint      NOT NULL,
    last_ts    timestamptz NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);
