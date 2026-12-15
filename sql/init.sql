CREATE SCHEMA IF NOT EXISTS stg;

CREATE TABLE IF NOT EXISTS stg.weather (
    batch_id text NOT NULL,
    row_num bigint NOT NULL,
    loaded_at timestamptz NOT NULL DEFAULT now(),
    payload jsonb NOT NULL,
    PRIMARY KEY (batch_id, row_num)
);
