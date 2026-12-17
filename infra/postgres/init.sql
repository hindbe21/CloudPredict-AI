CREATE TABLE IF NOT EXISTS predictions (
    kafka_topic text NOT NULL,
    kafka_partition integer NOT NULL,
    kafka_offset bigint NOT NULL,
    model_version text NOT NULL,
    model_path text NOT NULL,
    event_date date,
    serial_number text,
    disk_model text,
    kafka_key text,
    kafka_timestamp timestamptz,
    processed_at timestamptz NOT NULL,
    risk_score double precision,
    prediction integer,
    alert boolean,
    threshold double precision NOT NULL,
    is_invalid boolean NOT NULL,
    status text NOT NULL,
    raw_json text,
    inserted_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (kafka_topic, kafka_partition, kafka_offset, model_version),
    CHECK (threshold >= 0 AND threshold <= 1),
    CHECK (
        (status = 'scored' AND NOT is_invalid
         AND risk_score IS NOT NULL AND risk_score BETWEEN 0 AND 1
         AND prediction IS NOT NULL AND prediction IN (0, 1)
         AND alert IS NOT NULL AND alert = (prediction = 1)
         AND alert = (risk_score > threshold))
        OR
        (status = 'invalid_input' AND is_invalid
         AND risk_score IS NULL AND prediction IS NULL AND alert IS NULL)
    )
);

CREATE INDEX IF NOT EXISTS predictions_disk_date_idx
    ON predictions (serial_number, event_date);
CREATE INDEX IF NOT EXISTS predictions_alert_date_idx
    ON predictions (event_date) WHERE alert IS TRUE;
