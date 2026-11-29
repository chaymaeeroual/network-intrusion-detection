CREATE TABLE IF NOT EXISTS intrusion_predictions (
    event_id text PRIMARY KEY,
    event_ts timestamp NOT NULL,
    actual_label text,
    prediction double precision NOT NULL
);
