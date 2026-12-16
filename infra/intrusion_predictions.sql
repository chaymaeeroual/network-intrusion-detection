-- Same definition as main/infra/init.sql for fresh databases.
-- Existing rows remain intact; old processing times cannot be reconstructed.
BEGIN;

CREATE TABLE IF NOT EXISTS intrusion_predictions (
    event_id VARCHAR(100) PRIMARY KEY,
    event_ts TIMESTAMP,
    actual_label VARCHAR(100),
    prediction DOUBLE PRECISION,
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Add without a default first: do not assign invented timestamps to old rows.
ALTER TABLE intrusion_predictions
    ADD COLUMN IF NOT EXISTS processed_at TIMESTAMP;
ALTER TABLE intrusion_predictions
    ALTER COLUMN processed_at SET DEFAULT CURRENT_TIMESTAMP;

CREATE INDEX IF NOT EXISTS idx_predictions_label ON intrusion_predictions(prediction);

COMMIT;
