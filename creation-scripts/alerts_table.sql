CREATE TABLE IF NOT EXISTS alerts (
    alert_id                TEXT PRIMARY KEY,
    user_id                 TEXT NOT NULL,
    title                   TEXT NOT NULL,
    description             TEXT NOT NULL,
    severity                TEXT NOT NULL CHECK (severity IN ('CRITICAL', 'WARNING', 'INFO')),
    status                  TEXT NOT NULL CHECK (status IN ('OPEN', 'ACKNOWLEDGED', 'DISMISSED')),
    created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    device_id               TEXT,
    correlated_sensor_count INTEGER NOT NULL DEFAULT 1 CHECK (correlated_sensor_count >= 0)
);

CREATE INDEX IF NOT EXISTS idx_alerts_user_created_at ON alerts(user_id, created_at DESC);
