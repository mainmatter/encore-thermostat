CREATE TABLE readings (
    event_id UUID PRIMARY KEY,
    sequence BIGSERIAL UNIQUE NOT NULL,
    device_id TEXT NOT NULL,
    room TEXT NOT NULL,
    temperature_c DOUBLE PRECISION NOT NULL CHECK (temperature_c BETWEEN -40 AND 85),
    observed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX readings_latest ON readings (device_id, sequence DESC);
CREATE TABLE outbox (
    sequence BIGINT PRIMARY KEY REFERENCES readings(sequence),
    envelope JSONB NOT NULL,
    published_at TIMESTAMPTZ
);
