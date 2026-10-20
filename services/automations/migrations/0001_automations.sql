CREATE TABLE decisions (
    event_id UUID PRIMARY KEY,
    sequence BIGINT UNIQUE NOT NULL,
    device_id TEXT NOT NULL,
    room TEXT NOT NULL,
    temperature_c DOUBLE PRECISION NOT NULL,
    action TEXT NOT NULL CHECK (action IN ('heat', 'idle')),
    decided_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE room_state (
    room TEXT PRIMARY KEY,
    sequence BIGINT NOT NULL,
    action TEXT NOT NULL
);
