CREATE EXTENSION IF NOT EXISTS "pgcrypto";

CREATE TABLE IF NOT EXISTS payment_events (
    id UUID DEFAULT gen_random_uuid() PRIMARY KEY,
    correlation_id VARCHAR(36) NOT NULL,
    event_type VARCHAR(30) NOT NULL,
    amount NUMERIC(10,2) NOT NULL,
    processor VARCHAR(50),
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_events_correlation ON payment_events(correlation_id);
CREATE INDEX IF NOT EXISTS idx_events_type ON payment_events(event_type);
CREATE INDEX IF NOT EXISTS idx_events_created ON payment_events(created_at);

CREATE TABLE IF NOT EXISTS payment_projections (
    correlation_id VARCHAR(36) PRIMARY KEY,
    amount NUMERIC(10,2) NOT NULL,
    status VARCHAR(20) NOT NULL,
    processor VARCHAR(50),
    requested_at TIMESTAMPTZ,
    processed_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_projections_status ON payment_projections(status);
CREATE INDEX IF NOT EXISTS idx_projections_updated ON payment_projections(updated_at);
