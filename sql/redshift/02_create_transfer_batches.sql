-- GridPulse - Redshift transfer audit table

CREATE TABLE IF NOT EXISTS transfer_batches (
    transfer_id VARCHAR(36) NOT NULL PRIMARY KEY,

    load_type VARCHAR(20) NOT NULL,

    start_period TIMESTAMPTZ NOT NULL,
    end_period TIMESTAMPTZ NOT NULL,

    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,

    records_read BIGINT NOT NULL DEFAULT 0,
    records_inserted BIGINT NOT NULL DEFAULT 0,
    records_updated BIGINT NOT NULL DEFAULT 0,
    records_unchanged BIGINT NOT NULL DEFAULT 0,

    status VARCHAR(10) NOT NULL DEFAULT 'RUNNING',

    error_message VARCHAR(4096)
);