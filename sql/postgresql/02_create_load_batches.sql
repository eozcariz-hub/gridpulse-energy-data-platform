-- GridPulse - PostgreSQL load control table

CREATE TABLE IF NOT EXISTS operational.load_batches (
    load_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    load_type TEXT NOT NULL
        CHECK (load_type IN ('historical', 'incremental')),

    source_file TEXT NOT NULL,

    started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    finished_at TIMESTAMPTZ,

    records_read BIGINT NOT NULL DEFAULT 0 CHECK (records_read >= 0),
    records_inserted BIGINT NOT NULL DEFAULT 0 CHECK (records_inserted >= 0),
    records_updated BIGINT NOT NULL DEFAULT 0 CHECK (records_updated >= 0),
    records_unchanged BIGINT NOT NULL DEFAULT 0 CHECK (records_unchanged >= 0),
    records_skipped BIGINT NOT NULL DEFAULT 0 CHECK (records_skipped >= 0),
    records_rejected BIGINT NOT NULL DEFAULT 0 CHECK (records_rejected >= 0),

    status TEXT NOT NULL DEFAULT 'RUNNING'
        CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED')),

    error_message TEXT,

    CHECK (finished_at >= started_at)
);