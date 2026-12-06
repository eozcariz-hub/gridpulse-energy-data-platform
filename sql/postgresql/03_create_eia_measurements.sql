-- GridPulse - PostgreSQL energy measurements table

CREATE TABLE IF NOT EXISTS operational.eia_measurements (
    period_utc TIMESTAMPTZ NOT NULL,

    region_code TEXT NOT NULL,
    region_name TEXT NOT NULL,

    metric_code TEXT NOT NULL
        CHECK (metric_code IN ('D', 'DF', 'NG', 'TI')),

    metric_name TEXT NOT NULL,

    value_mwh DOUBLE PRECISION,

    unit TEXT NOT NULL
        CHECK (unit = 'megawatthours'),

    source_file TEXT NOT NULL,

    load_type TEXT NOT NULL
        CHECK (load_type IN ('historical', 'incremental')),

    processed_at_utc TIMESTAMPTZ NOT NULL,

    load_id BIGINT NOT NULL,

    PRIMARY KEY (period_utc, region_code, metric_code),

    FOREIGN KEY (load_id)
        REFERENCES operational.load_batches (load_id),

    CHECK (metric_code <> 'D' OR value_mwh >= 0)
);