-- GridPulse - Redshift staging energy measurements table

CREATE TABLE IF NOT EXISTS stg_eia_measurements (
    period_utc TIMESTAMPTZ NOT NULL,

    region_code VARCHAR(20) NOT NULL,
    region_name VARCHAR(255) NOT NULL,

    metric_code VARCHAR(2) NOT NULL,
    metric_name VARCHAR(100) NOT NULL,

    value_mwh DOUBLE PRECISION,

    unit VARCHAR(30) NOT NULL,

    source_file VARCHAR(512) NOT NULL,
    load_type VARCHAR(20) NOT NULL,
    processed_at_utc TIMESTAMPTZ NOT NULL,

    load_id BIGINT NOT NULL,

    PRIMARY KEY (period_utc, region_code, metric_code)
);