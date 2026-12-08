-- GridPulse - Metric dimension (SCD Type 1)

CREATE TABLE IF NOT EXISTS dim_metric (
    metric_id BIGINT IDENTITY(1, 1) NOT NULL,
    metric_code VARCHAR(2) NOT NULL,
    metric_name VARCHAR(100) NOT NULL,
    unit VARCHAR(30) NOT NULL,
    PRIMARY KEY (metric_id)
);