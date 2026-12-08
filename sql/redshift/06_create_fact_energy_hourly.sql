-- GridPulse - Hourly energy fact table

CREATE TABLE IF NOT EXISTS fact_energy_hourly (
    time_id BIGINT NOT NULL,
    region_id BIGINT NOT NULL,
    metric_id BIGINT NOT NULL,
    value_mwh DOUBLE PRECISION,
    PRIMARY KEY (time_id, region_id, metric_id),
    FOREIGN KEY (time_id) REFERENCES dim_time (time_id),
    FOREIGN KEY (region_id) REFERENCES dim_region (region_id),
    FOREIGN KEY (metric_id) REFERENCES dim_metric (metric_id)
);