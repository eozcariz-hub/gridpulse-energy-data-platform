-- GridPulse - Region dimension (SCD Type 2)

CREATE TABLE IF NOT EXISTS dim_region (
    region_id BIGINT IDENTITY(1, 1) NOT NULL,
    region_code VARCHAR(20) NOT NULL,
    region_name VARCHAR(255) NOT NULL,

    valid_from TIMESTAMPTZ NOT NULL,
    valid_to TIMESTAMPTZ,
    is_current BOOLEAN NOT NULL DEFAULT TRUE,

    PRIMARY KEY (region_id)
);
