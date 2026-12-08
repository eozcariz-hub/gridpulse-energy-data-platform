-- GridPulse - Time dimension (UTC)

CREATE TABLE IF NOT EXISTS dim_time (
    time_id BIGINT NOT NULL,
    period_utc TIMESTAMPTZ NOT NULL,
    date_utc DATE NOT NULL,
    year SMALLINT NOT NULL,
    quarter SMALLINT NOT NULL,
    month SMALLINT NOT NULL,
    day SMALLINT NOT NULL,
    hour SMALLINT NOT NULL,
    day_of_week SMALLINT NOT NULL,
    is_weekend BOOLEAN NOT NULL,
    PRIMARY KEY (time_id)
);