-- GridPulse - Incremental UTC time dimension

INSERT INTO dim_time (
    time_id, period_utc, date_utc, year, quarter,
    month, day, hour, day_of_week, is_weekend
)
WITH RECURSIVE bounds AS (
    SELECT
        MIN(period_utc AT TIME ZONE 'UTC') AS first_hour,
        MAX(period_utc AT TIME ZONE 'UTC') AS last_hour
    FROM stg_eia_measurements
),
calendar (utc_hour, last_hour) AS (
    SELECT first_hour, last_hour
    FROM bounds
    WHERE first_hour IS NOT NULL

    UNION ALL

    SELECT DATEADD(hour, 1, utc_hour), last_hour
    FROM calendar
    WHERE utc_hour < last_hour
)
SELECT
    TO_CHAR(utc_hour, 'YYYYMMDDHH24')::BIGINT,
    utc_hour AT TIME ZONE 'UTC',
    utc_hour::DATE,
    EXTRACT(YEAR FROM utc_hour),
    EXTRACT(QUARTER FROM utc_hour),
    EXTRACT(MONTH FROM utc_hour),
    EXTRACT(DAY FROM utc_hour),
    EXTRACT(HOUR FROM utc_hour),
    EXTRACT(DOW FROM utc_hour),
    EXTRACT(DOW FROM utc_hour) IN (0, 6)
FROM calendar AS c
WHERE NOT EXISTS (
    SELECT 1
    FROM dim_time AS t
    WHERE t.period_utc = c.utc_hour AT TIME ZONE 'UTC'
);