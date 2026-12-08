-- GridPulse - Incremental region dimension (SCD Type 2)
-- Execute after quality checks, within a transaction.

CREATE TEMP TABLE #region_changes AS
WITH observations AS (
    SELECT DISTINCT
        s.region_code,
        s.region_name,
        s.period_utc,
        r.region_name AS registered_name
    FROM stg_eia_measurements AS s
    LEFT JOIN dim_region AS r
        ON s.region_code = r.region_code
        AND r.is_current = TRUE
    WHERE r.region_id IS NULL
        OR s.period_utc > r.valid_from
),
changes AS (
    SELECT *,
        LAG(region_name) OVER (
            PARTITION BY region_code
            ORDER BY period_utc
        ) AS previous_name
    FROM observations
),
versions AS (
    SELECT
        region_code,
        region_name,
        period_utc AS valid_from
    FROM changes
    WHERE COALESCE(previous_name, registered_name) IS NULL
       OR region_name <> COALESCE(previous_name, registered_name)
)
SELECT
    region_code,
    region_name,
    valid_from,
    LEAD(valid_from) OVER (
        PARTITION BY region_code
        ORDER BY valid_from
    ) AS valid_to
FROM versions;

-- Close previous versions
UPDATE dim_region
SET
    valid_to = c.first_change,
    is_current = FALSE
FROM (
    SELECT region_code, MIN(valid_from) AS first_change
    FROM #region_changes
    GROUP BY region_code
) AS c
WHERE dim_region.region_code = c.region_code
    AND dim_region.is_current = TRUE;

-- Insert new versions
INSERT INTO dim_region (
    region_code,
    region_name,
    valid_from,
    valid_to,
    is_current
)
SELECT
    region_code,
    region_name,
    valid_from,
    valid_to,
    valid_to IS NULL
FROM #region_changes;

DROP TABLE #region_changes;