-- GridPulse - Incremental hourly fact table
-- Execute within a transaction after quality checks.

CREATE TEMP TABLE #fact_expected AS
SELECT
    t.time_id,
    r.region_id,
    s.region_code,
    m.metric_id,
    s.value_mwh
FROM stg_eia_measurements AS s
JOIN dim_time AS t
    ON s.period_utc = t.period_utc
JOIN dim_region AS r
    ON s.region_code = r.region_code
    AND s.period_utc >= r.valid_from
    AND (s.period_utc < r.valid_to OR r.valid_to IS NULL)
JOIN dim_metric AS m
    ON s.metric_code = m.metric_code;

-- Identify new and modified measurements
CREATE TEMP TABLE #fact_delta AS
SELECT
    e.time_id,
    e.region_id,
    e.metric_id,
    e.value_mwh,
    f.region_id AS old_region_id
FROM #fact_expected AS e
LEFT JOIN (
    SELECT f.*, r.region_code
    FROM fact_energy_hourly AS f
    JOIN dim_region AS r
        ON f.region_id = r.region_id
) AS f
    ON e.time_id = f.time_id
    AND e.region_code = f.region_code
    AND e.metric_id = f.metric_id
WHERE f.time_id IS NULL
    OR e.region_id <> f.region_id
    OR e.value_mwh <> f.value_mwh
    OR (e.value_mwh IS NULL AND f.value_mwh IS NOT NULL)
    OR (e.value_mwh IS NOT NULL AND f.value_mwh IS NULL);

-- Remove obsolete SCD2 references
DELETE FROM fact_energy_hourly
USING #fact_delta AS d
WHERE fact_energy_hourly.time_id = d.time_id
    AND fact_energy_hourly.region_id = d.old_region_id
    AND fact_energy_hourly.metric_id = d.metric_id
    AND d.old_region_id <> d.region_id;

-- Insert or update changed measurements
MERGE INTO fact_energy_hourly
USING #fact_delta AS d
ON fact_energy_hourly.time_id = d.time_id
    AND fact_energy_hourly.region_id = d.region_id
    AND fact_energy_hourly.metric_id = d.metric_id
WHEN MATCHED THEN
    UPDATE SET value_mwh = d.value_mwh
WHEN NOT MATCHED THEN
    INSERT (time_id, region_id, metric_id, value_mwh)
    VALUES (d.time_id, d.region_id, d.metric_id, d.value_mwh);

DROP TABLE #fact_delta;
DROP TABLE #fact_expected;