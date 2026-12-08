-- GridPulse - Incremental metric dimension (SCD Type 1)

CREATE TEMP TABLE #metric_latest AS
SELECT
    s.metric_code,
    s.metric_name,
    'MWh' AS unit
FROM stg_eia_measurements AS s
JOIN (
    SELECT metric_code, MAX(period_utc) AS latest_period
    FROM stg_eia_measurements
    GROUP BY metric_code
) AS latest
    ON s.metric_code = latest.metric_code
    AND s.period_utc = latest.latest_period
GROUP BY s.metric_code, s.metric_name;

MERGE INTO dim_metric
USING #metric_latest AS s
ON dim_metric.metric_code = s.metric_code
WHEN MATCHED THEN
    UPDATE SET
        metric_name = s.metric_name,
        unit = s.unit
WHEN NOT MATCHED THEN
    INSERT (metric_code, metric_name, unit)
    VALUES (s.metric_code, s.metric_name, s.unit);

DROP TABLE #metric_latest;