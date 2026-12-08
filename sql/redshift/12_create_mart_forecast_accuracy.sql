-- GridPulse - Daily forecast accuracy data mart

CREATE OR REPLACE VIEW mart_forecast_accuracy AS
WITH hourly AS (
    SELECT
        t.date_utc,
        t.time_id,
        r.region_code,
        r.region_name,
        MAX(CASE WHEN m.metric_code = 'D'
            THEN f.value_mwh END) AS actual_demand,
        MAX(CASE WHEN m.metric_code = 'DF'
            THEN f.value_mwh END) AS forecast_demand
    FROM fact_energy_hourly AS f
    JOIN dim_time AS t ON f.time_id = t.time_id
    JOIN dim_region AS r ON f.region_id = r.region_id
    JOIN dim_metric AS m ON f.metric_id = m.metric_id
    WHERE m.metric_code IN ('D', 'DF')
    GROUP BY t.date_utc, t.time_id,
        r.region_code, r.region_name
)
SELECT
    date_utc,
    region_code,
    region_name,
    COUNT(*) AS compared_hours,
    AVG(actual_demand - forecast_demand) AS bias_mwh,
    AVG(ABS(actual_demand - forecast_demand)) AS mae_mwh,
    AVG(
        ABS(actual_demand - forecast_demand)
        / NULLIF(ABS(actual_demand), 0)
    ) * 100 AS mape_pct
FROM hourly
WHERE actual_demand IS NOT NULL
    AND forecast_demand IS NOT NULL
GROUP BY date_utc, region_code, region_name;