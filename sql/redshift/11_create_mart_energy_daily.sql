-- GridPulse - Daily energy data mart

CREATE OR REPLACE VIEW mart_energy_daily AS
SELECT
    t.date_utc,
    r.region_code,
    r.region_name,
    SUM(CASE WHEN m.metric_code = 'D'
        THEN f.value_mwh END) AS demand_mwh,
    SUM(CASE WHEN m.metric_code = 'NG'
        THEN f.value_mwh END) AS generation_mwh,
    SUM(CASE WHEN m.metric_code = 'TI'
        THEN f.value_mwh END) AS interchange_mwh,
    MAX(CASE WHEN m.metric_code = 'D'
        THEN f.value_mwh END) AS peak_hourly_demand_mwh,
    COUNT(CASE WHEN m.metric_code = 'D'
        THEN f.value_mwh END) AS demand_hours
FROM fact_energy_hourly AS f
JOIN dim_time AS t ON f.time_id = t.time_id
JOIN dim_region AS r ON f.region_id = r.region_id
JOIN dim_metric AS m ON f.metric_id = m.metric_id
GROUP BY t.date_utc, r.region_code, r.region_name;