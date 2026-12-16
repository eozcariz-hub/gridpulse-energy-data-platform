-- GridPulse - Data Mart de energía diaria (Redshift).
-- Propósito: exponer indicadores energéticos diarios para análisis OLAP.
-- Es una vista lógica sobre el esquema estrella, no una tabla materializada.
-- Granularidad: fecha UTC, código de región y nombre de región.
-- Si una región cambia de nombre durante un día, puede tener más de una fila.
-- Los resultados no representan necesariamente días completos ni totales nacionales.
-- CREATE OR REPLACE permite actualizar la definición de la vista.

CREATE OR REPLACE VIEW mart_energy_daily AS
SELECT
    t.date_utc,
    r.region_code,
    r.region_name,
    -- Agregar la demanda horaria en MWh sin imputar valores nulos.
    SUM(CASE WHEN m.metric_code = 'D'
        THEN f.value_mwh END) AS demand_mwh,
    -- Agregar la generación neta del día.
    SUM(CASE WHEN m.metric_code = 'NG'
        THEN f.value_mwh END) AS generation_mwh,
    -- Agregar el intercambio neto conservando su signo original.
    SUM(CASE WHEN m.metric_code = 'TI'
        THEN f.value_mwh END) AS interchange_mwh,
    -- Mayor valor horario de demanda observado durante el día (MWh).
    MAX(CASE WHEN m.metric_code = 'D'
        THEN f.value_mwh END) AS peak_hourly_demand_mwh,
    -- Contar solo las mediciones de demanda con valor no nulo.
    -- Este contador permite evaluar la cobertura diaria disponible.
    COUNT(CASE WHEN m.metric_code = 'D'
        THEN f.value_mwh END) AS demand_hours
-- Recuperar los atributos descriptivos mediante las claves dimensionales.
FROM fact_energy_hourly AS f
JOIN dim_time AS t ON f.time_id = t.time_id
JOIN dim_region AS r ON f.region_id = r.region_id
JOIN dim_metric AS m ON f.metric_id = m.metric_id
-- Consolidar por día UTC, código y nombre de región.
GROUP BY t.date_utc, r.region_code, r.region_name;
