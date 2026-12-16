-- GridPulse - Data Mart diario de precisión del pronóstico de demanda.
-- Propósito: comparar la demanda real (D) con la pronosticada (DF)
-- y calcular indicadores de error a partir del modelo dimensional.
-- Granularidad: una fila por fecha UTC, código y nombre de región.
-- Se crea una vista lógica, no una tabla de resultados materializados.
-- Ejecutar dentro de la transacción de actualización del modelo dimensional.

CREATE OR REPLACE VIEW mart_forecast_accuracy AS
-- 1. Alinear ambas mediciones en una misma hora y región.
-- La agregación condicional con MAX transforma las filas D y DF en columnas.
-- La unicidad de los hechos se controla antes de crear esta vista.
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
-- 2. Agregar los pares horarios válidos por día y región.
-- compared_hours cuenta pares no nulos, incluso si la demanda real es cero.
-- Bias: error medio con signo (real menos pronóstico).
-- Un bias positivo indica subestimación media y uno negativo sobreestimación.
-- MAE: error absoluto medio expresado en MWh.
-- MAPE: error porcentual absoluto medio respecto de la demanda real.
-- NULLIF evita dividir por cero y AVG excluye esos cocientes nulos del MAPE.
-- Por ello el MAPE puede utilizar menos horas que compared_hours.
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
-- Excluir las horas que no tienen ambas mediciones disponibles.
WHERE actual_demand IS NOT NULL
    AND forecast_demand IS NOT NULL
GROUP BY date_utc, region_code, region_name;
