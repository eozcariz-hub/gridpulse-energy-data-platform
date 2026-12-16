-- GridPulse - Carga incremental de la dimensión de indicadores (SCD Tipo 1).
-- Propósito: mantener una fila por código de indicador con sus atributos
-- descriptivos más recientes, sin conservar versiones históricas.
-- Se ejecuta después de validar Staging y dentro de la transacción del modelo.

-- 1. Obtener los atributos correspondientes a la última hora observada
-- para cada indicador. MAX(period_utc) identifica esa hora por código.
-- El JOIN recupera sus nombres y GROUP BY consolida las observaciones
-- repetidas de distintas regiones. La unidad se normaliza a MWh.
-- El control previo de nombres conflictivos evita múltiples nombres
-- para un mismo código y período.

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

-- 2. Consolidar por clave de negocio (metric_code).
-- Si el indicador existe, se sobrescriben sus atributos descriptivos
-- manteniendo metric_id. Si no existe, se inserta una nueva fila y
-- Redshift genera su clave sustituta mediante IDENTITY.
-- El MERGE no compara atributos antes del UPDATE, por lo que repetir
-- la carga conserva el estado lógico aunque vuelva a ejecutar escrituras.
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

-- 3. Eliminar la tabla temporal de trabajo tras consolidar la dimensión.
DROP TABLE #metric_latest;
