-- GridPulse - Carga incremental de la tabla de hechos horaria.
-- Propósito: consolidar las mediciones de Staging en el esquema estrella,
-- manteniendo una fila por hora UTC, versión regional e indicador.
-- Ejecutar dentro de la transacción del modelo, después de validar Staging
-- y dimensiones. Los controles posteriores verifican la integridad del resultado.
-- Se consulta todo Staging para detectar diferencias, pero se modifican
-- únicamente los hechos nuevos o aquellos cuyo valor o versión regional cambia.

-- 1. Resolver las claves dimensionales de las mediciones esperadas.
-- La hora y el indicador se vinculan por sus claves de negocio.
-- Para la región SCD2 se selecciona la versión válida en la hora de medición,
-- con inicio inclusivo y fin exclusivo. Un fin nulo indica vigencia abierta.
-- Se conserva region_code para comparar la identidad lógica de la medición
-- aunque cambie su clave sustituta regional.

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

-- 2. Identificar el delta de mediciones nuevas o modificadas.
-- La comparación utiliza hora, código regional e indicador, de modo que
-- un cambio de versión SCD2 se detecte como cambio del mismo hecho lógico.
-- Se incluye una medición si aún no existe, cambia region_id o cambia el valor.
-- Las comparaciones explícitas con NULL detectan también transiciones
-- entre un valor conocido y un valor nulo, sin confundir NULL con cero.
-- Los registros sin diferencias quedan fuera del delta.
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

-- 3. Eliminar referencias obsoletas a versiones regionales SCD2.
-- Si la clave regional asignada a una medición cambió, se elimina la fila
-- asociada a la versión anterior antes de consolidar la nueva clave.
-- Esto evita conservar dos hechos para la misma medición lógica.
DELETE FROM fact_energy_hourly
USING #fact_delta AS d
WHERE fact_energy_hourly.time_id = d.time_id
    AND fact_energy_hourly.region_id = d.old_region_id
    AND fact_energy_hourly.metric_id = d.metric_id
    AND d.old_region_id <> d.region_id;

-- 4. Consolidar únicamente el delta mediante MERGE.
-- La coincidencia se establece sobre la clave dimensional compuesta.
-- Si existe el hecho, se actualiza su valor. Si no existe, se inserta.
-- Una reejecución con datos y dimensiones sin cambios deja el delta vacío
-- y no modifica las mediciones existentes.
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

-- 5. Eliminar las tablas temporales de trabajo de esta ejecución.
DROP TABLE #fact_delta;
DROP TABLE #fact_expected;
