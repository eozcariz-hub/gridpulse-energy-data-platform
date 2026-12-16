-- GridPulse - Carga incremental de la dimensión regional (SCD Tipo 2).
-- Propósito: conservar el historial de nombres de cada región sin modificar
-- los atributos descriptivos de las versiones históricas.
-- Granularidad: una fila por versión de region_code.
-- Vigencia: intervalo [valid_from, valid_to), con fin exclusivo.
-- Una versión vigente tiene valid_to NULL e is_current TRUE.
-- Se ejecuta después de validate_source y dentro de la transacción
-- coordinada por update_dimensional_model. Los conflictos históricos
-- detectados por los controles requieren un reprocesamiento controlado.
-- El script no elimina versiones históricas ni reconstruye la dimensión.

-- 1. Identificar las nuevas versiones y materializarlas en una tabla temporal.
-- La tabla temporal permite reutilizar los mismos cambios al cerrar e insertar
-- versiones, sin recalcularlos después de modificar dim_region.
CREATE TEMP TABLE #region_changes AS
WITH observations AS (
    -- Eliminar repeticiones del mismo nombre regional en una misma hora,
    -- independientemente del indicador. Para regiones existentes se consideran
    -- solo observaciones posteriores al inicio de la versión vigente.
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
    -- LAG recupera el nombre de la observación anterior de la misma región.
    -- El orden temporal permite detectar cambios sucesivos, incluso retornos
    -- a un nombre utilizado anteriormente.
    SELECT *,
        LAG(region_name) OVER (
            PARTITION BY region_code
            ORDER BY period_utc
        ) AS previous_name
    FROM observations
),
versions AS (
    -- Crear una versión cuando aparece una región nueva o cambia su nombre.
    -- COALESCE usa el nombre registrado si no existe una observación previa.
    -- La primera hora observada del cambio define el inicio de vigencia.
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
    -- LEAD obtiene el inicio de la siguiente versión como fin de la actual.
    -- La última versión de cada región queda sin fecha de finalización.
    LEAD(valid_from) OVER (
        PARTITION BY region_code
        ORDER BY valid_from
    ) AS valid_to
FROM versions;

-- 2. Cerrar la versión previamente vigente de cada región con cambios.
-- El primer cambio detectado establece su fin exclusivo de vigencia.
-- No se modifican el nombre ni la clave sustituta de las versiones cerradas.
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

-- 3. Insertar las nuevas versiones con sus intervalos de vigencia.
-- Redshift genera region_id mediante IDENTITY. Solo la última versión
-- de cada región se marca como vigente, al tener valid_to NULL.
-- Si no se detectan cambios, no se cierran ni insertan versiones.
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

-- 4. Liberar la tabla temporal. Los controles posteriores verifican claves,
-- una única versión vigente, continuidad de intervalos y mapeos dimensionales.
DROP TABLE #region_changes;
