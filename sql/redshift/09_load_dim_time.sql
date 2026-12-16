-- GridPulse - Carga incremental de la dimension temporal (UTC).
-- Propósito: construir un calendario continuo con granularidad horaria
-- entre la primera y la última medición disponible en Staging.
-- El calendario incluye horas sin mediciones para facilitar el análisis
-- temporal y distinguir la ausencia de datos de la ausencia de fechas.
-- La carga agrega horas nuevas sin modificar las existentes.
-- Se ejecuta dentro de la transacción del modelo dimensional.

INSERT INTO dim_time (
    time_id, period_utc, date_utc, year, quarter,
    month, day, hour, day_of_week, is_weekend
)
-- 1. Determinar los límites temporales de todo Staging en UTC.
WITH RECURSIVE bounds AS (
    SELECT
        MIN(period_utc AT TIME ZONE 'UTC') AS first_hour,
        MAX(period_utc AT TIME ZONE 'UTC') AS last_hour
    FROM stg_eia_measurements
),
-- 2. Generar una fila por hora con una CTE recursiva.
-- El caso inicial evita generar filas cuando Staging está vacío.
-- DATEADD avanza una hora hasta alcanzar el límite superior inclusivo.
calendar (utc_hour, last_hour) AS (
    SELECT first_hour, last_hour
    FROM bounds
    WHERE first_hour IS NOT NULL

    UNION ALL

    SELECT DATEADD(hour, 1, utc_hour), last_hour
    FROM calendar
    WHERE utc_hour < last_hour
)
-- 3. Construir una clave determinística YYYYMMDDHH y atributos del calendario.
-- DOW devuelve 0 para domingo y 6 para sábado en Redshift.
-- Las fechas y horas analíticas se derivan del calendario UTC.
SELECT
    TO_CHAR(utc_hour, 'YYYYMMDDHH24')::BIGINT,
    utc_hour AT TIME ZONE 'UTC',
    utc_hour::DATE,
    EXTRACT(YEAR FROM utc_hour),
    EXTRACT(QUARTER FROM utc_hour),
    EXTRACT(MONTH FROM utc_hour),
    EXTRACT(DAY FROM utc_hour),
    EXTRACT(HOUR FROM utc_hour),
    EXTRACT(DOW FROM utc_hour),
    EXTRACT(DOW FROM utc_hour) IN (0, 6)
FROM calendar AS c
-- 4. Insertar solo horas que aún no existen en la dimensión.
-- Este filtro permite repetir la carga sin duplicar horas existentes.
-- No elimina ni corrige filas previamente cargadas.
WHERE NOT EXISTS (
    SELECT 1
    FROM dim_time AS t
    WHERE t.period_utc = c.utc_hour AT TIME ZONE 'UTC'
);
