-- GridPulse - Redshift: tabla de entrada del Data Warehouse.
-- Recibe las mediciones consolidadas en PostgreSQL antes de ejecutar
-- las transformaciones SQL del modelo dimensional.
-- Se crea en el esquema activo de la conexión sin eliminar datos existentes.

CREATE TABLE IF NOT EXISTS stg_eia_measurements (
    -- Granularidad horaria: instante UTC, región e indicador.
    period_utc TIMESTAMPTZ NOT NULL,

    region_code VARCHAR(20) NOT NULL,
    region_name VARCHAR(255) NOT NULL,

    -- Código y nombre del indicador energético recibido desde PostgreSQL.
    metric_code VARCHAR(2) NOT NULL,
    metric_name VARCHAR(100) NOT NULL,

    -- Valor en MWh: admite NULL para conservar mediciones sin valor informado.
    value_mwh DOUBLE PRECISION,

    -- Unidad original: la normalización analítica se realiza en el DW.
    unit VARCHAR(30) NOT NULL,

    -- Metadatos de procedencia y procesamiento de la medición.
    source_file VARCHAR(512) NOT NULL,
    load_type VARCHAR(20) NOT NULL,
    processed_at_utc TIMESTAMPTZ NOT NULL,

    -- Identificador de carga de PostgreSQL conservado para trazabilidad.
    load_id BIGINT NOT NULL,

    -- Clave de negocio utilizada por el MERGE y los controles de duplicados.
    -- En Redshift la PRIMARY KEY es informativa y no impone unicidad.
    -- El pipeline valida explícitamente la ausencia de claves duplicadas.
    PRIMARY KEY (period_utc, region_code, metric_code)
);
