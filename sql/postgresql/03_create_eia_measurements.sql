-- GridPulse - PostgreSQL: mediciones energéticas operacionales (OLTP).
-- Consolida las mediciones de EIA provenientes de Staging Parquet.
-- Granularidad: una medición por hora, región e indicador.
-- Conserva el contenido vigente y la referencia al lote que lo insertó
-- o modificó. No almacena versiones sucesivas de una misma medición.
-- Requiere la creación previa del esquema y de operational.load_batches.

CREATE TABLE IF NOT EXISTS operational.eia_measurements (
    -- Instante de la medición. TIMESTAMPTZ representa un instante absoluto;
    -- la visualización depende de la zona horaria de la sesión.
    period_utc TIMESTAMPTZ NOT NULL,

    -- Código de negocio y nombre descriptivo de la región EIA.
    region_code TEXT NOT NULL,
    region_name TEXT NOT NULL,

    -- Indicadores: demanda (D), pronóstico de demanda (DF), generación
    -- neta (NG) e intercambio neto (TI).
    metric_code TEXT NOT NULL
        CHECK (metric_code IN ('D', 'DF', 'NG', 'TI')),

    metric_name TEXT NOT NULL,

    -- Magnitud numérica; NULL conserva las mediciones sin valor publicado.
    -- No se reemplazan los faltantes por cero.
    value_mwh DOUBLE PRECISION,

    -- Unidad original de EIA: megawatthours (MWh).
    unit TEXT NOT NULL
        CHECK (unit = 'megawatthours'),

    -- Metadatos de procedencia y procesamiento para trazabilidad.
    source_file TEXT NOT NULL,

    load_type TEXT NOT NULL
        CHECK (load_type IN ('historical', 'incremental')),

    processed_at_utc TIMESTAMPTZ NOT NULL,

    -- Identificador del lote responsable del contenido vigente.
    load_id BIGINT NOT NULL,

    -- Clave de negocio compuesta: impide duplicados y permite el UPSERT.
    PRIMARY KEY (period_utc, region_code, metric_code),

    -- Integridad referencial con la tabla de auditoría de cargas.
    FOREIGN KEY (load_id)
        REFERENCES operational.load_batches (load_id),

    -- Rechaza demanda negativa (D) sin prohibir valores negativos en
    -- otros indicadores. El CHECK permite NULL según la semántica SQL.
    CHECK (metric_code <> 'D' OR value_mwh >= 0)
);
