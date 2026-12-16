-- GridPulse - PostgreSQL: auditoría de cargas operacionales.
-- Registra un lote por archivo Parquet procesado por postgres_loader.py.
-- Conserva la identificación, tiempos, resultado y conteos de cada carga.
-- El cargador registra RUNNING antes de consolidar las mediciones y
-- actualiza el estado a SUCCESS o FAILED según el resultado de la operación.
-- IF NOT EXISTS permite inicializar la tabla sin eliminar registros previos.

CREATE TABLE IF NOT EXISTS operational.load_batches (
    -- Identificador generado por PostgreSQL; permite vincular mediciones con su carga.
    load_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    -- Distingue cargas históricas e incrementales.
    load_type TEXT NOT NULL
        CHECK (load_type IN ('historical', 'incremental')),

    -- Nombre del archivo Parquet de origen para trazabilidad.
    source_file TEXT NOT NULL,

    -- Marcas temporales con zona horaria; finished_at permanece nulo hasta el cierre.
    started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    finished_at TIMESTAMPTZ,

    -- Conteos no negativos. La reconciliación entre categorías se realiza en Python.
    -- inserted: claves nuevas; updated: cambios de contenido permitidos.
    -- unchanged: contenido idéntico; skipped: cambios históricos bloqueados
    -- por la prioridad de las cargas incrementales; rejected: contador de rechazos.
    records_read BIGINT NOT NULL DEFAULT 0 CHECK (records_read >= 0),
    records_inserted BIGINT NOT NULL DEFAULT 0 CHECK (records_inserted >= 0),
    records_updated BIGINT NOT NULL DEFAULT 0 CHECK (records_updated >= 0),
    records_unchanged BIGINT NOT NULL DEFAULT 0 CHECK (records_unchanged >= 0),
    records_skipped BIGINT NOT NULL DEFAULT 0 CHECK (records_skipped >= 0),
    records_rejected BIGINT NOT NULL DEFAULT 0 CHECK (records_rejected >= 0),

    -- Estado inicial RUNNING; el cargador registra SUCCESS o FAILED al finalizar.
    status TEXT NOT NULL DEFAULT 'RUNNING'
        CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED')),

    -- Información del error registrada por el cargador cuando falla una carga.
    error_message TEXT,

    -- Impide registrar un fin anterior al inicio; admite NULL mientras no haya cierre.
    CHECK (finished_at >= started_at)
);
