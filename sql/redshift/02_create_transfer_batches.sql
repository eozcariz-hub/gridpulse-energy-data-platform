-- GridPulse - Redshift: auditoría de transferencias.
-- Registra cada intento de transferencia desde PostgreSQL hacia Staging.
-- El loader administra los estados RUNNING, SUCCESS y FAILED y reconcilia
-- la auditoría ante errores de conexión antes de decidir un reintento.
-- La clave primaria de Redshift es informativa, no impone unicidad.

CREATE TABLE IF NOT EXISTS transfer_batches (
    -- Identificador UUID de cada intento de transferencia.
    transfer_id VARCHAR(36) NOT NULL PRIMARY KEY,

    -- Modalidad histórica o incremental, validada por el loader.
    load_type VARCHAR(20) NOT NULL,

    -- Ventana de mediciones: inicio inclusivo y fin exclusivo.
    start_period TIMESTAMPTZ NOT NULL,
    end_period TIMESTAMPTZ NOT NULL,

    -- Tiempos de ejecución. finished_at queda nulo hasta el cierre.
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,

    -- Conteos reconciliados: leídos = insertados + actualizados + sin cambios.
    records_read BIGINT NOT NULL DEFAULT 0,
    records_inserted BIGINT NOT NULL DEFAULT 0,
    records_updated BIGINT NOT NULL DEFAULT 0,
    records_unchanged BIGINT NOT NULL DEFAULT 0,

    -- Estado inicial RUNNING. El loader registra el resultado final.
    status VARCHAR(10) NOT NULL DEFAULT 'RUNNING',

    -- Información del error registrada por el loader, si corresponde.
    error_message VARCHAR(4096)
);
