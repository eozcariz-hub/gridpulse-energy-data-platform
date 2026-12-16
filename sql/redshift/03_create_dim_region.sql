-- GridPulse - Redshift: dimensión regional (SCD Tipo 2).
-- Propósito: conservar el historial de cambios de nombre de cada región.
-- Cada fila representa una versión de una región, no una región única.
-- La carga de versiones y el cierre de vigencias se realizan en
-- 07_load_dim_region.sql y se validan desde redshift_model.py.

CREATE TABLE IF NOT EXISTS dim_region (
    -- Clave sustituta generada por Redshift para cada versión dimensional.
    region_id BIGINT IDENTITY(1, 1) NOT NULL,
    -- Clave de negocio de EIA, compartida por las versiones de una región.
    region_code VARCHAR(20) NOT NULL,
    region_name VARCHAR(255) NOT NULL,

    -- Vigencia temporal: inicio inclusivo y fin exclusivo.
    -- Una versión vigente mantiene valid_to en NULL e is_current en TRUE.
    valid_from TIMESTAMPTZ NOT NULL,
    valid_to TIMESTAMPTZ,
    is_current BOOLEAN NOT NULL DEFAULT TRUE,

    -- Clave primaria informativa en Redshift: la unicidad y coherencia
    -- de las versiones se comprueban mediante controles explícitos.
    PRIMARY KEY (region_id)
);
