-- GridPulse - Redshift: dimensión de indicadores energéticos (SCD Tipo 1).
-- Propósito: centralizar los atributos descriptivos de los indicadores EIA
-- y proporcionar una clave sustituta para la tabla de hechos.
-- SCD Tipo 1: el script de carga actualiza los atributos sin conservar
-- versiones históricas del indicador.

CREATE TABLE IF NOT EXISTS dim_metric (
    -- Clave sustituta generada por Redshift para relacionar los hechos.
    metric_id BIGINT IDENTITY(1, 1) NOT NULL,

    -- Clave de negocio del indicador (D, DF, NG o TI).
    metric_code VARCHAR(2) NOT NULL,

    -- Nombre descriptivo y unidad de medida del indicador.
    metric_name VARCHAR(100) NOT NULL,
    unit VARCHAR(30) NOT NULL,

    -- En Redshift la clave primaria es informativa, no fuerza unicidad.
    -- El módulo redshift_model.py verifica claves y códigos duplicados.
    PRIMARY KEY (metric_id)
);
