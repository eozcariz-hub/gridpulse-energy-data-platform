-- GridPulse - Redshift: tabla de hechos de energía horaria.
-- Propósito: almacenar mediciones energéticas en el modelo dimensional estrella.
-- Granularidad: una medición por hora UTC, versión de región e indicador.
-- Las claves dimensionales se resuelven durante la carga de hechos.
-- En Redshift las restricciones PRIMARY KEY y FOREIGN KEY son informativas.
-- La unicidad y la integridad referencial se verifican en redshift_model.py.

CREATE TABLE IF NOT EXISTS fact_energy_hourly (
    -- Clave de la hora del calendario UTC.
    time_id BIGINT NOT NULL,
    -- Clave sustituta de la versión regional SCD2 vigente al medir.
    region_id BIGINT NOT NULL,
    -- Clave sustituta del indicador energético (dimensión SCD1).
    metric_id BIGINT NOT NULL,
    -- Valor en MWh. NULL conserva la ausencia de valor en la fuente.
    value_mwh DOUBLE PRECISION,
    -- Identidad lógica de cada hecho a su granularidad horaria.
    PRIMARY KEY (time_id, region_id, metric_id),
    -- Relaciones con las tres dimensiones del esquema estrella.
    FOREIGN KEY (time_id) REFERENCES dim_time (time_id),
    FOREIGN KEY (region_id) REFERENCES dim_region (region_id),
    FOREIGN KEY (metric_id) REFERENCES dim_metric (metric_id)
);
