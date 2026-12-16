-- GridPulse - Redshift: dimensión temporal (UTC).
-- Propósito: proporcionar un calendario horario común al modelo dimensional.
-- Granularidad: una fila por hora UTC, incluso para horas sin mediciones.
-- Los atributos de calendario facilitan agrupaciones y filtros analíticos.
-- La población y ampliación del calendario se realizan en el script 09.

CREATE TABLE IF NOT EXISTS dim_time (
    -- Clave de la dimensión utilizada por la tabla de hechos.
    time_id BIGINT NOT NULL,

    -- Instante horario y fecha de referencia en UTC.
    period_utc TIMESTAMPTZ NOT NULL,
    date_utc DATE NOT NULL,

    -- Atributos para agregaciones anuales, trimestrales, mensuales y diarias.
    year SMALLINT NOT NULL,
    quarter SMALLINT NOT NULL,
    month SMALLINT NOT NULL,
    day SMALLINT NOT NULL,

    -- Atributos para analizar perfiles horarios y días de la semana.
    hour SMALLINT NOT NULL,
    day_of_week SMALLINT NOT NULL,
    is_weekend BOOLEAN NOT NULL,

    -- En Redshift la clave primaria es informativa.
    -- La unicidad y la continuidad horaria se comprueban en redshift_model.py.
    PRIMARY KEY (time_id)
);
