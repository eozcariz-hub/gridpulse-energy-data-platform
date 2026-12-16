"""Coordina las transformaciones analíticas de GridPulse en Amazon Redshift.

Este módulo inicializa las tablas de Staging y auditoría y ejecuta el
modelo dimensional mediante scripts SQL versionados. Organiza las cargas
incrementales de dimensiones (SCD2 regional, SCD1 de indicadores y
calendario UTC), hechos y Data Marts. Aplica controles de calidad antes
y después de cada etapa y gestiona las transacciones de Redshift.
Las transformaciones se ejecutan en el motor analítico, no en Python.
"""

from __future__ import annotations

from pathlib import Path

import redshift_connector

from src.database.redshift_connection import get_redshift_connection


PROJECT_ROOT = Path(__file__).resolve().parents[2]
SQL_DIR = PROJECT_ROOT / "sql" / "redshift"

# Scripts de creación de estructuras dimensionales, en orden de dependencia.
DDL_SCRIPTS = (
    "03_create_dim_region.sql",
    "04_create_dim_metric.sql",
    "05_create_dim_time.sql",
    "06_create_fact_energy_hourly.sql",
)

# Primero dimensiones, luego hechos: las claves deben existir antes de referenciarlas.
LOAD_SCRIPTS = (
    "07_load_dim_region.sql",
    "08_load_dim_metric.sql",
    "09_load_dim_time.sql",
    "10_load_fact_energy_hourly.sql",
)

# Vistas SQL de consumo analítico creadas después de validar los hechos.
MART_SCRIPTS = (
    "11_create_mart_energy_daily.sql",
    "12_create_mart_forecast_accuracy.sql",
)


def execute_sql_script(
    cursor: redshift_connector.Cursor,
    filename: str,
) -> None:
    """Ejecuta las sentencias de un script SQL versionado del proyecto.

    Lee el archivo desde SQL_DIR en UTF-8 y ejecuta las sentencias no
    vacías separadas por punto y coma, en su orden original. El cursor
    pertenece a la transacción del llamador: esta función no confirma
    cambios. El separador simple es adecuado para los scripts actuales;
    no constituye un analizador SQL general.

    Args:
        cursor: Cursor activo de Redshift.
        filename: Nombre del archivo SQL dentro de SQL_DIR.

    Raises:
        OSError: Si el archivo no puede leerse.
        Exception: Propaga los errores de ejecución SQL del conector.
    """

    sql = (SQL_DIR / filename).read_text(encoding="utf-8")

    for statement in sql.split(";"):
        if statement.strip():
            cursor.execute(statement)

    print(f"OK - {filename}")


def run_quality_checks(
    cursor: redshift_connector.Cursor,
    checks: dict[str, str],
) -> None:
    """Ejecuta controles SQL que deben devolver cero inconsistencias.

    Cada consulta devuelve un conteo escalar de errores. Si el valor
    es distinto de cero, interrumpe el proceso antes de confirmar la
    transacción. Registra en el log cada control satisfactorio.

    Args:
        cursor: Cursor de la transacción activa.
        checks: Diccionario de nombres de controles y consultas SQL.

    Raises:
        ValueError: Si un control detecta inconsistencias.
        Exception: Propaga errores de ejecución de las consultas.
    """

    for name, query in checks.items():
        cursor.execute(query)
        errors = cursor.fetchone()[0]

        if errors != 0:
            raise ValueError(f"{name}: {errors}")

        print(f"OK - {name}")


def validate_source(
    cursor: redshift_connector.Cursor,
) -> None:
    """Verifica cinco condiciones del Staging antes de actualizar dimensiones.

    Controla duplicados por hora, región e indicador; nombres regionales
    y de indicadores contradictorios en una misma hora; unidades válidas;
    y conflictos con el historial regional SCD Tipo 2. Las observaciones
    anteriores a la primera vigencia de una región existente o incompatibles
    con versiones cerradas o con el inicio de la versión vigente requieren
    tratamiento controlado. Los cambios posteriores en la versión vigente
    pueden procesarse como nuevas versiones.

    Args:
        cursor: Cursor de Redshift con las estructuras dimensionales creadas.

    Raises:
        ValueError: Si alguno de los cinco controles detecta errores.
    """

    checks = {
        "Duplicate staging records": """
            SELECT COUNT(*) FROM (
                SELECT period_utc, region_code, metric_code
                FROM stg_eia_measurements
                GROUP BY period_utc, region_code, metric_code
                HAVING COUNT(*) > 1
            ) AS duplicates
        """,

        "Conflicting region names": """
            SELECT COUNT(*) FROM (
                SELECT region_code, period_utc
                FROM stg_eia_measurements
                GROUP BY region_code, period_utc
                HAVING COUNT(DISTINCT region_name) > 1
            ) AS conflicts
        """,

        "Conflicting metric names": """
            SELECT COUNT(*) FROM (
                SELECT metric_code, period_utc
                FROM stg_eia_measurements
                GROUP BY metric_code, period_utc
                HAVING COUNT(DISTINCT metric_name) > 1
            ) AS conflicts
        """,

        "Invalid units": """
            SELECT COUNT(*)
            FROM stg_eia_measurements
            WHERE unit IS NULL
                OR unit NOT IN ('MWh', 'megawatthours')
        """,

        "Historical region conflicts": """
            SELECT COUNT(*)
            FROM stg_eia_measurements AS s
            JOIN dim_region AS r
                ON s.region_code = r.region_code
                AND r.is_current = TRUE
            LEFT JOIN dim_region AS h
                ON s.region_code = h.region_code
                AND s.period_utc >= h.valid_from
                AND (
                    s.period_utc < h.valid_to
                    OR h.valid_to IS NULL
                )
            WHERE h.region_id IS NULL
                OR (
                    s.region_name <> h.region_name
                    AND (
                        h.is_current = FALSE
                        OR s.period_utc = h.valid_from
                    )
                )
        """,
    }

    run_quality_checks(cursor, checks)


def validate_dimensions(
    cursor: redshift_connector.Cursor,
) -> None:
    """Verifica diez condiciones de calidad de las dimensiones.

    Comprueba la unicidad de claves regionales y de indicadores, una sola
    versión regional vigente, validez y continuidad de períodos SCD2,
    unicidad de códigos de indicador y de claves y horas del calendario,
    y continuidad horaria del calendario. Finalmente exige una única
    correspondencia dimensional por medición, con nombre regional coherente
    con su vigencia. El calendario completo no implica mediciones completas.

    Args:
        cursor: Cursor de Redshift después de actualizar las dimensiones.

    Raises:
        ValueError: Si se detectan inconsistencias dimensionales.
    """

    checks = {
        "Duplicate region keys": """
            SELECT COUNT(*) - COUNT(DISTINCT region_id)
            FROM dim_region
        """,

        "Invalid current region versions": """
            SELECT COUNT(*) FROM (
                SELECT region_code
                FROM dim_region
                GROUP BY region_code
                HAVING SUM(
                    CASE WHEN is_current THEN 1 ELSE 0 END
                ) <> 1
            ) AS conflicts
        """,

        "Invalid region validity periods": """
            SELECT COUNT(*)
            FROM dim_region
            WHERE (is_current AND valid_to IS NOT NULL)
                OR (NOT is_current AND valid_to IS NULL)
                OR valid_to <= valid_from
        """,

        "Overlapping or discontinuous region versions": """
            SELECT COUNT(*) FROM (
                SELECT
                    valid_to,
                    LEAD(valid_from) OVER (
                        PARTITION BY region_code
                        ORDER BY valid_from, region_id
                    ) AS next_valid_from
                FROM dim_region
            ) AS versions
            WHERE next_valid_from IS NOT NULL
                AND (
                    valid_to IS NULL
                    OR valid_to <> next_valid_from
                )
        """,

        "Duplicate metric keys": """
            SELECT COUNT(*) - COUNT(DISTINCT metric_id)
            FROM dim_metric
        """,

        "Duplicate metric codes": """
            SELECT COUNT(*) FROM (
                SELECT metric_code
                FROM dim_metric
                GROUP BY metric_code
                HAVING COUNT(*) > 1
            ) AS duplicates
        """,

        "Duplicate time keys": """
            SELECT COUNT(*) - COUNT(DISTINCT time_id)
            FROM dim_time
        """,

        "Duplicate calendar hours": """
            SELECT COUNT(*) - COUNT(DISTINCT period_utc)
            FROM dim_time
        """,

        "Missing calendar hours": """
            SELECT COALESCE(
                DATEDIFF(
                    hour,
                    MIN(period_utc AT TIME ZONE 'UTC'),
                    MAX(period_utc AT TIME ZONE 'UTC')
                ) + 1 - COUNT(*),
                0
            )
            FROM dim_time
        """,

        "Invalid dimensional mappings": """
            SELECT COUNT(*) FROM (
                SELECT
                    s.period_utc,
                    s.region_code,
                    s.metric_code
                FROM stg_eia_measurements AS s
                LEFT JOIN dim_time AS t
                    ON s.period_utc = t.period_utc
                LEFT JOIN dim_region AS r
                    ON s.region_code = r.region_code
                    AND s.period_utc >= r.valid_from
                    AND (
                        s.period_utc < r.valid_to
                        OR r.valid_to IS NULL
                    )
                LEFT JOIN dim_metric AS m
                    ON s.metric_code = m.metric_code
                GROUP BY
                    s.period_utc,
                    s.region_code,
                    s.metric_code
                HAVING COUNT(t.time_id) <> 1
                    OR COUNT(r.region_id) <> 1
                    OR COUNT(m.metric_id) <> 1
                    OR SUM(
                        CASE
                            WHEN s.region_name <> r.region_name
                            THEN 1 ELSE 0
                        END
                    ) <> 0
            ) AS invalid_mappings
        """,
    }

    run_quality_checks(cursor, checks)


def validate_model(
    cursor: redshift_connector.Cursor,
) -> None:
    """Comprueba cuatro condiciones de integridad del modelo dimensional.

    Contrasta la cantidad de filas entre Staging y hechos, la unicidad
    de la clave dimensional compuesta, la ausencia de hechos huérfanos
    y la correspondencia de claves y valores, incluidos los nulos, con
    el Staging. Utiliza la versión regional válida para cada hora.
    Se ejecuta después de validar las correspondencias dimensionales.

    Args:
        cursor: Cursor de Redshift después de actualizar los hechos.

    Raises:
        ValueError: Si existen diferencias o violaciones de integridad.
    """

    checks = {
        "Staging and fact count difference": """
            SELECT ABS(
                (SELECT COUNT(*) FROM stg_eia_measurements)
                -
                (SELECT COUNT(*) FROM fact_energy_hourly)
            )
        """,

        "Duplicate fact records": """
            SELECT COUNT(*) FROM (
                SELECT time_id, region_id, metric_id
                FROM fact_energy_hourly
                GROUP BY time_id, region_id, metric_id
                HAVING COUNT(*) > 1
            ) AS duplicates
        """,

        "Orphan fact records": """
            SELECT COUNT(*)
            FROM fact_energy_hourly AS f
            LEFT JOIN dim_time AS t
                ON f.time_id = t.time_id
            LEFT JOIN dim_region AS r
                ON f.region_id = r.region_id
            LEFT JOIN dim_metric AS m
                ON f.metric_id = m.metric_id
            WHERE t.time_id IS NULL
                OR r.region_id IS NULL
                OR m.metric_id IS NULL
        """,

        "Measurement value or key differences": """
            SELECT COUNT(*)
            FROM stg_eia_measurements AS s
            JOIN dim_time AS t
                ON s.period_utc = t.period_utc
            JOIN dim_region AS r
                ON s.region_code = r.region_code
                AND s.period_utc >= r.valid_from
                AND (
                    s.period_utc < r.valid_to
                    OR r.valid_to IS NULL
                )
            JOIN dim_metric AS m
                ON s.metric_code = m.metric_code
            LEFT JOIN fact_energy_hourly AS f
                ON t.time_id = f.time_id
                AND r.region_id = f.region_id
                AND m.metric_id = f.metric_id
            WHERE f.time_id IS NULL
                OR f.value_mwh <> s.value_mwh
                OR (
                    f.value_mwh IS NULL
                    AND s.value_mwh IS NOT NULL
                )
                OR (
                    f.value_mwh IS NOT NULL
                    AND s.value_mwh IS NULL
                )
        """,
    }

    run_quality_checks(cursor, checks)


def validate_marts(
    cursor: redshift_connector.Cursor,
) -> None:
    """Verifica dos controles de cobertura de las vistas analíticas.

    Compara las horas de demanda no nula del mart energético con Staging
    y las horas comparadas del mart de pronóstico con los pares D/DF no
    nulos por hora y región. Son controles de cobertura, no una prueba
    exhaustiva de cada fórmula o valor agregado de las vistas.

    Args:
        cursor: Cursor de Redshift con los Data Marts creados.

    Raises:
        ValueError: Si los conteos de cobertura no coinciden.
    """

    checks = {
        "Daily energy mart demand coverage": """
            SELECT ABS(
                (
                    SELECT COALESCE(SUM(demand_hours), 0)
                    FROM mart_energy_daily
                )
                -
                (
                    SELECT COUNT(value_mwh)
                    FROM stg_eia_measurements
                    WHERE metric_code = 'D'
                )
            )
        """,

        "Forecast accuracy mart coverage": """
            SELECT ABS(
                (
                    SELECT COALESCE(SUM(compared_hours), 0)
                    FROM mart_forecast_accuracy
                )
                -
                (
                    SELECT COUNT(*) FROM (
                        SELECT period_utc, region_code
                        FROM stg_eia_measurements
                        WHERE metric_code IN ('D', 'DF')
                            AND value_mwh IS NOT NULL
                        GROUP BY period_utc, region_code
                        HAVING COUNT(DISTINCT metric_code) = 2
                    ) AS forecast_pairs
                )
            )
        """,
    }

    run_quality_checks(cursor, checks)


def print_model_summary(
    cursor: redshift_connector.Cursor,
) -> None:
    """Muestra los conteos de dimensiones, hechos y Data Marts.

    Consulta seis objetos del modelo y registra sus cantidades en el log
    para facilitar el seguimiento de la ejecución. No modifica datos ni
    reemplaza los controles de calidad ejecutados previamente.

    Args:
        cursor: Cursor activo de Redshift.
    """

    tables = (
        "dim_region",
        "dim_metric",
        "dim_time",
        "fact_energy_hourly",
        "mart_energy_daily",
        "mart_forecast_accuracy",
    )

    print("\nDimensional model summary")
    print("-" * 50)

    for table in tables:
        cursor.execute(f"SELECT COUNT(*) FROM {table}")
        records = cursor.fetchone()[0]
        print(f"{table}: {records:,}")

    print("-" * 50)


def initialize_redshift() -> None:
    """Inicializa las tablas de entrada y auditoría en Redshift.

    Ejecuta los scripts 01 y 02 dentro del esquema previamente configurado.
    Sus instrucciones CREATE TABLE IF NOT EXISTS permiten reutilizar las
    tablas existentes. Confirma la transacción al completar ambos scripts;
    ante un error intenta revertirla, propaga la excepción y cierra la
    conexión. No crea el esquema externo ni realiza la carga dimensional.

    Raises:
        Exception: Propaga errores de conexión, lectura o ejecución SQL.
    """

    conn = get_redshift_connection()

    try:
        conn.autocommit = False

        with conn.cursor() as cursor:
            execute_sql_script(
                cursor,
                "01_create_stg_eia_measurements.sql",
            )
            execute_sql_script(
                cursor,
                "02_create_transfer_batches.sql",
            )

        conn.commit()

        print("Redshift initialized successfully.")

    except Exception:
        try:
            conn.rollback()
        except Exception:
            print("ERROR - Rollback could not be confirmed.")

        raise

    finally:
        conn.close()


def update_dimensional_model() -> None:
    """Actualiza el esquema estrella y los Data Marts en una transacción.

    Ejecuta ocho etapas: creación de estructuras, validación del Staging,
    actualización de dimensiones, validación dimensional, actualización
    de hechos, validación del modelo, creación de vistas y validación de
    cobertura. Los scripts 03 a 12 realizan las transformaciones SQL
    dentro de Redshift (ELT). Los 21 controles se agrupan en 5 de origen,
    10 dimensionales, 4 del modelo y 2 de cobertura de Data Marts.

    Confirma los cambios solamente tras completar las etapas y el resumen.
    Ante un error intenta ejecutar rollback y propaga la excepción para
    que el llamador, incluido Airflow, pueda registrar el fallo. Cierra
    la conexión al finalizar. Si el rollback falla, informa que no pudo
    confirmarse; no garantiza una reversión en ese caso.

    Raises:
        ValueError: Si algún control de calidad detecta inconsistencias.
        Exception: Propaga otros errores de conexión o ejecución SQL.
    """

    print("Starting GridPulse dimensional model update...")

    conn = get_redshift_connection()

    try:
        conn.autocommit = False

        with conn.cursor() as cursor:

            print("\n[1/8] Creating dimensional structures")

            for filename in DDL_SCRIPTS:
                execute_sql_script(cursor, filename)

            print("\n[2/8] Validating staging data")

            validate_source(cursor)

            print("\n[3/8] Updating dimensions")

            for filename in LOAD_SCRIPTS[:-1]:
                execute_sql_script(cursor, filename)

            print("\n[4/8] Validating dimensions")

            validate_dimensions(cursor)

            print("\n[5/8] Updating fact table")

            execute_sql_script(cursor, LOAD_SCRIPTS[-1])

            print("\n[6/8] Validating dimensional model")

            validate_model(cursor)

            print("\n[7/8] Creating data marts")

            for filename in MART_SCRIPTS:
                execute_sql_script(cursor, filename)

            print("\n[8/8] Validating data marts")

            validate_marts(cursor)

            print_model_summary(cursor)

        conn.commit()

        print("\nCOMMIT - Transaction completed successfully.")
        print("GridPulse dimensional model updated successfully.")

    except Exception:
        try:
            conn.rollback()
            print("\nROLLBACK - Transaction reverted.")
        except Exception:
            print("\nERROR - Rollback could not be confirmed.")

        raise

    finally:
        conn.close()


if __name__ == "__main__":
    update_dimensional_model()
