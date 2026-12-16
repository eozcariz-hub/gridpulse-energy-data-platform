"""Persistencia operacional de mediciones EIA en PostgreSQL (OLTP).

Lee los archivos Parquet de Staging, valida su estructura mínima y consolida
las mediciones mediante COPY y UPSERT. La clave de negocio está formada por
period_utc, region_code y metric_code. Conserva la trazabilidad de cada carga
mediante operational.load_batches y evita actualizar mediciones sin cambios.

La carga se realiza por archivo: se registra primero el lote y luego se
consolidan sus mediciones y su estado SUCCESS en una misma transacción.
Ante errores se intenta registrar FAILED después de revertir la transacción.
Este módulo no realiza el modelado dimensional ni la transferencia a Redshift.
"""

from pathlib import Path

import polars as pl
import psycopg

from src.database.postgres_connection import get_postgres_connection


# Orden de las columnas de Staging: debe coincidir con COPY.
STAGING_COLUMNS = [
    "period_utc",
    "region_code",
    "region_name",
    "metric_code",
    "metric_name",
    "value_mwh",
    "unit",
    "source_file",
    "load_type",
    "processed_at_utc",
]


def read_parquet_file(file_path: Path) -> pl.DataFrame:
    """Lee un archivo Parquet y verifica su estructura mínima.

    Comprueba que estén presentes las columnas de Staging requeridas y que
    el archivo contenga registros. Selecciona las columnas en el orden que
    espera COPY, excluyendo las columnas adicionales que pudiera contener.

    Args:
        file_path: Ruta del archivo Parquet generado por la transformación.

    Returns:
        DataFrame de Polars con las columnas requeridas, en orden definido.

    Raises:
        ValueError: Si faltan columnas obligatorias o el archivo está vacío.
        Las excepciones de lectura de Polars se propagan al llamador.
    """

    df = pl.read_parquet(file_path)

    missing_columns = set(STAGING_COLUMNS) - set(df.columns)

    if missing_columns:
        raise ValueError(f"Missing columns: {missing_columns}")

    if df.is_empty():
        raise ValueError("Parquet file is empty")

    return df.select(STAGING_COLUMNS)


def register_load(
    conn: psycopg.Connection,
    file_path: Path,
    load_type: str,
    records_read: int,
) -> int:
    """Registra el inicio de una carga en la tabla de auditoría.

    Inserta el nombre del archivo, el tipo de carga y el total de mediciones
    leídas. Recupera el identificador generado por PostgreSQL mediante
    RETURNING; el llamador confirma este registro antes de cargar los datos.

    Args:
        conn: Conexión activa a PostgreSQL.
        file_path: Ruta del archivo de origen (se registra su nombre).
        load_type: Tipo de carga, historical o incremental.
        records_read: Cantidad de registros leídos del Parquet.

    Returns:
        Identificador load_id del lote, utilizado para vincular mediciones
        y auditoría.

    Raises:
        RuntimeError: Si no se obtiene el identificador del lote.
    """

    with conn.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO operational.load_batches (
                source_file,
                load_type,
                records_read
            )
            VALUES (%s, %s, %s)
            RETURNING load_id;
            """,
            (file_path.name, load_type, records_read),
        )

        result = cursor.fetchone()

        if result is None:
            raise RuntimeError("Load registration failed")

        return result[0]


def copy_to_temp_table(
    conn: psycopg.Connection,
    df: pl.DataFrame,
    load_id: int,
) -> None:
    """Carga las mediciones en una tabla temporal mediante COPY FROM STDIN.

    Crea una tabla temporal vacía a partir de las columnas de la tabla
    operacional. Envía las filas del DataFrame mediante el protocolo COPY,
    evitando una sentencia INSERT independiente por medición. Agrega load_id
    a cada fila y elimina automáticamente la tabla temporal al confirmar la
    transacción (ON COMMIT DROP).

    Args:
        conn: Conexión activa dentro de la transacción de carga.
        df: DataFrame con las columnas de Staging en el orden esperado.
        load_id: Identificador del lote registrado en la auditoría.

    Raises:
        psycopg.Error: Si PostgreSQL rechaza la creación o carga temporal.
    """

    with conn.cursor() as cursor:
        cursor.execute("""
            CREATE TEMP TABLE tmp_eia_measurements
            ON COMMIT DROP AS
            SELECT *
            FROM operational.eia_measurements
            WITH NO DATA;
        """)

        with cursor.copy("""
            COPY tmp_eia_measurements (
                period_utc,
                region_code,
                region_name,
                metric_code,
                metric_name,
                value_mwh,
                unit,
                source_file,
                load_type,
                processed_at_utc,
                load_id
            )
            FROM STDIN
        """) as copy:

            for row in df.iter_rows():
                copy.write_row((*row, load_id))


def upsert_measurements(conn: psycopg.Connection) -> int:
    """Consolida mediciones nuevas o modificadas mediante UPSERT.

    INSERT ... ON CONFLICT utiliza la clave compuesta por hora UTC, región
    e indicador. Inserta claves nuevas y actualiza claves existentes solo
    cuando cambia el valor, nombre de región, nombre de indicador o unidad.
    IS DISTINCT FROM compara también valores nulos de forma segura.

    Una carga histórica no puede sobrescribir una medición consolidada como
    incremental. Los cambios exclusivos de metadatos no generan escrituras;
    así se conserva la referencia a la última carga que modificó el contenido.

    Args:
        conn: Conexión activa con la tabla temporal ya cargada.

    Returns:
        Número de filas insertadas o actualizadas según cursor.rowcount.

    Raises:
        psycopg.Error: Si PostgreSQL rechaza la consolidación.
    """

    with conn.cursor() as cursor:
        cursor.execute("""
            INSERT INTO operational.eia_measurements AS target (
                period_utc,
                region_code,
                region_name,
                metric_code,
                metric_name,
                value_mwh,
                unit,
                source_file,
                load_type,
                processed_at_utc,
                load_id
            )
            SELECT
                period_utc,
                region_code,
                region_name,
                metric_code,
                metric_name,
                value_mwh,
                unit,
                source_file,
                load_type,
                processed_at_utc,
                load_id
            FROM tmp_eia_measurements
            WHERE TRUE

            ON CONFLICT (period_utc, region_code, metric_code)
            DO UPDATE SET
                region_name = EXCLUDED.region_name,
                metric_name = EXCLUDED.metric_name,
                value_mwh = EXCLUDED.value_mwh,
                unit = EXCLUDED.unit,
                source_file = EXCLUDED.source_file,
                load_type = EXCLUDED.load_type,
                processed_at_utc = EXCLUDED.processed_at_utc,
                load_id = EXCLUDED.load_id

            WHERE
                NOT (
                    target.load_type = 'incremental'
                    AND EXCLUDED.load_type = 'historical'
                )
                AND (
                    target.value_mwh IS DISTINCT FROM EXCLUDED.value_mwh
                    OR target.region_name IS DISTINCT FROM EXCLUDED.region_name
                    OR target.metric_name IS DISTINCT FROM EXCLUDED.metric_name
                    OR target.unit IS DISTINCT FROM EXCLUDED.unit
                );
        """)

        return cursor.rowcount


def classify_measurements(
    conn: psycopg.Connection,
) -> dict[str, int]:
    """Clasifica las mediciones entrantes antes de consolidarlas.

    Compara la tabla temporal con la tabla operacional mediante LEFT JOIN
    sobre la clave de negocio. Las categorías son mutuamente excluyentes:
    inserted (clave nueva), unchanged (contenido idéntico), skipped (cambio
    histórico bloqueado por una medición incremental) y updated (cambio
    permitido). La igualdad de contenido se comprueba antes de la prioridad
    del tipo de carga; por eso una medición idéntica se cuenta como unchanged.

    Args:
        conn: Conexión activa con la tabla temporal cargada.

    Returns:
        Diccionario con records_inserted, records_updated,
        records_unchanged y records_skipped.

    Raises:
        RuntimeError: Si no se obtiene el resultado de la clasificación.
    """

    with conn.cursor() as cursor:
        cursor.execute("""
            SELECT
                COUNT(*) FILTER (
                    WHERE action = 'inserted'
                ),
                COUNT(*) FILTER (
                    WHERE action = 'updated'
                ),
                COUNT(*) FILTER (
                    WHERE action = 'unchanged'
                ),
                COUNT(*) FILTER (
                    WHERE action = 'skipped'
                )
            FROM (
                SELECT
                    CASE
                        WHEN target.period_utc IS NULL
                            THEN 'inserted'

                        WHEN
                            target.value_mwh IS NOT DISTINCT FROM incoming.value_mwh
                            AND target.region_name IS NOT DISTINCT FROM incoming.region_name
                            AND target.metric_name IS NOT DISTINCT FROM incoming.metric_name
                            AND target.unit IS NOT DISTINCT FROM incoming.unit
                            THEN 'unchanged'

                        WHEN
                            target.load_type = 'incremental'
                            AND incoming.load_type = 'historical'
                            THEN 'skipped'

                        ELSE 'updated'
                    END AS action

                FROM tmp_eia_measurements AS incoming

                LEFT JOIN operational.eia_measurements AS target
                    ON incoming.period_utc = target.period_utc
                    AND incoming.region_code = target.region_code
                    AND incoming.metric_code = target.metric_code
            ) AS classified;
        """)

        result = cursor.fetchone()

        if result is None:
            raise RuntimeError("Measurement classification failed")

        return {
            "records_inserted": result[0],
            "records_updated": result[1],
            "records_unchanged": result[2],
            "records_skipped": result[3],
        }


def complete_load(
    conn: psycopg.Connection,
    load_id: int,
    counts: dict[str, int],
) -> None:
    """Completa la auditoría de una carga exitosa.

    Actualiza la fecha de finalización, los conteos por categoría y el estado
    SUCCESS del lote RUNNING. Se ejecuta en la misma transacción que el UPSERT
    para que el éxito y los cambios de mediciones se confirmen conjuntamente.

    Args:
        conn: Conexión activa dentro de la transacción de consolidación.
        load_id: Identificador del lote que se está procesando.
        counts: Conteos obtenidos de classify_measurements.

    Raises:
        RuntimeError: Si no se actualiza exactamente una fila de auditoría.
    """

    with conn.cursor() as cursor:
        cursor.execute("""
            UPDATE operational.load_batches
            SET
                finished_at = clock_timestamp(),
                records_inserted = %s,
                records_updated = %s,
                records_unchanged = %s,
                records_skipped = %s,
                records_rejected = 0,
                status = 'SUCCESS'
            WHERE load_id = %s
                AND status = 'RUNNING';
        """, (
            counts["records_inserted"],
            counts["records_updated"],
            counts["records_unchanged"],
            counts["records_skipped"],
            load_id,
        ))

        if cursor.rowcount != 1:
            raise RuntimeError("Load completion failed")


def fail_load(
    conn: psycopg.Connection,
    load_id: int,
    error_message: str,
) -> None:
    """Registra el estado FAILED de un lote previamente iniciado.

    Actualiza la fecha de finalización y el mensaje de error de una carga
    RUNNING. El llamador ejecuta esta operación en una transacción separada
    después de revertir la consolidación fallida. El mensaje recibido por
    esta función contiene el tipo de excepción y, si corresponde, SQLSTATE.

    Args:
        conn: Conexión activa a PostgreSQL.
        load_id: Identificador del lote fallido.
        error_message: Descripción del error preparada por el llamador.

    Raises:
        RuntimeError: Si no se actualiza exactamente una fila de auditoría.
    """

    with conn.cursor() as cursor:
        cursor.execute("""
            UPDATE operational.load_batches
            SET
                finished_at = clock_timestamp(),
                status = 'FAILED',
                error_message = %s
            WHERE load_id = %s
                AND status = 'RUNNING';
        """, (
            error_message,
            load_id,
        ))

        if cursor.rowcount != 1:
            raise RuntimeError("Failed to register load error")


def load_parquet_file(
    file_path: Path,
    load_type: str,
) -> dict[str, int]:
    """Coordina la persistencia transaccional de un archivo Parquet.

    Valida el archivo y la coherencia del tipo de carga. Registra y confirma
    el lote RUNNING de forma independiente. Dentro de una nueva transacción
    ejecuta COPY, bloquea escrituras concurrentes sobre la tabla operacional,
    clasifica mediciones, verifica los conteos, aplica UPSERT y registra SUCCESS.

    La clasificación debe representar todas las filas leídas y el número de
    filas afectadas por UPSERT debe coincidir con inserciones más actualizaciones.
    El contexto transaccional revierte los cambios si alguna operación falla.
    Después se intenta registrar FAILED en una nueva transacción y se propaga
    una excepción con información acotada (tipo de error y SQLSTATE).

    Args:
        file_path: Ruta del archivo Parquet de Staging.
        load_type: historical o incremental, consistente con el archivo.

    Returns:
        Diccionario con load_id, records_read y los cuatro conteos de
        clasificación de la carga.

    Raises:
        ValueError: Si el archivo o el tipo de carga no son válidos.
        RuntimeError: Si falla la auditoría o la consolidación.
        Las excepciones de conexión o de registro del fallo pueden propagarse.
    """

    df = read_parquet_file(file_path)

    if load_type not in ("historical", "incremental"):
        raise ValueError("Invalid load type")

    if set(df["load_type"].unique().to_list()) != {load_type}:
        raise ValueError("Inconsistent load type in Parquet file")

    with get_postgres_connection() as conn:

        load_id = register_load(
            conn,
            file_path,
            load_type,
            df.height,
        )

        # Persiste el lote RUNNING antes de comenzar la consolidación.
        conn.commit()

        try:
            with conn.transaction():

                copy_to_temp_table(conn, df, load_id)

                # Evita escrituras concurrentes entre clasificación y UPSERT.
                # El bloqueo permite consultas de lectura ordinarias.
                with conn.cursor() as cursor:
                    cursor.execute("""
                        LOCK TABLE operational.eia_measurements
                        IN SHARE ROW EXCLUSIVE MODE;
                    """)

                counts = classify_measurements(conn)

                # Primera reconciliación: toda fila debe pertenecer a una categoría.
                if sum(counts.values()) != df.height:
                    raise RuntimeError("Record reconciliation failed")

                affected_rows = upsert_measurements(conn)

                expected_rows = (
                    counts["records_inserted"]
                    + counts["records_updated"]
                )

                # Segunda reconciliación: el UPSERT debe afectar solo filas nuevas
                # o modificadas, sin reescribir las que permanecen sin cambios.
                if affected_rows != expected_rows:
                    raise RuntimeError("UPSERT reconciliation failed")

                complete_load(conn, load_id, counts)

        except Exception as exc:

            # Evita guardar el texto completo de la excepción, que podría
            # incluir detalles de datos o de la conexión.
            error_message = type(exc).__name__

            if isinstance(exc, psycopg.Error) and exc.sqlstate:
                error_message += f" (SQLSTATE: {exc.sqlstate})"

            # La transacción anterior ya se revirtió; registra el fallo aparte.
            with conn.transaction():
                fail_load(conn, load_id, error_message)

            raise RuntimeError(
                f"Load {load_id} failed: {error_message}"
            ) from None

        return {
            "load_id": load_id,
            "records_read": df.height,
            **counts,
        }
