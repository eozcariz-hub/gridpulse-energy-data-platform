"""Transferencia de mediciones EIA desde PostgreSQL hacia Amazon Redshift.

Lee las mediciones consolidadas por intervalo temporal mediante un cursor
del lado del servidor y las inserta por lotes en una tabla temporal de
Redshift. Clasifica los registros por clave de negocio (hora UTC, región e
indicador) y aplica MERGE únicamente a los nuevos o modificados.

Cada período tiene una auditoría identificada por UUID. El estado SUCCESS
y las modificaciones del Staging se confirman en la misma transacción.
Ante errores de conexión seleccionados, se intenta reconciliar la auditoría
antes de decidir si corresponde repetir la transferencia. Los períodos
históricos se procesan por mes y los incrementales en ventanas de 72 horas.
El modelado dimensional se realiza en otro módulo.
"""

from collections.abc import Iterator
from datetime import datetime, timedelta

import psycopg
import redshift_connector
import os
import ssl
from time import sleep
from math import isfinite
from dotenv import load_dotenv
from src.database.postgres_connection import get_postgres_connection
from src.database.redshift_connection import (
    PROJECT_ROOT,
    get_redshift_connection,
)
from uuid import uuid4

# Máximo de filas por lote de lectura e inserción, no por transacción.
BATCH_SIZE = 2500


def read_measurements(
    conn: psycopg.Connection,
    start_period: datetime,
    end_period: datetime,
) -> Iterator[list[tuple]]:
    """Lee las mediciones de PostgreSQL en lotes sin recuperar todo el período de una vez.

    Utiliza un cursor del lado del servidor y fetchmany(BATCH_SIZE) para limitar
    la cantidad de filas entregadas a Python en cada lote. La consulta emplea
    un intervalo semiabierto [inicio, fin) y ordena por la clave de negocio.
    Los once campos seleccionados incluyen el identificador de carga de origen.

    Args:
        conn: Conexión activa a la base operacional PostgreSQL.
        start_period: Inicio inclusivo del período a transferir.
        end_period: Fin exclusivo del período a transferir.

    Yields:
        Lista de tuplas de mediciones, de hasta 2.500 filas por lote.

    Raises:
        Las excepciones de consulta o conexión se propagan al llamador.
    """

    query = """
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
        FROM operational.eia_measurements
        WHERE period_utc >= %s
          AND period_utc < %s
        ORDER BY period_utc, region_code, metric_code
    """

    with conn.cursor(name="eia_transfer_cursor") as cursor:
        cursor.execute(query, (start_period, end_period))

        while True:
            rows = cursor.fetchmany(BATCH_SIZE)

            if not rows:
                break

            yield rows


def create_temp_table(
    conn: redshift_connector.Connection,
) -> None:
    """Crea una tabla temporal con la estructura del Staging de Redshift.

    La tabla pertenece a la sesión de transferencia y recibe las mediciones
    antes de compararlas con el destino definitivo. No modifica el Staging.

    Args:
        conn: Conexión activa a Redshift utilizada por la transferencia.

    Raises:
        Las excepciones de ejecución SQL se propagan al llamador.
    """

    with conn.cursor() as cursor:
        cursor.execute("""
            CREATE TEMP TABLE tmp_eia_measurements (
                LIKE stg_eia_measurements
            )
        """)


def insert_batch(
    conn: redshift_connector.Connection,
    rows: list[tuple],
) -> int:
    """Inserta un lote de mediciones en la tabla temporal de Redshift.

    Construye una sentencia INSERT de múltiples filas, con once parámetros
    por fila. Los valores se envían por separado mediante parámetros, en lugar
    de interpolar los datos directamente en SQL. No confirma la transacción.

    Args:
        conn: Conexión de Redshift que contiene la tabla temporal.
        rows: Tuplas de mediciones en el orden devuelto por read_measurements.

    Returns:
        Número de filas del lote enviado; cero si el lote está vacío.

    Raises:
        Las excepciones de inserción o conexión se propagan al llamador.
    """

    if not rows:
        return 0

    # Generar marcadores SQL; los valores reales viajan como parámetros.
    placeholders = "(" + ", ".join(["%s"] * 11) + ")"
    values = ", ".join([placeholders] * len(rows))

    query = f"""
        INSERT INTO tmp_eia_measurements (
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
        VALUES {values}
    """

    parameters = tuple(value for row in rows for value in row)

    with conn.cursor() as cursor:
        cursor.paramstyle = "format"
        cursor.execute(query, parameters)

    return len(rows)


def classify_measurements(
    conn: redshift_connector.Connection,
) -> dict[str, int]:
    """Clasifica las mediciones recibidas antes de ejecutar el MERGE.

    Compara la tabla temporal con el Staging mediante la clave de negocio.
    Una medición se clasifica como INSERTED si no existe en el destino,
    UPDATED si cambia el valor, nombre regional, nombre del indicador o unidad,
    y UNCHANGED si esos atributos permanecen iguales. La comparación de valores
    contempla explícitamente los cambios hacia o desde NULL. Los cambios
    exclusivos de metadatos no generan actualizaciones.

    Args:
        conn: Conexión a Redshift que contiene las mediciones temporales.

    Returns:
        Diccionario con cantidades de registros nuevos, modificados y sin cambios.

    Raises:
        Las excepciones de ejecución SQL se propagan al llamador.
    """

    with conn.cursor() as cursor:
        cursor.execute("""
            CREATE TEMP TABLE tmp_eia_classified AS
            SELECT
                s.*,
                CASE
                    WHEN t.period_utc IS NULL
                        THEN 'INSERTED'

                    WHEN s.value_mwh <> t.value_mwh
                        OR (s.value_mwh IS NULL
                            AND t.value_mwh IS NOT NULL)
                        OR (s.value_mwh IS NOT NULL
                            AND t.value_mwh IS NULL)
                        OR s.region_name <> t.region_name
                        OR s.metric_name <> t.metric_name
                        OR s.unit <> t.unit
                        THEN 'UPDATED'

                    ELSE 'UNCHANGED'
                END AS merge_action

            FROM tmp_eia_measurements AS s

            LEFT JOIN stg_eia_measurements AS t
                ON s.period_utc = t.period_utc
                AND s.region_code = t.region_code
                AND s.metric_code = t.metric_code
        """)

        cursor.execute("""
            SELECT merge_action, COUNT(*)
            FROM tmp_eia_classified
            GROUP BY merge_action
        """)

        counts = dict(cursor.fetchall())

    return {
        "records_inserted": counts.get("INSERTED", 0),
        "records_updated": counts.get("UPDATED", 0),
        "records_unchanged": counts.get("UNCHANGED", 0),
    }


def merge_measurements(
    conn: redshift_connector.Connection,
) -> None:
    """Consolida las mediciones nuevas y modificadas en el Staging de Redshift.

    Excluye primero las filas UNCHANGED de la tabla temporal clasificada.
    MERGE actualiza las claves existentes e inserta las que no existen.
    Los registros sin cambios conservan sus metadatos; los modificados reciben
    los metadatos consolidados en PostgreSQL. La prioridad entre cargas
    históricas e incrementales se resuelve previamente en PostgreSQL.
    Esta función no realiza COMMIT ni elimina mediciones del Staging.

    Args:
        conn: Conexión con la tabla temporal creada por classify_measurements.

    Raises:
        Las excepciones de ejecución SQL se propagan al llamador.
    """

    with conn.cursor() as cursor:
        cursor.execute("""
            DELETE FROM tmp_eia_classified
            WHERE merge_action = 'UNCHANGED'
        """)

        cursor.execute("""
            MERGE INTO stg_eia_measurements

            USING tmp_eia_classified AS s

            ON stg_eia_measurements.period_utc = s.period_utc
                AND stg_eia_measurements.region_code = s.region_code
                AND stg_eia_measurements.metric_code = s.metric_code

            WHEN MATCHED THEN UPDATE SET
                region_name = s.region_name,
                metric_name = s.metric_name,
                value_mwh = s.value_mwh,
                unit = s.unit,
                source_file = s.source_file,
                load_type = s.load_type,
                processed_at_utc = s.processed_at_utc,
                load_id = s.load_id

            WHEN NOT MATCHED THEN INSERT (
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
            VALUES (
                s.period_utc,
                s.region_code,
                s.region_name,
                s.metric_code,
                s.metric_name,
                s.value_mwh,
                s.unit,
                s.source_file,
                s.load_type,
                s.processed_at_utc,
                s.load_id
            )
        """)


def transfer_period(
    start_period: datetime,
    end_period: datetime,
    load_type: str,
    transfer_id: str | None = None,
) -> dict[str, int | str]:
    """Transfiere un período completo y registra su resultado de forma transaccional.

    Registra primero la auditoría RUNNING y la confirma independientemente.
    Lee PostgreSQL por lotes, carga la tabla temporal de Redshift y clasifica
    las mediciones. Verifica que las tres categorías sumen los registros leídos.
    El MERGE y la auditoría SUCCESS se confirman en un mismo COMMIT.
    Si falla el procesamiento, intenta hacer ROLLBACK y registrar FAILED;
    si tampoco puede guardar la auditoría, añade una nota a la excepción original.

    Args:
        start_period: Inicio inclusivo del intervalo.
        end_period: Fin exclusivo del intervalo.
        load_type: Tipo de transferencia, historical o incremental.
        transfer_id: UUID del intento; se genera uno si no se proporciona.

    Returns:
        Identificador de transferencia y cantidades leídas, insertadas,
        actualizadas y sin cambios.

    Raises:
        RuntimeError: Si no coinciden las cantidades clasificadas y leídas
            o falla la actualización de auditoría.
        ValueError: Si el tipo de carga o período no son válidos.
        Las demás excepciones de conexión y procesamiento se propagan.
    """

    records_read = 0
    if transfer_id is None:
        transfer_id = str(uuid4())

    with get_redshift_connection() as rs_conn:
        transfer_id = register_transfer(
            rs_conn,
            load_type,
            start_period,
            end_period,
            transfer_id=transfer_id,
        )

        try:
            create_temp_table(rs_conn)

            with get_postgres_connection() as pg_conn:
                for batch in read_measurements(
                    pg_conn, start_period, end_period
                ):
                    records_read += insert_batch(rs_conn, batch)

            results = {
                "records_read": records_read,
                **classify_measurements(rs_conn),
            }

            if (
                results["records_inserted"]
                + results["records_updated"]
                + results["records_unchanged"]
                != records_read
            ):
                raise RuntimeError(
                    "Transfer record count mismatch."
                )

            # MERGE y auditoría SUCCESS deben confirmarse juntos.
            merge_measurements(rs_conn)

            complete_transfer(
                rs_conn, transfer_id, results
            )

            rs_conn.commit()

            return {
                "transfer_id": transfer_id,
                **results,
            }

        except Exception as error:
            try:
                # Revertir primero los cambios pendientes antes de auditar FAILED.
                rs_conn.rollback()
                fail_transfer(rs_conn, transfer_id, error)
                rs_conn.commit()

            except Exception:
                error.add_note(
                    "Transfer failure audit could not be saved."
                )

            raise


def register_transfer(
    conn: redshift_connector.Connection,
    load_type: str,
    start_period: datetime,
    end_period: datetime,
    transfer_id: str | None = None,
) -> str:
    """Registra y confirma el inicio de un intento de transferencia.

    Valida el intervalo y el tipo de carga. Inserta un registro RUNNING con un
    UUID en transfer_batches y ejecuta COMMIT para que el inicio quede registrado
    antes de procesar las mediciones.

    Args:
        conn: Conexión activa a Redshift.
        load_type: Tipo de transferencia, historical o incremental.
        start_period: Inicio inclusivo del intervalo.
        end_period: Fin exclusivo del intervalo.
        transfer_id: UUID opcional; si es None, se genera uno nuevo.

    Returns:
        Identificador del intento registrado.

    Raises:
        ValueError: Si el tipo de carga no está permitido o el período es inválido.
        Las excepciones de inserción y COMMIT se propagan al llamador.
    """

    if load_type not in ("historical", "incremental"):
        raise ValueError("Invalid load type.")

    if start_period >= end_period:
        raise ValueError("Invalid transfer period.")

    if transfer_id is None:
        transfer_id = str(uuid4())

    with conn.cursor() as cursor:
        cursor.paramstyle = "format"

        cursor.execute("""
            INSERT INTO transfer_batches (
                transfer_id,
                load_type,
                start_period,
                end_period,
                started_at,
                status
            )
            VALUES (%s, %s, %s, %s, GETDATE(), 'RUNNING')
        """, (
            transfer_id,
            load_type,
            start_period,
            end_period,
        ))

    conn.commit()

    return transfer_id


def complete_transfer(
    conn: redshift_connector.Connection,
    transfer_id: str,
    results: dict[str, int],
) -> None:
    """Actualiza la auditoría de un intento exitoso.

    Registra la fecha de finalización, las cantidades procesadas y el estado
    SUCCESS solo si el intento está en RUNNING. No confirma por separado:
    el llamador debe confirmar la auditoría junto con el MERGE de mediciones.

    Args:
        conn: Conexión a Redshift de la transacción en curso.
        transfer_id: Identificador del intento.
        results: Cantidades leídas, insertadas, actualizadas y sin cambios.

    Raises:
        RuntimeError: Si la actualización no afecta exactamente una fila.
        Las excepciones de ejecución SQL se propagan al llamador.
    """

    with conn.cursor() as cursor:
        cursor.paramstyle = "format"

        cursor.execute("""
            UPDATE transfer_batches
            SET
                finished_at = GETDATE(),
                records_read = %s,
                records_inserted = %s,
                records_updated = %s,
                records_unchanged = %s,
                status = 'SUCCESS',
                error_message = NULL
            WHERE transfer_id = %s
              AND status = 'RUNNING'
        """, (
            results["records_read"],
            results["records_inserted"],
            results["records_updated"],
            results["records_unchanged"],
            transfer_id,
        ))

        if cursor.rowcount != 1:
            raise RuntimeError(
                "Transfer audit update failed."
            )


def fail_transfer(
    conn: redshift_connector.Connection,
    transfer_id: str,
    error: Exception,
) -> None:
    """Marca como FAILED un intento de transferencia que estaba en RUNNING.

    Registra únicamente el nombre del tipo de excepción, sin guardar el mensaje
    completo que podría contener detalles de conexión. No ejecuta COMMIT;
    la confirmación corresponde al llamador después de revertir los cambios
    no confirmados, o durante la reconciliación de auditoría.

    Args:
        conn: Conexión activa a Redshift.
        transfer_id: Identificador del intento fallido.
        error: Excepción que originó el fallo.

    Raises:
        RuntimeError: Si la actualización no afecta exactamente una fila.
        Las excepciones de ejecución SQL se propagan al llamador.
    """

    error_message = type(error).__name__

    with conn.cursor() as cursor:
        cursor.paramstyle = "format"

        cursor.execute("""
            UPDATE transfer_batches
            SET
                finished_at = GETDATE(),
                status = 'FAILED',
                error_message = %s
            WHERE transfer_id = %s
              AND status = 'RUNNING'
        """, (
            error_message,
            transfer_id,
        ))

        if cursor.rowcount != 1:
            raise RuntimeError(
                "Transfer failure audit update failed."
            )


def transfer_historical(
    start_period: datetime,
    end_period: datetime,
) -> list[dict[str, int | str]]:
    """Transfiere un intervalo histórico dividido en meses calendario.

    Exige límites mensuales a las 00:00:00 del primer día. Recorre los meses
    hasta el extremo final exclusivo, utilizando transfer_with_retry para cada
    mes. Las transferencias se confirman de manera independiente, por lo que
    un fallo posterior no revierte los meses ya confirmados. El llamador debe
    proporcionar fechas coherentes con la convención UTC del proyecto.

    Args:
        start_period: Primer mes incluido, desde su primer día a medianoche.
        end_period: Primer mes excluido, desde su primer día a medianoche.

    Returns:
        Lista de resultados de las transferencias mensuales completadas.

    Raises:
        ValueError: Si el intervalo está invertido, vacío o no tiene límites
            mensuales válidos.
        Las excepciones no recuperadas de transferencia se propagan y detienen
        el recorrido.
    """

    if start_period >= end_period:
        raise ValueError("Invalid historical period.")

    for boundary in (start_period, end_period):
        if boundary.day != 1 or any((
            boundary.hour,
            boundary.minute,
            boundary.second,
            boundary.microsecond,
        )):
            raise ValueError("Expected monthly boundaries.")

    current_period = start_period
    results = []

    while current_period < end_period:

        if current_period.month == 12:
            next_period = current_period.replace(
                year=current_period.year + 1,
                month=1,
            )
        else:
            next_period = current_period.replace(
                month=current_period.month + 1,
            )

        print(
            f"Processing {current_period:%Y-%m}...",
            flush=True,
        )

        result = transfer_with_retry(
            start_period=current_period,
            end_period=next_period,
            load_type="historical",
        )

        results.append(result)

        for key, value in result.items():
            print(f"  {key}: {value}", flush=True)

        current_period = next_period

    return results


def get_retry_config() -> tuple[int, float, float]:
    """Lee y valida la política de reintentos desde las variables de entorno.

    La cantidad máxima representa intentos totales, incluida la primera
    transferencia. La demora es la espera inicial antes de repetir y el
    factor backoff multiplica esa demora en las siguientes repeticiones.
    No se aceptan valores no finitos, demoras negativas ni factores menores a uno.

    Returns:
        Tupla (máximo de intentos, demora inicial en segundos, factor backoff).

    Raises:
        KeyError: Si falta alguna variable de entorno requerida.
        ValueError: Si un valor no es numérico o no cumple las restricciones.
    """

    load_dotenv(PROJECT_ROOT / ".env")

    max_attempts = int(os.environ["REDSHIFT_MAX_ATTEMPTS"])
    retry_delay = float(os.environ["REDSHIFT_RETRY_DELAY"])
    backoff = float(os.environ["REDSHIFT_RETRY_BACKOFF"])

    if max_attempts < 1:
        raise ValueError("Invalid maximum attempts.")

    if not isfinite(retry_delay) or retry_delay < 0:
        raise ValueError("Invalid retry delay.")

    if not isfinite(backoff) or backoff < 1:
        raise ValueError("Invalid retry backoff.")

    return max_attempts, retry_delay, backoff


def recover_transfer_audit(
    transfer_id: str,
    error: Exception,
) -> str:
    """Reconcilia el estado de un intento mediante una nueva conexión.

    Exige un único registro para el UUID indicado. Si el estado continúa en
    RUNNING, lo marca FAILED y confirma esa actualización. Si ya estaba en
    SUCCESS o FAILED, conserva su estado. Esta función se usa tras un error
    capturado, no como una recuperación automática general al iniciar el proceso.

    Args:
        transfer_id: Identificador del intento que se debe reconciliar.
        error: Excepción original utilizada para registrar un posible fallo.

    Returns:
        Estado final observado o actualizado: SUCCESS o FAILED.

    Raises:
        RuntimeError: Si no existe exactamente una auditoría válida, el estado
            es inesperado o no se puede registrar el fallo.
        Las excepciones de conexión y consulta se propagan al llamador.
    """

    with get_redshift_connection() as conn:
        with conn.cursor() as cursor:
            cursor.paramstyle = "format"

            cursor.execute("""
                SELECT status
                FROM transfer_batches
                WHERE transfer_id = %s
            """, (transfer_id,))

            rows = cursor.fetchall()

        if len(rows) != 1:
            raise RuntimeError(
                "Invalid transfer audit record."
            )

        status = rows[0][0]

        if status == "RUNNING":
            fail_transfer(conn, transfer_id, error)
            conn.commit()
            return "FAILED"

        if status in ("SUCCESS", "FAILED"):
            return status

        raise RuntimeError("Invalid transfer status.")


def is_retryable_connection_error(error: Exception) -> bool:
    """Determina si una excepción pertenece a los tipos de conexión reintentables.

    Solo reconoce ConnectionError, TimeoutError, SSLEOFError y
    SSLZeroReturnError (incluidas sus subclases). No considera automáticamente
    recuperables todos los errores de Redshift ni garantiza que una desconexión
    pueda recuperarse.

    Args:
        error: Excepción capturada durante un intento de transferencia.

    Returns:
        True si coincide con alguno de los tipos seleccionados; False en otro caso.
    """

    return isinstance(
        error,
        (
            ConnectionError,
            TimeoutError,
            ssl.SSLEOFError,
            ssl.SSLZeroReturnError,
        ),
    )


def read_transfer_audit(
    conn: redshift_connector.Connection,
    transfer_id: str,
) -> dict[str, int | str] | None:
    """Consulta el estado y los conteos registrados para un intento de transferencia.

    La consulta permite distinguir un intento sin auditoría, una transferencia
    confirmada y una transferencia pendiente o fallida antes de reintentar.

    Args:
        conn: Conexión activa a Redshift.
        transfer_id: UUID del intento que se desea consultar.

    Returns:
        Diccionario con identificador, estado y conteos de auditoría, o None si
        no existe un registro para ese UUID. Los conteos reflejan lo almacenado
        en la auditoría y pueden ser nulos antes de completar la transferencia.

    Raises:
        RuntimeError: Si existe más de una auditoría para el mismo UUID.
        Las excepciones de consulta se propagan al llamador.
    """

    with conn.cursor() as cursor:
        cursor.paramstyle = "format"

        cursor.execute("""
            SELECT
                status,
                records_read,
                records_inserted,
                records_updated,
                records_unchanged
            FROM transfer_batches
            WHERE transfer_id = %s
        """, (transfer_id,))

        rows = cursor.fetchall()

    if not rows:
        return None

    if len(rows) != 1:
        raise RuntimeError("Duplicate transfer audit records.")

    return {
        "transfer_id": transfer_id,
        "status": rows[0][0],
        "records_read": rows[0][1],
        "records_inserted": rows[0][2],
        "records_updated": rows[0][3],
        "records_unchanged": rows[0][4],
    }


def transfer_with_retry(
    start_period: datetime,
    end_period: datetime,
    load_type: str,
) -> dict[str, int | str]:
    """Ejecuta la transferencia con reintentos y reconciliación de auditoría.

    Genera un UUID distinto para cada intento. Ante un error de conexión
    seleccionado, espera la demora configurada si quedan intentos disponibles
    y consulta la auditoría mediante una nueva conexión. Si el intento quedó
    RUNNING, intenta marcarlo FAILED y vuelve a consultar su estado. Si encuentra
    SUCCESS, recupera los conteos confirmados sin repetir la transferencia.
    Si no hay auditoría o está FAILED, puede iniciar otro intento cuando quedan
    intentos disponibles. La demora aumenta según el factor backoff.
    Si la auditoría no puede reconciliarse, detiene el proceso, incluso antes
    de alcanzar el máximo. Los errores no reintentables se propagan directamente.

    Args:
        start_period: Inicio inclusivo del período.
        end_period: Fin exclusivo del período.
        load_type: Tipo de transferencia, historical o incremental.

    Returns:
        Identificador y conteos de una transferencia exitosa, obtenidos del
        procesamiento directo o de una auditoría SUCCESS ya confirmada.

    Raises:
        Las excepciones no reintentables, las que agotan los intentos disponibles
        y las que no permiten reconciliar la auditoría se propagan al llamador.
        ValueError o KeyError: Si la política de reintentos no es válida.
    """

    max_attempts, delay, backoff = get_retry_config()

    for attempt in range(1, max_attempts + 1):

        transfer_id = str(uuid4())

        try:
            return transfer_period(
                start_period=start_period,
                end_period=end_period,
                load_type=load_type,
                transfer_id=transfer_id,
            )

        except Exception as error:

            if not is_retryable_connection_error(error):
                raise

            print(
                f"Connection failure: attempt {attempt}/{max_attempts}",
                flush=True,
            )

            if attempt < max_attempts:
                print(f"Retry delay: {delay} seconds", flush=True)
                sleep(delay)

            try:
                with get_redshift_connection() as conn:
                    audit = read_transfer_audit(conn, transfer_id)

                if audit is not None:

                    if audit["status"] == "RUNNING":
                        recover_transfer_audit(transfer_id, error)

                        with get_redshift_connection() as conn:
                            audit = read_transfer_audit(conn, transfer_id)

                    if audit is None:
                        raise RuntimeError("Audit record disappeared.")

                    # Si el COMMIT ya ocurrió, recuperar su resultado sin repetirlo.
                    if audit["status"] == "SUCCESS":
                        audit.pop("status")
                        return audit

                    if audit["status"] != "FAILED":
                        raise RuntimeError("Unexpected audit status.")

            except Exception as recovery_error:
                error.add_note(
                    "Transfer audit could not be reconciled: "
                    + type(recovery_error).__name__
                )
                raise error from recovery_error

            if attempt == max_attempts:
                raise

            # Aumentar la espera de la siguiente repetición.
            delay *= backoff

    raise RuntimeError("Retry loop ended unexpectedly.")


def transfer_incremental(
    end_period: datetime,
) -> dict[str, int | str]:
    """Transfiere una ventana incremental de 72 horas desde PostgreSQL.

    Recibe el extremo final exclusivo del intervalo, exige desplazamiento UTC
    cero y alineación a la hora exacta. Calcula el inicio restando 72 horas y
    utiliza el mecanismo de transferencia con reintentos. No calcula la ventana
    según la hora actual: el llamador, por ejemplo Airflow, determina su límite.

    Args:
        end_period: Fecha y hora UTC exacta del fin exclusivo del intervalo.

    Returns:
        Identificador y conteos de la transferencia incremental exitosa.

    Raises:
        ValueError: Si el extremo final no tiene desplazamiento UTC cero o no
            está alineado a una hora exacta.
        Las excepciones de transferencia no recuperadas se propagan al llamador.
    """

    if end_period.utcoffset() != timedelta(0):
        raise ValueError("Expected UTC datetime.")

    if any((
        end_period.minute,
        end_period.second,
        end_period.microsecond,
    )):
        raise ValueError("Expected hourly boundary.")

    start_period = end_period - timedelta(hours=72)

    return transfer_with_retry(
        start_period=start_period,
        end_period=end_period,
        load_type="incremental",
    )
