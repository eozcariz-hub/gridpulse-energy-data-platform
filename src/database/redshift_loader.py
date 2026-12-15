"""Transfer EIA measurements from PostgreSQL to Redshift."""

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

BATCH_SIZE = 2500


def read_measurements(
    conn: psycopg.Connection,
    start_period: datetime,
    end_period: datetime,
) -> Iterator[list[tuple]]:
    """Read PostgreSQL measurements in batches."""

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
    """Create a temporary staging table in Redshift."""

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
    """Insert a batch into the Redshift temporary table."""

    if not rows:
        return 0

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
    """Classify measurements before merging into Redshift."""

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
    """Merge new and changed measurements into Redshift."""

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
    """Transfer and audit a complete period in Redshift."""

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
    """Register the beginning of a Redshift transfer."""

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
    """Mark a Redshift transfer as successful."""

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
    """Mark a Redshift transfer as failed."""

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
    """Transfer historical measurements month by month."""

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
    """Read and validate Redshift retry configuration."""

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
    """Recover audit status after a terminated transfer attempt."""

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
    """Identify potentially transient connection errors."""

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
    """Read the audit record of a Redshift transfer."""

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
    """Transfer a period with controlled connection retries."""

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

            delay *= backoff

    raise RuntimeError("Retry loop ended unexpectedly.")


def transfer_incremental(
    end_period: datetime,
) -> dict[str, int | str]:
    """Transfer a 72-hour incremental window to Redshift."""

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