"""Load EIA Parquet files into PostgreSQL."""

from pathlib import Path

import polars as pl
import psycopg

from src.database.postgres_connection import get_postgres_connection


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
    """Read a Parquet file and validate required columns."""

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
    """Register a new load batch and return its identifier."""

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
    """Bulk load measurements into a temporary PostgreSQL table."""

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
    """Insert new measurements and update changed measurements."""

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
    """Classify incoming measurements before the UPSERT."""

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
    """Register the results of a successful load."""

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
    """Register a failed load batch."""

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
    """Load a Parquet file into PostgreSQL transactionally."""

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

        conn.commit()

        try:
            with conn.transaction():

                copy_to_temp_table(conn, df, load_id)

                with conn.cursor() as cursor:
                    cursor.execute("""
                        LOCK TABLE operational.eia_measurements
                        IN SHARE ROW EXCLUSIVE MODE;
                    """)

                counts = classify_measurements(conn)

                if sum(counts.values()) != df.height:
                    raise RuntimeError("Record reconciliation failed")

                affected_rows = upsert_measurements(conn)

                expected_rows = (
                    counts["records_inserted"]
                    + counts["records_updated"]
                )

                if affected_rows != expected_rows:
                    raise RuntimeError("UPSERT reconciliation failed")

                complete_load(conn, load_id, counts)

        except Exception as exc:

            error_message = type(exc).__name__

            if isinstance(exc, psycopg.Error) and exc.sqlstate:
                error_message += f" (SQLSTATE: {exc.sqlstate})"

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