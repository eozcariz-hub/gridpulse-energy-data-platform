"""PostgreSQL persistence integration tests."""

import os
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import polars as pl
import psycopg
import pytest

from src.database.postgres_connection import get_postgres_connection
from src.database.postgres_loader import (
    register_load,
    copy_to_temp_table,
    classify_measurements,
    upsert_measurements,
    complete_load,
)


pytestmark = pytest.mark.skipif(
    os.getenv("GRIDPULSE_RUN_POSTGRES_TESTS") != "1",
    reason="PostgreSQL integration tests are disabled",
)

PERIOD = datetime(2000, 1, 1, tzinfo=timezone.utc)


@pytest.fixture
def db():
    """Provide a connection and an isolated synthetic region."""

    conn = get_postgres_connection()
    region = f"TEST_{uuid4().hex}"

    try:
        yield conn, region
    finally:
        conn.rollback()
        conn.close()


def apply_measurement(
    conn,
    region,
    value,
    load_type,
    unit="megawatthours",
):
    """Apply a synthetic measurement without committing."""

    df = pl.DataFrame({
        "period_utc": [PERIOD],
        "region_code": [region],
        "region_name": ["Synthetic test"],
        "metric_code": ["D"],
        "metric_name": ["Demand"],
        "value_mwh": [value],
        "unit": [unit],
        "source_file": ["synthetic_test.jsonl.gz"],
        "load_type": [load_type],
        "processed_at_utc": [datetime.now(timezone.utc)],
    })

    load_id = register_load(
        conn,
        Path("synthetic_test.parquet"),
        load_type,
        df.height,
    )

    copy_to_temp_table(conn, df, load_id)

    counts = classify_measurements(conn)

    affected = upsert_measurements(conn)

    assert sum(counts.values()) == df.height

    assert affected == (
        counts["records_inserted"]
        + counts["records_updated"]
    )

    complete_load(conn, load_id, counts)

    with conn.cursor() as cursor:
        cursor.execute("DROP TABLE tmp_eia_measurements;")

    return counts, load_id


def get_measurement(conn, region):
    """Retrieve the synthetic measurement."""

    with conn.cursor() as cursor:
        cursor.execute("""
            SELECT value_mwh, load_type, load_id
            FROM operational.eia_measurements
            WHERE period_utc = %s
                AND region_code = %s
                AND metric_code = 'D';
        """, (PERIOD, region))

        return cursor.fetchone()


def test_insert_measurement(db):
    conn, region = db

    counts, load_id = apply_measurement(
        conn, region, 1000.0, "historical"
    )

    assert counts["records_inserted"] == 1

    assert get_measurement(conn, region) == (
        1000.0, "historical", load_id
    )


def test_idempotent_load(db):
    conn, region = db

    _, original_load_id = apply_measurement(
        conn, region, 1000.0, "historical"
    )

    counts, _ = apply_measurement(
        conn, region, 1000.0, "historical"
    )

    assert counts["records_inserted"] == 0
    assert counts["records_updated"] == 0
    assert counts["records_unchanged"] == 1

    assert get_measurement(conn, region) == (
        1000.0, "historical", original_load_id
    )


def test_incremental_update(db):
    conn, region = db

    apply_measurement(
        conn, region, 1000.0, "historical"
    )

    counts, load_id = apply_measurement(
        conn, region, 1200.0, "incremental"
    )

    assert counts["records_updated"] == 1

    assert get_measurement(conn, region) == (
        1200.0, "incremental", load_id
    )


def test_incremental_priority(db):
    conn, region = db

    apply_measurement(
        conn, region, 1000.0, "historical"
    )

    _, incremental_load_id = apply_measurement(
        conn, region, 1200.0, "incremental"
    )

    counts, _ = apply_measurement(
        conn, region, 1000.0, "historical"
    )

    assert counts["records_skipped"] == 1
    assert counts["records_updated"] == 0

    assert get_measurement(conn, region) == (
        1200.0, "incremental", incremental_load_id
    )


def test_invalid_unit_rejected(db):
    conn, region = db

    with pytest.raises(psycopg.errors.CheckViolation):
        apply_measurement(
            conn, region, 1000.0, "historical",
            unit="INVALID",
        )


def test_rollback(db):
    conn, region = db

    _, load_id = apply_measurement(
        conn, region, 1000.0, "historical"
    )

    assert get_measurement(conn, region) is not None

    conn.rollback()

    assert get_measurement(conn, region) is None

    with conn.cursor() as cursor:
        cursor.execute("""
            SELECT COUNT(*)
            FROM operational.load_batches
            WHERE load_id = %s;
        """, (load_id,))

        assert cursor.fetchone()[0] == 0