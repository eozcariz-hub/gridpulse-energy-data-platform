"""GridPulse dimensional model and transaction tests."""

import os
import re
from unittest.mock import MagicMock, patch

import pytest

from src.database import redshift_model as model


# UNIT TESTS


def test_quality_checks_success():
    """Accept quality checks with zero detected errors."""

    cursor = MagicMock()
    cursor.fetchone.return_value = (0,)

    model.run_quality_checks(
        cursor,
        {"Valid records": "SELECT 0"},
    )

    cursor.execute.assert_called_once_with("SELECT 0")


def test_quality_checks_failure():
    """Reject quality checks with detected errors."""

    cursor = MagicMock()
    cursor.fetchone.return_value = (3,)

    with pytest.raises(ValueError, match="Invalid records: 3"):
        model.run_quality_checks(
            cursor,
            {"Invalid records": "SELECT 3"},
        )


def test_model_execution_order():
    """Execute dimensional transformations in the correct order."""

    conn = MagicMock()
    operations = []

    with (
        patch.object(
            model,
            "get_redshift_connection",
            return_value=conn,
        ),
        patch.object(
            model,
            "execute_sql_script",
            side_effect=lambda cursor, filename:
                operations.append(filename),
        ),
        patch.object(
            model,
            "validate_source",
            side_effect=lambda cursor:
                operations.append("validate_source"),
        ),
        patch.object(
            model,
            "validate_dimensions",
            side_effect=lambda cursor:
                operations.append("validate_dimensions"),
        ),
        patch.object(
            model,
            "validate_model",
            side_effect=lambda cursor:
                operations.append("validate_model"),
        ),
        patch.object(
            model,
            "validate_marts",
            side_effect=lambda cursor:
                operations.append("validate_marts"),
        ),
        patch.object(model, "print_model_summary"),
    ):
        model.update_dimensional_model()

    assert operations == [
        *model.DDL_SCRIPTS,
        "validate_source",
        *model.LOAD_SCRIPTS[:-1],
        "validate_dimensions",
        model.LOAD_SCRIPTS[-1],
        "validate_model",
        *model.MART_SCRIPTS,
        "validate_marts",
    ]

    assert conn.autocommit is False
    conn.commit.assert_called_once()
    conn.rollback.assert_not_called()
    conn.close.assert_called_once()


@pytest.mark.parametrize(
    "validation",
    [
        "validate_source",
        "validate_dimensions",
        "validate_model",
        "validate_marts",
    ],
)
def test_model_rollback(validation):
    """Rollback when any validation stage fails."""

    conn = MagicMock()

    with (
        patch.object(
            model,
            "get_redshift_connection",
            return_value=conn,
        ),
        patch.object(model, "execute_sql_script"),
        patch.object(model, "validate_source"),
        patch.object(model, "validate_dimensions"),
        patch.object(model, "validate_model"),
        patch.object(model, "validate_marts"),
        patch.object(model, "print_model_summary"),
    ):
        getattr(model, validation).side_effect = ValueError(
            "Synthetic validation failure"
        )

        with pytest.raises(
            ValueError,
            match="Synthetic validation failure",
        ):
            model.update_dimensional_model()

    conn.rollback.assert_called_once()
    conn.commit.assert_not_called()
    conn.close.assert_called_once()


def test_model_sql_failure():
    """Rollback when a SQL statement fails."""

    conn = MagicMock()

    with (
        patch.object(
            model,
            "get_redshift_connection",
            return_value=conn,
        ),
        patch.object(
            model,
            "execute_sql_script",
            side_effect=RuntimeError("Synthetic SQL failure"),
        ),
    ):
        with pytest.raises(RuntimeError, match="SQL failure"):
            model.update_dimensional_model()

    conn.rollback.assert_called_once()
    conn.commit.assert_not_called()
    conn.close.assert_called_once()


# REDSHIFT INTEGRATION TESTS


TEST_TABLES = (
    "stg_eia_measurements",
    "dim_region",
    "dim_metric",
    "dim_time",
    "fact_energy_hourly",
)

TABLE_PATTERN = re.compile(
    r"\b(" + "|".join(TEST_TABLES) + r")\b"
)


class IsolatedCursor:
    """Redirect model SQL to isolated temporary tables."""

    def __init__(self, cursor):
        self.cursor = cursor

    def execute(self, sql, *args):
        isolated_sql = TABLE_PATTERN.sub(
            lambda match: "gp_test_" + match.group(0),
            sql,
        )

        return self.cursor.execute(isolated_sql, *args)

    def fetchone(self):
        return self.cursor.fetchone()

    def fetchall(self):
        return self.cursor.fetchall()


@pytest.fixture
def isolated_db():
    """Create temporary Redshift tables for synthetic tests."""

    if os.getenv("GRIDPULSE_RUN_REDSHIFT_TESTS") != "1":
        pytest.skip("Redshift integration tests are disabled")

    conn = model.get_redshift_connection()

    statements = (
        """
        CREATE TEMP TABLE gp_test_stg_eia_measurements (
            period_utc TIMESTAMPTZ NOT NULL,
            region_code VARCHAR(20) NOT NULL,
            region_name VARCHAR(255) NOT NULL,
            metric_code VARCHAR(2) NOT NULL,
            metric_name VARCHAR(100) NOT NULL,
            value_mwh DOUBLE PRECISION,
            unit VARCHAR(30) NOT NULL
        )
        """,
        """
        CREATE TEMP TABLE gp_test_dim_region (
            region_id BIGINT IDENTITY(1,1) NOT NULL,
            region_code VARCHAR(20) NOT NULL,
            region_name VARCHAR(255) NOT NULL,
            valid_from TIMESTAMPTZ NOT NULL,
            valid_to TIMESTAMPTZ,
            is_current BOOLEAN NOT NULL DEFAULT TRUE
        )
        """,
        """
        CREATE TEMP TABLE gp_test_dim_metric (
            metric_id BIGINT IDENTITY(1,1) NOT NULL,
            metric_code VARCHAR(2) NOT NULL,
            metric_name VARCHAR(100) NOT NULL,
            unit VARCHAR(30) NOT NULL
        )
        """,
        """
        CREATE TEMP TABLE gp_test_dim_time (
            time_id BIGINT NOT NULL,
            period_utc TIMESTAMPTZ NOT NULL,
            date_utc DATE NOT NULL,
            year SMALLINT NOT NULL,
            quarter SMALLINT NOT NULL,
            month SMALLINT NOT NULL,
            day SMALLINT NOT NULL,
            hour SMALLINT NOT NULL,
            day_of_week SMALLINT NOT NULL,
            is_weekend BOOLEAN NOT NULL
        )
        """,
        """
        CREATE TEMP TABLE gp_test_fact_energy_hourly (
            time_id BIGINT NOT NULL,
            region_id BIGINT NOT NULL,
            metric_id BIGINT NOT NULL,
            value_mwh DOUBLE PRECISION
        )
        """,
    )

    try:
        conn.autocommit = False

        with conn.cursor() as cursor:
            for statement in statements:
                cursor.execute(statement)

        yield conn

    finally:
        try:
            conn.rollback()
        finally:
            conn.close()


def load_model(cursor):
    """Execute actual project transformations on test tables."""

    model.validate_source(cursor)

    for filename in model.LOAD_SCRIPTS[:-1]:
        model.execute_sql_script(cursor, filename)

    model.validate_dimensions(cursor)

    model.execute_sql_script(
        cursor,
        model.LOAD_SCRIPTS[-1],
    )

    model.validate_model(cursor)


def insert_initial_measurements(cursor):
    """Insert three synthetic hourly measurements."""

    cursor.execute("""
        INSERT INTO stg_eia_measurements
        VALUES
            (
                '2026-01-01 00:00:00+00',
                'TEST',
                'Energy North',
                'D',
                'Demand',
                100,
                'megawatthours'
            ),
            (
                '2026-01-01 01:00:00+00',
                'TEST',
                'Energy North',
                'D',
                'Demand',
                200,
                'megawatthours'
            ),
            (
                '2026-01-01 02:00:00+00',
                'TEST',
                'Energy North',
                'D',
                'Demand',
                300,
                'megawatthours'
            )
    """)


def read_facts(cursor):
    """Retrieve facts and their assigned regional versions."""

    cursor.execute("""
        SELECT
            f.time_id,
            f.region_id,
            r.region_name,
            f.value_mwh
        FROM fact_energy_hourly AS f
        JOIN dim_region AS r
            ON f.region_id = r.region_id
        ORDER BY f.time_id
    """)

    return [tuple(row) for row in cursor.fetchall()]


def test_scd2_and_fact_reassignment(isolated_db):
    """Preserve regional history and reassign affected facts."""

    with isolated_db.cursor() as raw_cursor:
        cursor = IsolatedCursor(raw_cursor)

        insert_initial_measurements(cursor)
        load_model(cursor)

        initial_facts = read_facts(cursor)

        assert len(initial_facts) == 3

        old_region_id = initial_facts[0][1]

        assert all(
            row[1] == old_region_id
            for row in initial_facts
        )

        cursor.execute("""
            UPDATE stg_eia_measurements
            SET region_name = 'Energy Global'
            WHERE period_utc >= '2026-01-01 01:00:00+00'
        """)

        cursor.execute("""
            UPDATE stg_eia_measurements
            SET value_mwh = 250
            WHERE period_utc = '2026-01-01 01:00:00+00'
        """)

        cursor.execute("""
            UPDATE stg_eia_measurements
            SET value_mwh = NULL
            WHERE period_utc = '2026-01-01 02:00:00+00'
        """)

        cursor.execute("""
            INSERT INTO stg_eia_measurements
            VALUES (
                '2026-01-01 03:00:00+00',
                'TEST',
                'Energy Global',
                'D',
                'Demand',
                400,
                'megawatthours'
            )
        """)

        load_model(cursor)

        cursor.execute("""
            SELECT
                region_id,
                region_name,
                is_current
            FROM dim_region
            ORDER BY valid_from
        """)

        versions = [
            tuple(row)
            for row in cursor.fetchall()
        ]

        assert len(versions) == 2

        assert versions[0] == (
            old_region_id,
            "Energy North",
            False,
        )

        new_region_id = versions[1][0]

        assert new_region_id != old_region_id
        assert versions[1][1:] == ("Energy Global", True)

        cursor.execute("""
            SELECT COUNT(*)
            FROM dim_region
            WHERE
                (
                    region_name = 'Energy North'
                    AND valid_to =
                        '2026-01-01 01:00:00+00'
                )
                OR
                (
                    region_name = 'Energy Global'
                    AND valid_from =
                        '2026-01-01 01:00:00+00'
                    AND valid_to IS NULL
                )
        """)

        assert cursor.fetchone()[0] == 2

        expected_facts = [
            (
                2026010100,
                old_region_id,
                "Energy North",
                100.0,
            ),
            (
                2026010101,
                new_region_id,
                "Energy Global",
                250.0,
            ),
            (
                2026010102,
                new_region_id,
                "Energy Global",
                None,
            ),
            (
                2026010103,
                new_region_id,
                "Energy Global",
                400.0,
            ),
        ]

        assert read_facts(cursor) == expected_facts

        # Repeat the same transformation.
        load_model(cursor)

        assert read_facts(cursor) == expected_facts

        cursor.execute("SELECT COUNT(*) FROM dim_region")
        assert cursor.fetchone()[0] == 2


def test_real_transaction_rollback(isolated_db):
    """Revert dimensional changes after a failed validation."""

    conn = isolated_db

    with conn.cursor() as raw_cursor:
        cursor = IsolatedCursor(raw_cursor)

        insert_initial_measurements(cursor)
        load_model(cursor)

        initial_facts = read_facts(cursor)

    # Commit only the isolated temporary tables.
    conn.commit()

    with conn.cursor() as raw_cursor:
        cursor = IsolatedCursor(raw_cursor)

        cursor.execute("""
            UPDATE stg_eia_measurements
            SET value_mwh = 999
            WHERE period_utc = '2026-01-01 00:00:00+00'
        """)

        load_model(cursor)

        assert read_facts(cursor)[0][3] == 999.0

        cursor.execute("""
            UPDATE stg_eia_measurements
            SET unit = 'INVALID'
        """)

        with pytest.raises(ValueError, match="Invalid units"):
            model.validate_source(cursor)

    conn.rollback()

    with conn.cursor() as raw_cursor:
        cursor = IsolatedCursor(raw_cursor)

        assert read_facts(cursor) == initial_facts

        model.validate_source(cursor)
        model.validate_dimensions(cursor)
        model.validate_model(cursor)