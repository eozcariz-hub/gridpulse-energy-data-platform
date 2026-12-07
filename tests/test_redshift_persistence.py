"""Redshift persistence and resilience tests."""

import os
import ssl
from datetime import datetime, timezone, timedelta
from unittest.mock import patch
from uuid import uuid4

import pytest

from src.database import redshift_loader as loader


def test_retry_config(monkeypatch):
    """Validate retry configuration."""

    monkeypatch.setenv("REDSHIFT_MAX_ATTEMPTS", "3")
    monkeypatch.setenv("REDSHIFT_RETRY_DELAY", "10")
    monkeypatch.setenv("REDSHIFT_RETRY_BACKOFF", "2")

    assert loader.get_retry_config() == (3, 10.0, 2.0)


@pytest.mark.parametrize(
    "variable,value",
    [
        ("REDSHIFT_MAX_ATTEMPTS", "0"),
        ("REDSHIFT_RETRY_DELAY", "-1"),
        ("REDSHIFT_RETRY_BACKOFF", "0.5"),
        ("REDSHIFT_RETRY_DELAY", "nan"),
        ("REDSHIFT_RETRY_BACKOFF", "inf"),
    ],
)
def test_invalid_retry_config(monkeypatch, variable, value):
    """Reject invalid retry configuration."""

    monkeypatch.setenv("REDSHIFT_MAX_ATTEMPTS", "3")
    monkeypatch.setenv("REDSHIFT_RETRY_DELAY", "10")
    monkeypatch.setenv("REDSHIFT_RETRY_BACKOFF", "2")

    monkeypatch.setenv(variable, value)

    with pytest.raises(ValueError):
        loader.get_retry_config()


@pytest.mark.parametrize(
    "error,expected",
    [
        (ConnectionResetError(), True),
        (ConnectionRefusedError(), True),
        (TimeoutError(), True),
        (ssl.SSLEOFError(), True),
        (ssl.SSLZeroReturnError(), True),
        (ssl.SSLCertVerificationError(), False),
        (ValueError(), False),
        (RuntimeError(), False),
        (TypeError(), False),
    ],
)
def test_retryable_connection_errors(error, expected):
    """Classify retryable and non-retryable errors."""

    assert loader.is_retryable_connection_error(error) == expected


def test_historical_monthly_boundaries():
    """Validate monthly historical periods across years."""

    start = datetime(2024, 12, 1, tzinfo=timezone.utc)
    end = datetime(2025, 3, 1, tzinfo=timezone.utc)

    with patch.object(
        loader,
        "transfer_with_retry",
        return_value={"records_read": 0},
    ) as mock_transfer:

        results = loader.transfer_historical(start, end)

    assert len(results) == 3
    assert mock_transfer.call_count == 3

    for call, month, year in zip(
        mock_transfer.call_args_list,
        [12, 1, 2],
        [2024, 2025, 2025],
    ):
        assert call.kwargs["start_period"] == datetime(
            year, month, 1, tzinfo=timezone.utc
        )
        assert call.kwargs["load_type"] == "historical"

    assert mock_transfer.call_args_list[-1].kwargs[
        "end_period"
    ] == end


def test_incremental_window():
    """Validate the incremental 72-hour window."""

    end = datetime(2026, 11, 11, tzinfo=timezone.utc)

    with patch.object(
        loader,
        "transfer_with_retry",
        return_value={"records_read": 20203},
    ) as mock_transfer:

        loader.transfer_incremental(end)

    mock_transfer.assert_called_once_with(
        start_period=end - timedelta(hours=72),
        end_period=end,
        load_type="incremental",
    )


@pytest.mark.parametrize(
    "end",
    [
        datetime(2026, 11, 11),
        datetime(
            2026, 11, 11,
            tzinfo=timezone(timedelta(hours=-3)),
        ),
        datetime(
            2026, 11, 11, 0, 30,
            tzinfo=timezone.utc,
        ),
    ],
)
def test_invalid_incremental_boundary(end):
    """Reject invalid incremental temporal boundaries."""

    with pytest.raises(ValueError):
        loader.transfer_incremental(end)


def test_connection_retry(monkeypatch):
    """Retry transient connection failures with backoff."""

    monkeypatch.setenv("REDSHIFT_MAX_ATTEMPTS", "3")
    monkeypatch.setenv("REDSHIFT_RETRY_DELAY", "10")
    monkeypatch.setenv("REDSHIFT_RETRY_BACKOFF", "2")

    start = datetime(2026, 6, 1, tzinfo=timezone.utc)
    end = datetime(2026, 7, 1, tzinfo=timezone.utc)

    expected = {
        "records_read": 2500,
        "records_inserted": 2500,
        "records_updated": 0,
        "records_unchanged": 0,
    }

    with (
        patch.object(
            loader,
            "transfer_period",
            side_effect=[
                ConnectionResetError(),
                ConnectionResetError(),
                expected,
            ],
        ) as mock_transfer,
        patch.object(loader, "get_redshift_connection"),
        patch.object(
            loader,
            "read_transfer_audit",
            return_value={"status": "FAILED"},
        ),
        patch.object(loader, "sleep") as mock_sleep,
    ):
        result = loader.transfer_with_retry(
            start, end, "historical"
        )

    assert result == expected
    assert mock_transfer.call_count == 3

    delays = [
        call.args[0]
        for call in mock_sleep.call_args_list
    ]

    assert delays == [10.0, 20.0]

    ids = [
        call.kwargs["transfer_id"]
        for call in mock_transfer.call_args_list
    ]

    assert len(set(ids)) == 3


def test_non_retryable_error():
    """Stop immediately on non-retryable errors."""

    start = datetime(2026, 6, 1, tzinfo=timezone.utc)
    end = datetime(2026, 7, 1, tzinfo=timezone.utc)

    with (
        patch.object(
            loader,
            "get_retry_config",
            return_value=(3, 10.0, 2.0),
        ),
        patch.object(
            loader,
            "transfer_period",
            side_effect=ValueError(),
        ) as mock_transfer,
        patch.object(loader, "sleep") as mock_sleep,
        patch.object(
            loader, "get_redshift_connection"
        ) as mock_connection,
    ):
        with pytest.raises(ValueError):
            loader.transfer_with_retry(
                start, end, "historical"
            )

    assert mock_transfer.call_count == 1
    mock_sleep.assert_not_called()
    mock_connection.assert_not_called()


def test_recover_successful_transfer():
    """Recover a committed transfer without repeating it."""

    start = datetime(2026, 6, 1, tzinfo=timezone.utc)
    end = datetime(2026, 7, 1, tzinfo=timezone.utc)

    audit = {
        "transfer_id": "test-transfer",
        "status": "SUCCESS",
        "records_read": 2500,
        "records_inserted": 2500,
        "records_updated": 0,
        "records_unchanged": 0,
    }

    with (
        patch.object(
            loader,
            "get_retry_config",
            return_value=(3, 10.0, 2.0),
        ),
        patch.object(
            loader,
            "transfer_period",
            side_effect=ConnectionResetError(),
        ) as mock_transfer,
        patch.object(loader, "get_redshift_connection"),
        patch.object(
            loader,
            "read_transfer_audit",
            return_value=audit.copy(),
        ),
        patch.object(loader, "sleep"),
    ):
        result = loader.transfer_with_retry(
            start, end, "historical"
        )

    assert mock_transfer.call_count == 1
    assert result["records_inserted"] == 2500
    assert "status" not in result


def test_recover_running_transfer():
    """Recover interrupted audit and retry the transfer."""

    start = datetime(2026, 6, 1, tzinfo=timezone.utc)
    end = datetime(2026, 7, 1, tzinfo=timezone.utc)

    expected = {
        "records_read": 2500,
        "records_inserted": 2500,
        "records_updated": 0,
        "records_unchanged": 0,
    }

    with (
        patch.object(
            loader,
            "get_retry_config",
            return_value=(3, 10.0, 2.0),
        ),
        patch.object(
            loader,
            "transfer_period",
            side_effect=[ConnectionResetError(), expected],
        ) as mock_transfer,
        patch.object(loader, "get_redshift_connection"),
        patch.object(
            loader,
            "read_transfer_audit",
            side_effect=[
                {"status": "RUNNING"},
                {"status": "FAILED"},
            ],
        ),
        patch.object(
            loader,
            "recover_transfer_audit",
            return_value="FAILED",
        ) as mock_recovery,
        patch.object(loader, "sleep"),
    ):
        result = loader.transfer_with_retry(
            start, end, "historical"
        )

    assert mock_transfer.call_count == 2
    assert mock_recovery.call_count == 1
    assert result == expected

def test_retry_exhaustion():
    """Stop after exhausting all connection attempts."""

    start = datetime(2026, 6, 1, tzinfo=timezone.utc)
    end = datetime(2026, 7, 1, tzinfo=timezone.utc)

    with (
        patch.object(
            loader,
            "get_retry_config",
            return_value=(3, 10.0, 2.0),
        ),
        patch.object(
            loader,
            "transfer_period",
            side_effect=ConnectionResetError(),
        ) as mock_transfer,
        patch.object(loader, "get_redshift_connection"),
        patch.object(
            loader,
            "read_transfer_audit",
            return_value={"status": "FAILED"},
        ),
        patch.object(loader, "sleep") as mock_sleep,
    ):
        with pytest.raises(ConnectionResetError):
            loader.transfer_with_retry(
                start, end, "historical"
            )

    assert mock_transfer.call_count == 3

    delays = [
        call.args[0]
        for call in mock_sleep.call_args_list
    ]

    assert delays == [10.0, 20.0]


def test_unavailable_audit():
    """Stop when transfer audit cannot be reconciled."""

    start = datetime(2026, 6, 1, tzinfo=timezone.utc)
    end = datetime(2026, 7, 1, tzinfo=timezone.utc)

    with (
        patch.object(
            loader,
            "get_retry_config",
            return_value=(3, 10.0, 2.0),
        ),
        patch.object(
            loader,
            "transfer_period",
            side_effect=ConnectionResetError(),
        ) as mock_transfer,
        patch.object(
            loader,
            "get_redshift_connection",
            side_effect=ConnectionRefusedError(),
        ),
        patch.object(loader, "sleep"),
    ):
        with pytest.raises(ConnectionResetError) as error:
            loader.transfer_with_retry(
                start, end, "historical"
            )

    assert mock_transfer.call_count == 1

    assert any(
        "Transfer audit could not be reconciled" in note
        for note in error.value.__notes__
    )


PERIOD = datetime(2000, 1, 1, tzinfo=timezone.utc)


@pytest.fixture
def db():
    """Provide an isolated Redshift integration test."""

    if os.getenv("GRIDPULSE_RUN_REDSHIFT_TESTS") != "1":
        pytest.skip("Redshift integration tests are disabled")

    conn = loader.get_redshift_connection()
    region = f"TEST_{uuid4().hex[:15]}"

    try:
        yield conn, region
    finally:
        try:
            conn.rollback()
        finally:
            conn.close()


def apply_measurement(
    conn,
    region,
    value,
    load_id=1,
    load_type="historical",
):
    """Apply a synthetic measurement without committing."""

    rows = [(
        PERIOD,
        region,
        "Synthetic test",
        "D",
        "Demand",
        value,
        "megawatthours",
        "synthetic_test.jsonl.gz",
        load_type,
        datetime.now(timezone.utc),
        load_id,
    )]

    loader.create_temp_table(conn)
    loader.insert_batch(conn, rows)

    counts = loader.classify_measurements(conn)

    loader.merge_measurements(conn)

    with conn.cursor() as cursor:
        cursor.execute("DROP TABLE tmp_eia_classified")
        cursor.execute("DROP TABLE tmp_eia_measurements")

    return counts


def get_measurement(conn, region):
    """Retrieve the synthetic Redshift measurement."""

    with conn.cursor() as cursor:
        cursor.paramstyle = "format"

        cursor.execute("""
            SELECT value_mwh, load_type, load_id
            FROM stg_eia_measurements
            WHERE period_utc = %s
              AND region_code = %s
              AND metric_code = 'D'
        """, (PERIOD, region))

        row = cursor.fetchone()

    return tuple(row) if row is not None else None


def test_insert_measurement(db):
    """Insert a new measurement into Redshift."""

    conn, region = db

    counts = apply_measurement(
        conn, region, 1000.0
    )

    assert counts["records_inserted"] == 1
    assert counts["records_updated"] == 0
    assert counts["records_unchanged"] == 0

    assert get_measurement(conn, region) == (
        1000.0, "historical", 1
    )


def test_idempotent_transfer(db):
    """Preserve unchanged measurements and metadata."""

    conn, region = db

    apply_measurement(
        conn, region, 1000.0, load_id=1
    )

    counts = apply_measurement(
        conn, region, 1000.0, load_id=2
    )

    assert counts["records_inserted"] == 0
    assert counts["records_updated"] == 0
    assert counts["records_unchanged"] == 1

    assert get_measurement(conn, region) == (
        1000.0, "historical", 1
    )


def test_update_measurement(db):
    """Update a measurement when its content changes."""

    conn, region = db

    apply_measurement(
        conn, region, 1000.0, load_id=1
    )

    counts = apply_measurement(
        conn,
        region,
        1200.0,
        load_id=2,
        load_type="incremental",
    )

    assert counts["records_inserted"] == 0
    assert counts["records_updated"] == 1
    assert counts["records_unchanged"] == 0

    assert get_measurement(conn, region) == (
        1200.0, "incremental", 2
    )


def test_rollback(db):
    """Ensure uncommitted measurements are reverted."""

    conn, region = db

    apply_measurement(conn, region, 1000.0)

    assert get_measurement(conn, region) is not None

    conn.rollback()

    assert get_measurement(conn, region) is None


@pytest.fixture
def audit_id(db):
    """Provide an isolated audit identifier and clean it up."""

    conn, _ = db
    transfer_id = str(uuid4())

    try:
        yield transfer_id

    finally:
        conn.rollback()

        with conn.cursor() as cursor:
            cursor.paramstyle = "format"

            cursor.execute("""
                DELETE FROM transfer_batches
                WHERE transfer_id = %s
            """, (transfer_id,))

        conn.commit()


def test_register_transfer(db, audit_id):
    """Register a transfer with RUNNING status."""

    conn, _ = db

    transfer_id = loader.register_transfer(
        conn,
        "historical",
        PERIOD,
        PERIOD + timedelta(days=1),
        transfer_id=audit_id,
    )

    audit = loader.read_transfer_audit(conn, transfer_id)

    assert transfer_id == audit_id
    assert audit["status"] == "RUNNING"
    assert audit["records_read"] == 0


def test_complete_transfer(db, audit_id):
    """Record a successful transfer and its counters."""

    conn, _ = db

    loader.register_transfer(
        conn,
        "historical",
        PERIOD,
        PERIOD + timedelta(days=1),
        transfer_id=audit_id,
    )

    results = {
        "records_read": 100,
        "records_inserted": 80,
        "records_updated": 10,
        "records_unchanged": 10,
    }

    loader.complete_transfer(conn, audit_id, results)
    conn.commit()

    audit = loader.read_transfer_audit(conn, audit_id)

    assert audit["status"] == "SUCCESS"

    for key, value in results.items():
        assert audit[key] == value


def test_recover_transfer_audit(db, audit_id):
    """Recover an interrupted transfer audit."""

    conn, _ = db

    loader.register_transfer(
        conn,
        "historical",
        PERIOD,
        PERIOD + timedelta(days=1),
        transfer_id=audit_id,
    )

    status = loader.recover_transfer_audit(
        audit_id,
        ConnectionResetError(),
    )

    assert status == "FAILED"

    conn.rollback()

    audit = loader.read_transfer_audit(conn, audit_id)

    assert audit["status"] == "FAILED"

    with conn.cursor() as cursor:
        cursor.paramstyle = "format"

        cursor.execute("""
            SELECT error_message
            FROM transfer_batches
            WHERE transfer_id = %s
        """, (audit_id,))

        assert cursor.fetchone()[0] == "ConnectionResetError"