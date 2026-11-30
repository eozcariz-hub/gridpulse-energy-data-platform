"""Pruebas automatizadas del transformador EIA."""

import gzip
from pathlib import Path

import polars as pl
import pytest

import src.transformation.eia_transformer as transformer

from src.transformation.eia_transformer import (
    STAGING_SCHEMA,
    transform_raw_data,
    validate_staging_data,
)


@pytest.fixture
def raw_data() -> pl.DataFrame:
    """Genera datos Raw para las pruebas."""

    return pl.DataFrame({
        "period": [
            "2024-11-30T23",
            "2024-12-01T00",
            "2024-12-01T01",
        ],
        "respondent": ["AECI"] * 3,
        "respondent-name": ["Test Region"] * 3,
        "type": ["D"] * 3,
        "type-name": ["Demand"] * 3,
        "value": ["1800", "1900", None],
        "value-units": ["megawatthours"] * 3,
    })


def test_staging_schema(raw_data: pl.DataFrame) -> None:
    """Comprueba que el esquema Staging sea correcto."""

    staging = transform_raw_data(
        raw_data,
        "test.jsonl.gz",
        "historical",
    )

    assert list(staging.schema.items()) == list(
        STAGING_SCHEMA.items()
    )


def test_preserve_rows_and_nulls(raw_data: pl.DataFrame) -> None:
    """Comprueba la conservacion de registros y valores nulos."""

    staging = transform_raw_data(
        raw_data,
        "test.jsonl.gz",
        "historical",
    )

    assert staging.height == raw_data.height

    assert staging["value_mwh"].null_count() == (
        raw_data["value"].null_count()
    )

def test_reject_duplicate_keys(raw_data: pl.DataFrame) -> None:
    """Comprueba que se rechacen las claves duplicadas."""

    raw = pl.concat([raw_data, raw_data.head(1)])

    staging = transform_raw_data(
        raw,
        "test.jsonl.gz",
        "historical",
    )

    with pytest.raises(ValueError, match="claves duplicadas"):
        validate_staging_data(raw, staging)

def test_reject_invalid_schema(raw_data: pl.DataFrame) -> None:
    """Comprueba que se rechace un esquema incorrecto."""

    staging = transform_raw_data(
        raw_data,
        "test.jsonl.gz",
        "historical",
    )

    staging = staging.drop("unit")

    with pytest.raises(ValueError, match="esquema Staging"):
        validate_staging_data(raw_data, staging)

def test_partitioned_parquet(
    raw_data: pl.DataFrame,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Comprueba el particionamiento y la escritura Parquet."""

    monkeypatch.setattr(
        transformer, "STAGING_DIR", tmp_path
    )

    staging = transform_raw_data(
        raw_data,
        "test.jsonl.gz",
        "incremental",
    )

    paths = transformer.write_partitioned_parquet(
        staging,
        Path("test.jsonl.gz"),
        "incremental",
    )

    assert len(paths) == 2

    total_rows = 0

    for path in paths:
        assert path.exists()

        df = pl.read_parquet(path)

        assert df.width == 10

        total_rows += df.height

    assert total_rows == raw_data.height

def test_incremental_integration(
    raw_data: pl.DataFrame,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Comprueba el procesamiento incremental completo."""

    monkeypatch.setattr(
        transformer, "STAGING_DIR", tmp_path / "staging"
    )

    source_file = tmp_path / "test.jsonl.gz"

    with gzip.open(source_file, "wt", encoding="utf-8") as file:
        file.write(raw_data.write_ndjson())

    paths = transformer.process_incremental_file(source_file)

    assert len(paths) == 2

    staging = pl.concat([
        pl.read_parquet(path) for path in sorted(paths)
    ])

    assert staging.height == raw_data.height
    assert staging["value_mwh"].to_list() == [1800.0, 1900.0, None]
    assert staging["load_type"].unique().to_list() == ["incremental"]
    assert staging["source_file"].unique().to_list() == [source_file.name]

    validate_staging_data(raw_data, staging)

def test_reject_row_loss(raw_data: pl.DataFrame) -> None:
    """Comprueba que se detecte la perdida de registros."""

    staging = transform_raw_data(
        raw_data,
        "test.jsonl.gz",
        "historical",
    )

    staging = staging.head(2)

    with pytest.raises(ValueError, match="cantidad de registros"):
        validate_staging_data(raw_data, staging)

def test_reject_null_changes(raw_data: pl.DataFrame) -> None:
    """Comprueba que se detecte la alteracion de valores nulos."""

    staging = transform_raw_data(
        raw_data,
        "test.jsonl.gz",
        "historical",
    )

    staging = staging.with_columns(
        pl.col("value_mwh").fill_null(0)
    )

    with pytest.raises(ValueError, match="valores nulos"):
        validate_staging_data(raw_data, staging)

def test_reject_null_required_fields(raw_data: pl.DataFrame) -> None:
    """Comprueba que los campos obligatorios no admitan nulos."""

    staging = transform_raw_data(
        raw_data,
        "test.jsonl.gz",
        "historical",
    )

    staging = staging.with_columns(
        pl.lit(None, dtype=pl.String).alias("region_name")
    )

    with pytest.raises(ValueError, match="Valores nulos en region_name"):
        validate_staging_data(raw_data, staging)