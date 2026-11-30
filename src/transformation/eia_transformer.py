"""Transformación de datos EIA desde Raw hacia Staging."""

from datetime import datetime, timezone
from pathlib import Path

import polars as pl


PROJECT_ROOT = Path(__file__).resolve().parents[2]

RAW_DIR = PROJECT_ROOT / "data" / "raw" / "eia"
STAGING_DIR = PROJECT_ROOT / "data" / "staging" / "eia"


COLUMN_MAPPING = {
    "period": "period_utc",
    "respondent": "region_code",
    "respondent-name": "region_name",
    "type": "metric_code",
    "type-name": "metric_name",
    "value": "value_mwh",
    "value-units": "unit",
}


STAGING_SCHEMA = {
    "period_utc": pl.Datetime(time_unit="us", time_zone="UTC"),
    "region_code": pl.String,
    "region_name": pl.String,
    "metric_code": pl.String,
    "metric_name": pl.String,
    "value_mwh": pl.Float64,
    "unit": pl.String,
    "source_file": pl.String,
    "load_type": pl.String,
    "processed_at_utc": pl.Datetime(time_unit="us", time_zone="UTC"),
}


def read_raw_file(file_path: Path) -> pl.DataFrame:
    """Lee un archivo Raw JSONL.GZ y devuelve un DataFrame."""

    raw_schema = {
        column: pl.String for column in COLUMN_MAPPING
    }

    return pl.read_ndjson(file_path, schema=raw_schema)


def transform_raw_data(
    df: pl.DataFrame,
    source_file: str,
    load_type: str,
) -> pl.DataFrame:
    """Transforma los datos Raw al esquema Staging v1.0."""

    df = df.rename(COLUMN_MAPPING)

    df = df.with_columns(
        (pl.col("period_utc") + ":00").str.strptime(
            pl.Datetime(time_unit="us", time_zone="UTC"),
            format="%Y-%m-%dT%H:%M",
        ),
        pl.col("value_mwh").cast(pl.Float64),
        pl.lit(source_file).alias("source_file"),
        pl.lit(load_type).alias("load_type"),
        pl.lit(datetime.now(timezone.utc)).alias(
            "processed_at_utc"
        ),
    )

    return df


def validate_staging_data(
    raw: pl.DataFrame,
    staging: pl.DataFrame,
) -> None:
    """Valida la integridad de los datos transformados."""

    if list(staging.schema.items()) != list(STAGING_SCHEMA.items()):
        raise ValueError("El esquema Staging no es valido.")

    if raw.height != staging.height:
        raise ValueError("La cantidad de registros no coincide.")

    unique_keys = staging.select(
        "period_utc",
        "region_code",
        "metric_code",
    ).unique().height

    if unique_keys != staging.height:
        raise ValueError("Se detectaron claves duplicadas.")

    if raw["value"].null_count() != staging["value_mwh"].null_count():
        raise ValueError("La cantidad de valores nulos no coincide.")

    for column in STAGING_SCHEMA:
        if column != "value_mwh":
            if staging[column].null_count() > 0:
                raise ValueError(f"Valores nulos en {column}.")


def write_parquet_file(
    df: pl.DataFrame,
    output_path: Path,
) -> None:
    """Guarda un DataFrame en formato Parquet."""

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    df.write_parquet(
        output_path,
        compression="zstd",
    )

def build_parquet_path(
    source_file: Path,
    load_type: str,
    year: int,
    month: int,
) -> Path:
    """Construye la ruta de destino del archivo Parquet."""

    file_name = source_file.name.removesuffix(".jsonl.gz")

    return (
        STAGING_DIR
        / load_type
        / f"year={year:04d}"
        / f"month={month:02d}"
        / f"{file_name}.parquet"
    )

def add_partition_columns(df: pl.DataFrame) -> pl.DataFrame:
    """Agrega las columnas auxiliares de particionamiento."""

    return df.with_columns(
        pl.col("period_utc").dt.year().alias("year"),
        pl.col("period_utc").dt.month().alias("month"),
    )

def write_partitioned_parquet(
    df: pl.DataFrame,
    source_file: Path,
    load_type: str,
) -> list[Path]:
    """Guarda los datos particionados por anio y mes."""

    df = add_partition_columns(df)

    output_paths = []

    for partition in df.partition_by(["year", "month"]):
        year = partition["year"][0]
        month = partition["month"][0]

        output_path = build_parquet_path(
            source_file,
            load_type,
            year,
            month,
        )

        partition = partition.drop("year", "month")

        write_parquet_file(partition, output_path)

        output_paths.append(output_path)

    return output_paths


def process_raw_file(
    file_path: Path,
    load_type: str,
) -> list[Path]:
    """Procesa un archivo Raw y genera sus archivos Staging."""

    raw = read_raw_file(file_path)

    staging = transform_raw_data(
        raw,
        file_path.name,
        load_type,
    )

    validate_staging_data(raw, staging)

    return write_partitioned_parquet(
        staging,
        file_path,
        load_type,
    )


def process_historical_files() -> list[Path]:
    """Procesa todos los archivos historicos de EIA."""

    historical_dir = RAW_DIR / "historical"

    raw_files = sorted(
        historical_dir.glob("*.jsonl.gz")
    )

    if not raw_files:
        raise FileNotFoundError(
            "No se encontraron archivos historicos."
        )

    output_paths = []

    for file_path in raw_files:
        print(f"Procesando: {file_path.name}")

        paths = process_raw_file(
            file_path,
            "historical",
        )

        output_paths.extend(paths)

    return output_paths


def process_incremental_file(file_path: Path) -> list[Path]:
    """Procesa un archivo incremental de EIA."""

    return process_raw_file(
        file_path,
        "incremental",
    )

