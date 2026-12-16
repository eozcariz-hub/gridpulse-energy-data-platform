"""Transformación y validación de mediciones EIA desde Raw hacia Staging.

Este módulo constituye la etapa de transformación del ETL operacional de
GridPulse. Utiliza Polars para leer los archivos JSONL.GZ, normalizar su
estructura y tipos, verificar la integridad de los datos y generar archivos
Parquet comprimidos con ZSTD, organizados por tipo de carga, año y mes UTC.

Las cargas histórica e incremental reutilizan el mismo flujo de procesamiento.
Los archivos de salida son la entrada de la persistencia en PostgreSQL.
El modelado dimensional y las agregaciones analíticas se realizan después,
en Amazon Redshift, y no son responsabilidad de este módulo.
"""

from datetime import datetime, timezone
from pathlib import Path

import polars as pl


PROJECT_ROOT = Path(__file__).resolve().parents[2]

RAW_DIR = PROJECT_ROOT / "data" / "raw" / "eia"
STAGING_DIR = PROJECT_ROOT / "data" / "staging" / "eia"


# Correspondencia entre los campos de EIA y los nombres internos de GridPulse.
COLUMN_MAPPING = {
    "period": "period_utc",
    "respondent": "region_code",
    "respondent-name": "region_name",
    "type": "metric_code",
    "type-name": "metric_name",
    "value": "value_mwh",
    "value-units": "unit",
}


# Contrato de datos: nombres, tipos y orden de columnas del Staging.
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
    """Lee un archivo Raw JSON Lines comprimido con GZIP mediante Polars.

    Define explícitamente como texto las columnas de origen para evitar
    inferencias de tipos inconsistentes entre archivos. La conversión a los
    tipos definitivos se realiza después, en transform_raw_data().

    Args:
        file_path: Ruta del archivo Raw (.jsonl.gz).

    Returns:
        DataFrame con las columnas de EIA indicadas en COLUMN_MAPPING.
    """

    raw_schema = {
        column: pl.String for column in COLUMN_MAPPING
    }

    return pl.read_ndjson(file_path, schema=raw_schema)


def transform_raw_data(
    df: pl.DataFrame,
    source_file: str,
    load_type: str,
) -> pl.DataFrame:
    """Convierte las mediciones Raw al esquema tabular Staging v1.0.

    Renombra las columnas de EIA, convierte el período horario a un datetime
    UTC con precisión de microsegundos y el valor energético a Float64.
    Conserva los nulos de las mediciones y añade metadatos de trazabilidad:
    archivo de origen, tipo de carga y fecha de procesamiento en UTC.
    No realiza agregaciones ni conversiones de unidades energéticas.

    Args:
        df: DataFrame de origen leído mediante read_raw_file().
        source_file: Nombre del archivo Raw del que proceden los registros.
        load_type: Tipo de carga (historical o incremental).

    Returns:
        DataFrame transformado, pendiente de validación.
    """

    df = df.rename(COLUMN_MAPPING)

    # El período de EIA tiene precisión horaria; se añaden los minutos para parsearlo.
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
    """Comprueba la integridad del Staging antes de escribir archivos Parquet.

    Verifica cinco reglas: esquema exacto (nombres, tipos y orden), igualdad
    de cantidad de filas respecto de Raw, unicidad de la clave de negocio
    (hora UTC, región e indicador), conservación del número de valores
    nulos de las mediciones y ausencia de nulos en las demás columnas.
    Si alguna regla falla, detiene el procesamiento mediante una excepción.
    No verifica la continuidad horaria ni la igualdad individual de valores.

    Args:
        raw: DataFrame original, antes de la transformación.
        staging: DataFrame transformado que se desea validar.

    Raises:
        ValueError: Si alguno de los cinco controles no se cumple.
    """

    if list(staging.schema.items()) != list(STAGING_SCHEMA.items()):
        raise ValueError("El esquema Staging no es valido.")

    if raw.height != staging.height:
        raise ValueError("La cantidad de registros no coincide.")

    # Una medición se identifica por hora UTC, región e indicador.
    unique_keys = staging.select(
        "period_utc",
        "region_code",
        "metric_code",
    ).unique().height

    if unique_keys != staging.height:
        raise ValueError("Se detectaron claves duplicadas.")

    if raw["value"].null_count() != staging["value_mwh"].null_count():
        raise ValueError("La cantidad de valores nulos no coincide.")

    # Solo el valor energético admite nulos; los demás campos son obligatorios.
    for column in STAGING_SCHEMA:
        if column != "value_mwh":
            if staging[column].null_count() > 0:
                raise ValueError(f"Valores nulos en {column}.")


def write_parquet_file(
    df: pl.DataFrame,
    output_path: Path,
) -> None:
    """Escribe un DataFrame en formato columnar Apache Parquet.

    Crea el directorio de destino si no existe y utiliza compresión Zstandard
    (ZSTD) para reducir el espacio de almacenamiento. No modifica el esquema
    de las columnas ni aplica validaciones adicionales.

    Args:
        df: DataFrame que se desea almacenar.
        output_path: Ruta completa del archivo Parquet de destino.
    """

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
    """Construye una ruta de Staging organizada por tipo de carga, año y mes.

    Conserva el nombre base del archivo Raw, sustituyendo la extensión
    .jsonl.gz por .parquet. La estructura year=YYYY/month=MM permite
    localizar particiones temporales sin recorrer todo el histórico.
    Esta función únicamente construye la ruta; no escribe archivos.

    Args:
        source_file: Ruta del archivo Raw de origen.
        load_type: Tipo de carga (historical o incremental).
        year: Año de las mediciones en UTC.
        month: Mes de las mediciones en UTC.

    Returns:
        Ruta del archivo Parquet dentro de STAGING_DIR.
    """

    file_name = source_file.name.removesuffix(".jsonl.gz")

    return (
        STAGING_DIR
        / load_type
        / f"year={year:04d}"
        / f"month={month:02d}"
        / f"{file_name}.parquet"
    )


def add_partition_columns(df: pl.DataFrame) -> pl.DataFrame:
    """Deriva el año y el mes de cada medición a partir de period_utc.

    Las columnas auxiliares year y month permiten agrupar los registros
    por período calendario antes de escribir cada partición Parquet.
    No forman parte del esquema definitivo de Staging.

    Args:
        df: DataFrame Staging con period_utc de tipo datetime UTC.

    Returns:
        DataFrame con las dos columnas auxiliares incorporadas.
    """

    return df.with_columns(
        pl.col("period_utc").dt.year().alias("year"),
        pl.col("period_utc").dt.month().alias("month"),
    )


def write_partitioned_parquet(
    df: pl.DataFrame,
    source_file: Path,
    load_type: str,
) -> list[Path]:
    """Divide el Staging por año y mes y escribe un Parquet por partición.

    Obtiene el período de cada registro, separa las filas correspondientes
    a cada combinación de año y mes y construye su ruta de destino.
    Elimina las columnas auxiliares antes de escribir para conservar el
    esquema original de Staging. Una ventana que atraviesa el límite de
    un mes genera archivos separados para cada mes representado.

    Args:
        df: DataFrame Staging previamente validado.
        source_file: Ruta del archivo Raw utilizado como origen.
        load_type: Tipo de carga (historical o incremental).

    Returns:
        Lista de rutas de los archivos Parquet generados.
    """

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

        # El período ya está representado en la ruta de la partición.
        partition = partition.drop("year", "month")

        write_parquet_file(partition, output_path)

        output_paths.append(output_path)

    return output_paths


def process_raw_file(
    file_path: Path,
    load_type: str,
) -> list[Path]:
    """Coordina el procesamiento completo de un archivo Raw.

    Ejecuta en orden la lectura, transformación, validación y escritura
    particionada. Solo llega a la escritura si los controles previos se
    completan sin errores. Centraliza el flujo común de las cargas
    históricas e incrementales para evitar duplicar la lógica.

    Args:
        file_path: Ruta del archivo Raw JSONL.GZ.
        load_type: Tipo de carga (historical o incremental).

    Returns:
        Lista de rutas de los archivos Staging generados.
    """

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
    """Procesa los archivos Raw históricos presentes en el directorio local.

    Busca archivos .jsonl.gz en RAW_DIR/historical, ordena sus rutas y
    procesa cada archivo de manera secuencial mediante process_raw_file().
    Acumula las rutas de todas las particiones generadas. No descarga datos
    ni carga las mediciones en PostgreSQL.

    Returns:
        Lista de rutas de todos los Parquet históricos generados.

    Raises:
        FileNotFoundError: Si no se encuentran archivos Raw históricos.
    """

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
    """Procesa un archivo Raw incremental utilizando el flujo compartido.

    Delega la lectura, transformación, validación y escritura a
    process_raw_file() con el tipo de carga incremental. Airflow utiliza
    esta función en la tarea transform_eia para obtener las rutas que
    posteriormente se entregan al cargador de PostgreSQL.

    Args:
        file_path: Ruta del archivo Raw correspondiente a la extracción.

    Returns:
        Lista de rutas de los archivos Parquet incrementales generados.
    """

    return process_raw_file(
        file_path,
        "incremental",
    )
