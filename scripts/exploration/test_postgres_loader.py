"""Prueba manual de carga histórica de GridPulse en PostgreSQL.

Utiliza el primer archivo Parquet histórico (noviembre de 2024) para
comprobar el cargador operacional y medir el tiempo de procesamiento.
Debe ejecutarse desde la raíz del proyecto, con PostgreSQL configurado,
las tablas operacionales creadas y el archivo de origen disponible.
No forma parte del DAG incremental ni de la suite automatizada de Pytest.
A diferencia de una consulta de diagnóstico, puede escribir mediciones
y registrar un nuevo lote de auditoría en la base operacional.
"""

from pathlib import Path
from time import perf_counter

from src.database.postgres_loader import load_parquet_file


def main() -> None:
    """Ejecutar una carga histórica de prueba y mostrar sus resultados.

    Delega la persistencia al cargador centralizado, que aplica las reglas
    de consolidación, integridad, transacciones y auditoría del proyecto.
    Mide el tiempo transcurrido e imprime el identificador del lote y los
    conteos de registros devueltos por el cargador.

    Returns:
        None. Los resultados se muestran en la terminal.

    Raises:
        FileNotFoundError: Si el archivo Parquet requerido no existe
            y el lector informa esa excepción.
        ValueError: Si el archivo o la modalidad de carga son inválidos.
        RuntimeError: Si falla la carga y el cargador informa el error.
        Otras excepciones de lectura o conexión se propagan al llamador.
    """

    # Seleccionar el archivo utilizado en la primera carga histórica.
    file_path = Path(
        "data/staging/eia/historical/"
        "year=2024/month=11/eia_2024-11.parquet"
    )

    # Medir únicamente la duración de la operación de carga.
    start = perf_counter()

    result = load_parquet_file(
        file_path=file_path,
        load_type="historical",
    )

    elapsed = perf_counter() - start

    print("Historical load completed")

    for key, value in result.items():
        print(f"{key}: {value:,}")

    print(f"Elapsed time: {elapsed:.2f} seconds")


if __name__ == "__main__":
    main()
