"""Test PostgreSQL historical load."""

from pathlib import Path
from time import perf_counter

from src.database.postgres_loader import load_parquet_file


def main() -> None:
    """Load the first historical Parquet file."""

    file_path = Path(
        "data/staging/eia/historical/"
        "year=2024/month=11/eia_2024-11.parquet"
    )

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