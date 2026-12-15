
"""Incremental orchestration for the GridPulse data platform."""

from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.sdk import dag, task, get_current_context
from airflow.timetables.trigger import CronTriggerTimetable


WINDOW_HOURS = 72


@dag(
    dag_id="gridpulse_incremental",
    description="GridPulse incremental energy data pipeline",
    schedule=CronTriggerTimetable(
        "0 18 * * *",
        timezone="UTC",
        interval=timedelta(hours=WINDOW_HOURS),
    ),
    start_date=datetime(2026, 12, 10, 18, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["gridpulse", "energy", "incremental"],
)
def gridpulse_incremental():

    @task(retries=0, multiple_outputs=False)
    def extract_eia() -> dict[str, str]:
        from src.ingestion.eia_extractor import (
            crear_sesion,
            descargar_incremental,
            INCREMENTAL_DIR,
            FORMATO_HORA,
        )

        context = get_current_context()

        interval_start = context.get("data_interval_start")
        interval_end = context.get("data_interval_end")

        if interval_start is None or interval_end is None:
            raise ValueError("Data interval is required.")

        start_period = interval_start.astimezone(
            timezone.utc
        ).replace(
            minute=0,
            second=0,
            microsecond=0,
        )

        end_period = interval_end.astimezone(
            timezone.utc
        ).replace(
            minute=0,
            second=0,
            microsecond=0,
        )

        if end_period - start_period != timedelta(
            hours=WINDOW_HOURS
        ):
            raise ValueError("Expected a 72-hour data interval.")

        last_hour = end_period - timedelta(hours=1)

        print(f"Window start: {start_period.isoformat()}")
        print(f"Window end: {end_period.isoformat()}")

        with crear_sesion() as session:
            descargar_incremental(
                session=session,
                fin_texto=last_hour.strftime(FORMATO_HORA),
                horas=WINDOW_HOURS,
            )

        name = f"eia_incremental_{last_hour:%Y%m%dT%H}"

        raw_path = INCREMENTAL_DIR / f"{name}.jsonl.gz"
        metadata_path = INCREMENTAL_DIR / f"{name}.meta.json"

        if not raw_path.is_file() or not metadata_path.is_file():
            raise FileNotFoundError(
                "Expected Raw or metadata file not found."
            )

        return {
            "raw_path": str(raw_path),
            "metadata_path": str(metadata_path),
            "end_period": end_period.isoformat(),
        }

    @task(retries=0)
    def transform_eia(extraction: dict[str, str]) -> list[str]:
        from src.transformation.eia_transformer import (
            process_incremental_file,
        )

        paths = process_incremental_file(
            Path(extraction["raw_path"])
        )

        if not paths:
            raise RuntimeError("No Parquet files generated.")

        return [str(path) for path in paths]

    @task(retries=1, retry_delay=timedelta(seconds=60))
    def load_postgres(parquet_paths: list[str]) -> None:
        from src.database.postgres_loader import load_parquet_file

        for path in parquet_paths:
            result = load_parquet_file(
                Path(path),
                load_type="incremental",
            )

            print(result)

    @task(retries=0)
    def initialize_redshift() -> None:
        from src.database.redshift_model import (
            initialize_redshift as initialize_tables,
        )

        initialize_tables()

    @task(retries=0)
    def transfer_redshift(extraction: dict[str, str]) -> None:
        from src.database.redshift_loader import transfer_incremental

        end_period = datetime.fromisoformat(
            extraction["end_period"]
        )

        result = transfer_incremental(end_period)

        print(result)

    @task(retries=1, retry_delay=timedelta(seconds=60))
    def update_model() -> None:
        from src.database.redshift_model import (
            update_dimensional_model,
        )

        update_dimensional_model()

    extraction = extract_eia()
    parquet_paths = transform_eia(extraction)
    postgres_load = load_postgres(parquet_paths)
    redshift_init = initialize_redshift()
    redshift_transfer = transfer_redshift(extraction)
    model_update = update_model()

    postgres_load >> redshift_init >> redshift_transfer >> model_update


gridpulse_incremental()
