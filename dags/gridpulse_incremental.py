"""Orquestación incremental de GridPulse mediante Apache Airflow.

Define un DAG (grafo dirigido acíclico) de seis tareas que coordinan
la extracción desde EIA, la transformación a Parquet, la persistencia
operacional en PostgreSQL, la inicialización y transferencia a Redshift
y la actualización del modelo dimensional y sus Data Marts.

La ejecución programada es diaria a las 18:00 UTC, con una ventana de
72 horas que permite recuperar mediciones recientes y sus correcciones.
Las tareas comparten rutas de archivos y límites temporales mediante
XCom, no los conjuntos de datos completos. La lógica de procesamiento
permanece en los módulos de src; el DAG coordina su ejecución.
"""

from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.sdk import dag, task, get_current_context
from airflow.timetables.trigger import CronTriggerTimetable


# Duración de la ventana de revisión, independiente de la frecuencia diaria.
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
    """Definir las tareas y las dependencias del pipeline incremental.

    El calendario utiliza CronTriggerTimetable con un intervalo de 72 horas.
    No se crean automáticamente ejecuciones históricas (catchup=False) y
    se permite una sola ejecución activa del DAG a la vez. Las dependencias
    se establecen mediante argumentos TaskFlow y operadores >>.
    La función se invoca al final del módulo para construir el DAG; no
    ejecuta el procesamiento de datos durante su definición.
    """

    @task(retries=0, multiple_outputs=False)
    def extract_eia() -> dict[str, str]:
        """Extraer el período incremental definido por el contexto de Airflow.

        Normaliza los extremos del intervalo a horas UTC y verifica que
        su duración sea de 72 horas. El extremo superior de Airflow es
        exclusivo, mientras que el extractor EIA recibe la última hora
        inclusive: por eso se resta una hora al extremo superior.
        Reconstruye los nombres de archivo a partir de esa hora y verifica
        que existan el Raw comprimido y sus metadatos antes de continuar.

        Returns:
            Diccionario con las rutas Raw y metadata y el extremo superior
            exclusivo en formato ISO 8601, transmitido por XCom.

        Raises:
            ValueError: Si falta el intervalo o no tiene la duración esperada.
            FileNotFoundError: Si no se encuentran los archivos generados.
        """
        from src.ingestion.eia_extractor import (
            crear_sesion,
            descargar_incremental,
            INCREMENTAL_DIR,
            FORMATO_HORA,
        )

        # Usar el intervalo de la ejecución y no la hora de reloj del worker.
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

        # Convertir el límite exclusivo de Airflow en una última hora inclusiva.
        last_hour = end_period - timedelta(hours=1)

        print(f"Window start: {start_period.isoformat()}")
        print(f"Window end: {end_period.isoformat()}")

        with crear_sesion() as session:
            descargar_incremental(
                session=session,
                fin_texto=last_hour.strftime(FORMATO_HORA),
                horas=WINDOW_HOURS,
            )

        # Reconstruir el nombre determinista utilizado por el extractor.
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
        """Transformar el archivo Raw incremental y generar Parquet.

        Delega la lectura, normalización, validación y particionamiento
        por año y mes al módulo eia_transformer. Las rutas resultantes
        se transmiten a la siguiente tarea mediante XCom.

        Args:
            extraction: Diccionario devuelto por extract_eia, del cual se
                utiliza la ruta del archivo Raw.

        Returns:
            Lista de rutas de archivos Parquet como cadenas de texto.

        Raises:
            RuntimeError: Si no se genera ningún archivo Parquet.
        """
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
        """Consolidar cada archivo Parquet en PostgreSQL.

        Delega la carga transaccional, la clasificación, el UPSERT y la
        auditoría al módulo postgres_loader. Procesa cada partición por
        separado e imprime el resultado de su carga. Airflow permite un
        reintento de la tarea después de 60 segundos si falla.

        Args:
            parquet_paths: Rutas de las particiones generadas en Staging.
        """
        from src.database.postgres_loader import load_parquet_file

        for path in parquet_paths:
            result = load_parquet_file(
                Path(path),
                load_type="incremental",
            )

            print(result)

    @task(retries=0)
    def initialize_redshift() -> None:
        """Preparar las tablas de entrada y auditoría de Redshift.

        Ejecuta los scripts de inicialización mediante redshift_model.
        Esta tarea debe completarse antes de transferir las mediciones
        desde PostgreSQL; no modifica todavía el modelo dimensional.
        """
        from src.database.redshift_model import (
            initialize_redshift as initialize_tables,
        )

        initialize_tables()

    @task(retries=0)
    def transfer_redshift(extraction: dict[str, str]) -> None:
        """Transferir a Redshift las mediciones consolidadas en PostgreSQL.

        Recupera el extremo superior exclusivo de la ventana desde el
        resultado de extracción. El módulo redshift_loader reconstruye
        el intervalo de 72 horas, consolida las mediciones y registra
        la auditoría. Sus reintentos de conexión son internos; Airflow
        no agrega reintentos a esta tarea.

        Args:
            extraction: Resultado de extract_eia con end_period en ISO 8601.
        """
        from src.database.redshift_loader import transfer_incremental

        end_period = datetime.fromisoformat(
            extraction["end_period"]
        )

        result = transfer_incremental(end_period)

        print(result)

    @task(retries=1, retry_delay=timedelta(seconds=60))
    def update_model() -> None:
        """Actualizar el modelo dimensional y sus Data Marts en Redshift.

        Delega la ejecución de scripts SQL y los controles de calidad
        al módulo redshift_model, que confirma o revierte la transacción.
        Esta tarea solo comienza cuando finaliza la transferencia y
        dispone de un reintento de Airflow después de 60 segundos.
        """
        from src.database.redshift_model import (
            update_dimensional_model,
        )

        update_dimensional_model()

    # TaskFlow infiere las dependencias asociadas a los resultados XCom.
    extraction = extract_eia()
    parquet_paths = transform_eia(extraction)
    postgres_load = load_postgres(parquet_paths)
    redshift_init = initialize_redshift()
    redshift_transfer = transfer_redshift(extraction)
    model_update = update_model()

    # Dependencias explícitas para completar la persistencia antes del ELT.
    postgres_load >> redshift_init >> redshift_transfer >> model_update


# Construir y registrar el DAG al importar el módulo.
gridpulse_incremental()
