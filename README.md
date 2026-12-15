GridPulse — Energy Data Platform
GridPulse es una plataforma de ingeniería de datos para la extracción, validación, persistencia y análisis de información de sistemas eléctricos. Integra una API temporal, almacenamiento de archivos, una base operacional y un Data Warehouse, con orquestación incremental, auditoría y controles de calidad.

Estado al 15 de diciembre de 2026: pipeline incremental de seis tareas implementado y ejecutado de punta a punta en Airflow. Se verificó el reprocesamiento de una ventana de 72 horas sin duplicar ni actualizar innecesariamente las mediciones. La instalación en un entorno completamente nuevo aún no se ha probado.

1. Fuente de datos y alcance
- U.S. Energy Information Administration (EIA), API v2, Form EIA-930.
- Endpoint: https://api.eia.gov/v2/electricity/rto/region-data/data/.
- Granularidad: una medición por hora UTC, región eléctrica e indicador.
- Extracción de todas las regiones disponibles para los indicadores seleccionados.
- Histórico inicial: noviembre de 2024 a octubre de 2026.
- Carga incremental diaria con ventana de revisión de 72 horas.
Código	Indicador
D	Demanda eléctrica
DF	Pronóstico de demanda
NG	Generación neta
TI	Intercambio neto de energía
La ventana incremental permite recuperar datos recientes y revisar correcciones de la fuente dentro del período procesado. No garantiza la recuperación de revisiones anteriores a la ventana ni de todas las interrupciones prolongadas.

2. Arquitectura y decisiones de diseño
```mermaid
flowchart TD
    API[API EIA] --> PY[Python: extracción paginada]
    PY --> RAW[Raw: JSONL.GZ y metadatos]
    RAW --> POLARS[Polars: transformación y validación]
    POLARS --> PQ[Staging: Parquet por año y mes]
    PQ --> PG[PostgreSQL: persistencia operacional]
    PG --> RS[Redshift: staging y auditoría]
    RS --> DW[Redshift: modelo dimensional]
    DW --> M[Data Marts]
```
Airflow orquesta el flujo incremental; Docker Compose despliega los servicios locales y GitHub Actions ejecuta las pruebas de integración continua (CI).

La arquitectura combina ETL (Extract, Transform, Load) para la extracción, transformación y consolidación operacional, y ELT (Extract, Load, Transform) para el modelado analítico dentro de Amazon Redshift.
Componente	Decisión y justificación
Python	Extracción de la API, transferencia entre motores y reutilización de funciones desde Airflow.
Raw JSONL.GZ	Conserva la respuesta de origen en archivos comprimidos, con metadatos para trazabilidad y reprocesamiento.
Polars y Parquet	Transformación tabular, validación y almacenamiento columnar local, particionado por año y mes.
PostgreSQL	Base operacional (OLTP) con restricciones de integridad efectivas, consolidación mediante UPSERT, transacciones y auditoría.
Amazon Redshift	Data Warehouse (OLAP) columnar y de procesamiento paralelo para el modelo dimensional y las consultas analíticas.
Apache Airflow	Programación diaria, dependencias, seguimiento, logs y reejecución de tareas.
Docker Compose	Entorno local reproducible a partir de archivos de configuración versionados.
Pytest y GitHub Actions	Pruebas automatizadas y validación de cambios mediante CI.
PostgreSQL permite completar la persistencia operacional aunque Redshift no esté disponible. Las transferencias confirmadas y sus auditorías permiten identificar períodos pendientes; la recuperación de interrupciones prolongadas puede requerir reprocesamiento controlado. El modelado dimensional reside exclusivamente en Redshift. La elección híbrida responde a criterios de integridad, trazabilidad y desacoplamiento operacional, no a una comparación de costos o rendimiento verificada frente a otras arquitecturas.

3. Tecnologías
Python, SQL, Requests, Polars, Apache Parquet, PostgreSQL 16, Psycopg, pgAdmin 9, Amazon Redshift, redshift_connector, Apache Airflow 3.4.0, Docker, Docker Compose, Pytest, Git, GitHub y GitHub Actions. Las dependencias de Python se especifican en requirements.txt.

4. Instalación y ejecución rápida
4.1. Requisitos previos
- Git y Docker con Docker Compose (en Windows, Docker Desktop con el motor de contenedores Linux iniciado).
- Una clave válida de la API EIA.
- Acceso de red a una instancia de Amazon Redshift y un esquema existente asignado al usuario, con permisos para crear y operar tablas y vistas en ese esquema.
- Puertos locales 5432, 5050 y 8080 disponibles.
- Python compatible con requirements.txt solo si se desean ejecutar comandos o pruebas fuera de Docker.
Redshift es un servicio externo: Docker Compose no crea ni administra el cluster, la base de datos, el esquema asignado o los permisos de AWS.
4.2. Clonar y configurar
Comandos para PowerShell desde Windows:
git clone https://github.com/eozcariz-hub/gridpulse-energy-data-platform.git
cd gridpulse-energy-data-platform
Copy-Item .env.example .env
Crear .env únicamente si todavía no existe. Completar los valores de ejemplo con las credenciales propias o asignadas para la evaluación. Mantener las variables de conexión y los nombres de los servicios definidos por el proyecto, salvo que el entorno requiera otros valores.
Variables	Uso
EIA_API_KEY, EIA_API_URL	Acceso a la API EIA.
POSTGRES_HOST, POSTGRES_PORT, POSTGRES_DB, POSTGRES_USER, POSTGRES_PASSWORD	Base operacional; desde el host se usa localhost y desde Airflow, postgres (configurado en Compose).
PGADMIN_DEFAULT_EMAIL, PGADMIN_DEFAULT_PASSWORD	Acceso web a pgAdmin.
REDSHIFT_HOST, REDSHIFT_PORT, REDSHIFT_DB, REDSHIFT_USER, REDSHIFT_PASSWORD, REDSHIFT_SCHEMA	Conexión al Data Warehouse y selección del esquema existente.
REDSHIFT_MAX_ATTEMPTS, REDSHIFT_RETRY_DELAY, REDSHIFT_RETRY_BACKOFF	Política de reintentos de transferencia.
AIRFLOW_DB_NAME, AIRFLOW_DB_USER, AIRFLOW_DB_PASSWORD	Base de metadatos de Airflow, separada de la base operacional.
AIRFLOW_JWT_SECRET	Secreto de autenticación interna de Airflow. Debe configurarse antes de iniciar los servicios.
Usar contraseñas fuertes y un secreto JWT aleatorio. Para las credenciales incluidas en URI de conexión, utilizar caracteres compatibles con URI o aplicar el escape correspondiente sin modificar inadvertidamente la contraseña real. No publicar .env, claves, contraseñas, JWT ni archivos de credenciales generados por Airflow. .env.example contiene únicamente valores de referencia.
4.3. Levantar el entorno
docker compose config --quiet
docker compose up -d
docker compose ps
El archivo Dockerfile parte de apache/airflow:3.4.0 e instala las dependencias de GridPulse. Compose construye la imagen gridpulse-airflow:3.4.0 con la configuración build y pull_policy: build. Docker puede reutilizar la caché de construcción.
Servicio	Responsabilidad	Acceso desde el host
postgres	Persistencia operacional GridPulse	localhost:5432
pgadmin	Administración de PostgreSQL	http://localhost:5050
airflow-postgres	Metadatos de Airflow	Red interna de Compose
airflow-init	Migración inicial de metadatos (airflow db migrate)	Servicio de inicialización; termina al completar su tarea
airflow-apiserver	API e interfaz web de Airflow	http://localhost:8080
airflow-scheduler	Programación y ejecución mediante LocalExecutor	Red interna de Compose
airflow-dag-processor	Procesamiento de archivos DAG	Red interna de Compose
Los archivos DAG, módulos Python, SQL y datos locales se montan desde el repositorio en los servicios correspondientes. Los volúmenes de Docker conservan las bases de datos, los logs y la configuración persistente de los servicios.

Inicialización automática:
- PostgreSQL ejecuta los tres scripts de sql/postgresql/ montados en /docker-entrypoint-initdb.d al crear por primera vez el directorio de datos. Un volumen ya inicializado no vuelve a ejecutar esos scripts automáticamente.
- Airflow inicializa sus metadatos mediante airflow-init.
- El DAG crea las tablas de staging y auditoría de Redshift si no existen, usando initialize_redshift(). El modelo dimensional crea sus estructuras y vistas en la última tarea. El esquema externo debe existir previamente.
Se validó el despliegue sobre el entorno existente, no sobre volúmenes completamente nuevos. No utilizar docker compose down -v como paso habitual, ya que elimina volúmenes del proyecto.
4.4. Acceso a Airflow
Abrir http://localhost:8080 e iniciar sesión con el usuario admin. Simple Auth Manager genera automáticamente la contraseña web, que puede consultarse localmente con:
docker compose exec airflow-apiserver cat /opt/airflow/simple_auth_manager_passwords.json.generated
No compartir ni grabar la salida de este comando. La contraseña web de admin no es AIRFLOW_DB_PASSWORD ni AIRFLOW_JWT_SECRET. El archivo de contraseña se conserva en el volumen del API server. Simple Auth Manager es adecuado para desarrollo y evaluación local; no representa una configuración de autenticación de producción.
4.5. Ejecutar el pipeline incremental
1. Abrir el DAG gridpulse_incremental en Airflow. Si se encuentra pausado, habilitarlo para programar las ejecuciones diarias.
2. Seleccionar Trigger, elegir una ejecución única con fecha lógica válida y mantener la opción de intervalo inferido de la fecha lógica y la programación.
3. Confirmar y comprobar que las seis tareas finalicen en estado exitoso. Consultar los logs de extracción, carga y transferencia; revisar el resumen del modelo en update_model.
4. Consultar las tablas y Data Marts del esquema configurado en Redshift (ejemplos en la sección 10).
No es necesario cargar los dos años de histórico para probar el DAG incremental. Una primera ejecución procesa su propia ventana de 72 horas; una reconstrucción del histórico es un procedimiento separado (sección 7).

Para reprocesar la misma ventana, seleccionar una ejecución ya finalizada, limpiar la tarea extract_eia junto con sus tareas posteriores (Downstream) y confirmar. Esto mantiene el identificador y el intervalo del DAG run y permite comprobar la idempotencia de las mediciones.

Para detener la programación, pausar el DAG en Airflow. Para detener los servicios locales conservando los datos:
docker compose stop
4.6. Acceso a pgAdmin (opcional)
Abrir http://localhost:5050 e ingresar con las variables PGADMIN_DEFAULT_EMAIL y PGADMIN_DEFAULT_PASSWORD. Para registrar la base operacional desde pgAdmin, utilizar el host postgres, puerto 5432, nombre de base, usuario y contraseña definidos en .env (no el host localhost, que dentro del contenedor apunta al propio pgAdmin).

5. Orquestación incremental con Airflow
DAG: dags/gridpulse_incremental.py.
```mermaid
flowchart LR
    E[extract_eia] --> T[transform_eia]
    T --> P[load_postgres]
    P --> I[initialize_redshift]
    I --> R[transfer_redshift]
    R --> M[update_model]
```
Tarea	Función	Reintentos Airflow
extract_eia	Extrae la ventana de la API, genera Raw comprimido y metadatos, comprueba los archivos esperados.	0
transform_eia	Transforma, valida y genera archivos Parquet con Polars.	0
load_postgres	Consolida las mediciones operacionales con COPY, UPSERT y auditoría.	1
initialize_redshift	Crea las tablas de staging y auditoría de transferencia si no existen.	0
transfer_redshift	Transfiere las mediciones consolidadas con MERGE y auditoría.	0
update_model	Actualiza dimensiones, hechos y vistas; ejecuta los controles de calidad.	1
Los reintentos de load_postgres y update_model tienen una espera de 60 segundos. transfer_redshift utiliza el mecanismo interno de reintentos de Python para evitar multiplicarlo con reintentos de Airflow. La inicialización de Redshift se ubica después de la persistencia PostgreSQL para mantener la independencia operacional.
Programación y ventana de datos
- CronTriggerTimetable con cron 0 18 * * *, zona UTC e interval=timedelta(hours=72).
- Frecuencia: diaria a las 18:00 UTC (15:00 en Argentina, UTC−3).
- Fecha inicial: 10 de diciembre de 2026, 18:00 UTC.
- catchup=False: no programa automáticamente todas las ejecuciones históricas pendientes.
- max_active_runs=1: limita el DAG a una ejecución activa.
- Las fechas de procesamiento se obtienen de data_interval_start y data_interval_end; el código normaliza los extremos a horas UTC y valida que la diferencia sea de 72 horas.
- La API recibe como hora final inclusiva la última hora anterior al fin exclusivo. La transferencia a Redshift emplea el mismo fin exclusivo.
- Cada intervalo diario superpone 48 horas con el anterior y avanza 24 horas. Los UPSERT y MERGE permiten revisar mediciones previamente procesadas.
Las tareas intercambian rutas de archivos y el límite temporal mediante XCom, no el contenido completo de las mediciones. Los archivos intermedios permanecen en el volumen local de datos. El DAG auxiliar gridpulse_smoke_test.py corresponde a pruebas de infraestructura, no al flujo incremental principal.

6. Extracción, transformación y persistencia operacional
Extracción y staging
src/ingestion/eia_extractor.py realiza consultas a la API con Requests, paginación de 5.000 registros, validaciones de origen y generación de archivos JSONL.GZ y metadatos. Se separan las cargas históricas de las incrementales. src/transformation/eia_transformer.py utiliza Polars para leer Raw, transformar el esquema, validar el resultado y escribir Parquet particionado por año y mes. Los valores nulos válidos se conservan y los valores negativos de intercambio neto (TI) no constituyen por sí mismos errores.
PostgreSQL
El esquema operational contiene:
- eia_measurements: mediciones consolidadas.
- load_batches: auditoría de cargas históricas e incrementales.
La clave primaria de las mediciones es (period_utc, region_code, metric_code). Una clave foránea load_id referencia la auditoría. Se aplican restricciones NOT NULL, CHECK y claves efectivas en el motor, incluidas las restricciones sobre indicadores, unidades de origen (megawatthours), tipos de carga y demanda no negativa.

La persistencia utiliza COPY hacia tablas temporales, clasificación de registros, bloqueo de la tabla durante la consolidación, UPSERT y transacciones. Inserta mediciones nuevas, actualiza solo cuando cambia el contenido, conserva los metadatos de mediciones sin cambios y evita que una carga histórica sobrescriba una medición consolidada mediante una carga incremental. Se verifica la reconciliación de cantidades; ante errores se revierten las modificaciones y se registra el estado de carga.

7. Carga histórica (opcional e independiente del DAG)
La carga histórica inicial se ejecuta por separado. No es requisito para comprobar el flujo incremental. El volumen completo es considerable: ejecutar únicamente cuando se desee construir o completar el histórico y exista capacidad y autorización en Redshift. No ejecutar simultáneamente con el DAG incremental.

Para utilizar los módulos desde el host, crear el entorno virtual y configurar .env como se indicó antes:
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m scripts.exploration.test_postgres_connection
Los siguientes ejemplos reutilizan funciones del proyecto y permiten construir el histórico original. El intervalo mensual de descarga incluye ambos meses indicados; el intervalo de transferencia SQL utiliza un extremo final exclusivo. Son instrucciones de reconstrucción basadas en las interfaces existentes; la secuencia completa desde un entorno vacío no se ha validado en esta revisión.

1. Descargar los archivos históricos.
python -m src.ingestion.eia_extractor --mode historical --start-month 2024-11 --end-month 2026-10
2. Transformar y cargar los archivos históricos en PostgreSQL.
@'
from src.transformation.eia_transformer import process_historical_files
from src.database.postgres_loader import load_parquet_file

for path in process_historical_files():
    print(load_parquet_file(path, load_type="historical"))
'@ | python -
3. Inicializar Redshift, transferir el histórico y actualizar el modelo.
@'
from datetime import datetime, timezone
from src.database.redshift_model import initialize_redshift, update_dimensional_model
from src.database.redshift_loader import transfer_historical

initialize_redshift()
transfer_historical(
    datetime(2024, 11, 1, tzinfo=timezone.utc),
    datetime(2026, 11, 1, tzinfo=timezone.utc),
)
update_dimensional_model()
'@ | python -
Las transferencias históricas se confirman por mes; ante interrupciones se puede reanudar desde el período pendiente. Antes de reprocesar períodos antiguos que involucren conflictos de vigencia SCD2, revisar el impacto sobre las versiones regionales y aplicar un procedimiento controlado. No se debe borrar el esquema existente para realizar una carga histórica.

8. Integración con Amazon Redshift
redshift_connection.py utiliza SSL con validación del certificado y del host (verify-full), selecciona el esquema configurado mediante search_path y comprueba que sea el esquema activo.

Tablas de entrada:
- stg_eia_measurements: mediciones transferidas desde PostgreSQL.
- transfer_batches: auditoría de las transferencias.
initialize_redshift() reutiliza el ejecutor SQL y crea ambas tablas a partir de los scripts 01 y 02. Utiliza CREATE TABLE IF NOT EXISTS, transacción, rollback ante errores y cierre de conexión. No ejecuta instrucciones de borrado ni modifica las mediciones existentes.
Estrategia de transferencia
- Lectura de PostgreSQL mediante cursor del lado del servidor y lotes de 2.500 registros.
- Inserción múltiple parametrizada en tablas temporales de Redshift.
- Clasificación de registros nuevos, modificados y sin cambios, seguida de MERGE para los registros que requieren modificaciones.
- COMMIT por mes histórico o por ventana incremental de 72 horas.
- ROLLBACK ante errores antes de confirmar la transacción.
- Conservación del load_id como referencia a la carga operacional de origen.
La consolidación y la prioridad de cargas se resuelven en PostgreSQL; Redshift recibe las mediciones resultantes.
Auditoría y resiliencia
Cada intento registra UUID, tipo de carga, período, inicio, fin, cantidades leídas/insertadas/actualizadas/sin cambios, estado (RUNNING, SUCCESS, FAILED) y tipo de excepción si corresponde. Los cambios de mediciones y el estado SUCCESS se confirman dentro de la misma transacción.

El mecanismo de recuperación identifica errores de conexión seleccionados, realiza reconexiones, intenta reconciliar auditorías interrumpidas y puede recuperar resultados de transferencias ya confirmadas. Detiene el proceso si no puede reconciliar el estado de auditoría y propaga los errores no recuperables.

Configuración de referencia en .env:
REDSHIFT_MAX_ATTEMPTS=3
REDSHIFT_RETRY_DELAY=10
REDSHIFT_RETRY_BACKOFF=2
Se permiten hasta tres intentos totales, con esperas previstas de 10 y 20 segundos antes de los reintentos. Una falla de reconciliación puede interrumpir el proceso antes de agotar los intentos.

Durante la carga histórica se produjo una desconexión real de Redshift. Se conservó la información de los períodos confirmados, se recuperó la auditoría interrumpida y se reanudó la transferencia desde el período pendiente. El incidente motivó el desarrollo del mecanismo de resiliencia configurable, posteriormente probado mediante excepciones simuladas sobre conexiones reales.

9. Data Warehouse y modelo dimensional
El modelo utiliza un esquema estrella en Redshift. La tabla de hechos contiene una medición por hora UTC, región e indicador; value_mwh admite nulos que no se convierten en cero.
```mermaid
flowchart TD
    T[dim_time] --> F[fact_energy_hourly]
    R[dim_region] --> F
    M[dim_metric] --> F
    F --> D[mart_energy_daily]
    F --> A[mart_forecast_accuracy]
```
Objeto	Función	Estrategia
dim_region	Regiones eléctricas	SCD Tipo 2 (historial de nombres)
dim_metric	Indicadores y unidad	SCD Tipo 1 (último valor observado)
dim_time	Calendario horario UTC	Clave determinística YYYYMMDDHH
fact_energy_hourly	Mediciones energéticas	Inserción y actualización incremental
SCD (Slowly Changing Dimension) designa las estrategias de manejo de cambios de atributos dimensionales:
- Tipo 2: region_id, valid_from, valid_to, is_current. Conserva versiones de nombres; vigencia inclusiva al inicio y exclusiva al final; valid_to nulo para la versión vigente. El cambio se fecha en la primera hora observada con el nuevo nombre.
- Tipo 1: actualiza el nombre del indicador según la última observación disponible, sin historial de versiones; normaliza la unidad a MWh.
- Calendario: incorpora todas las horas entre los extremos observados, aunque falten mediciones. No crea hechos artificiales para cubrir discontinuidades.
- Hechos: utiliza time_id, region_id y metric_id; compara el staging completo con el modelo existente, inserta registros nuevos, actualiza valores modificados y reasigna claves regionales cuando corresponde por cambios SCD2.
En Redshift las restricciones PK y FK declaradas son informativas. La unicidad y la integridad referencial se verifican mediante consultas de calidad. Los conflictos en nombres dentro de una misma hora, las discrepancias con versiones SCD2 cerradas y las observaciones anteriores a la primera versión de una región existente detienen la transformación y requieren reprocesamiento controlado.
Proceso SQL y calidad de datos
update_dimensional_model() ejecuta los scripts 03 a 12, incluyendo 21 controles de calidad, en una transacción:
Etapa	Operación	Controles
1	Crear estructuras dimensionales	—
2	Validar staging	5
3	Actualizar dimensiones	—
4	Validar dimensiones y correspondencias	10
5	Actualizar hechos	—
6	Validar modelo dimensional	4
7	Crear o reemplazar Data Marts	—
8	Validar cobertura de Data Marts	2
	Total	21
Se verifican duplicados, conflictos de nombres, unidades, vigencias SCD2, continuidad del calendario, correspondencias dimensionales, integridad referencial, reconciliación individual de claves y valores entre staging y hechos y cobertura de demanda y pronósticos.

El módulo ejecuta COMMIT si todos los controles resultan satisfactorios. Ante errores, intenta revertir la transacción y propaga la excepción. Airflow realiza un reintento de esta tarea con una espera de 60 segundos. Si se necesita ejecutar únicamente el modelo desde el host, con staging ya cargado y .env configurado:
python -m src.database.redshift_model

10. Data Marts y consultas de verificación
Los Data Marts son vistas SQL de consumo con granularidad por día UTC y región (código y nombre regional).
Vista	Contenido
mart_energy_daily	Demanda, generación neta e intercambio neto diarios en MWh; demanda horaria máxima y número de horas de demanda no nula.
mart_forecast_accuracy	Horas con demanda y pronóstico disponibles, Bias, MAE y MAPE.
- Bias (MWh): promedio de demanda real menos pronóstico. Un valor positivo indica subestimación promedio.
- MAE (MWh): promedio del error absoluto.
- MAPE (%): promedio del error porcentual absoluto; excluye del cálculo porcentual las horas con demanda real cero.
Las agregaciones se realizan por región, sin sumar indiscriminadamente regiones que puedan superponerse. Las sumas diarias representan las observaciones disponibles y no implican necesariamente 24 horas completas.

Ejemplos SQL de consulta, desde una sesión conectada al esquema asignado en Redshift (si fuera necesario, establecer previamente su search_path):
SELECT COUNT(*) FROM stg_eia_measurements;
SELECT COUNT(*) FROM fact_energy_hourly;

SELECT period_utc, region_code, metric_code, COUNT(*) AS copies
FROM stg_eia_measurements
GROUP BY period_utc, region_code, metric_code
HAVING COUNT(*) > 1;

SELECT * FROM transfer_batches ORDER BY started_at DESC LIMIT 5;
SELECT * FROM mart_energy_daily LIMIT 10;
SELECT * FROM mart_forecast_accuracy LIMIT 10;
En PostgreSQL, desde la base operacional, se pueden consultar las mediciones y la auditoría:
SELECT COUNT(*) FROM operational.eia_measurements;
SELECT * FROM operational.load_batches ORDER BY load_id DESC LIMIT 5;
Los conteos totales dependen de las ventanas e históricos efectivamente cargados.

11. Evidencias de funcionamiento
11.1. Histórico y transferencia inicial (7 de diciembre de 2026)
Indicador	Resultado registrado
Meses históricos procesados	24
Registros históricos	4.921.272
Registros incrementales de prueba	20.203
Total PostgreSQL	4.941.475
Total staging Redshift	4.941.475
Regiones históricas distintas	78
Indicadores	4
Valores nulos conservados	96
Tiempo de carga histórica PostgreSQL	363,02 s
Diferencia de registros entre motores	0
Claves duplicadas	0
Grupos reconciliados	7.104
Grupos con diferencias agregadas	0
Tiempo de transferencia incremental de prueba	30,50 s
Registros sin cambios en la reejecución de prueba	20.203
La reconciliación compara cantidades, nulos y sumas energéticas por mes, región y métrica, con tolerancia numérica. La carga incremental de prueba correspondió al 8–10 de noviembre de 2026; no constituye una continuidad completa del histórico.
11.2. Modelo dimensional (8 de diciembre de 2026)
Objeto o indicador	Resultado registrado
dim_region	78 registros
dim_metric	4 registros
dim_time	17.760 horas
fact_energy_hourly	4.941.475 registros
mart_energy_daily	54.546 filas
mart_forecast_accuracy	48.896 filas
Scripts SQL del modelo ejecutados	10/10
Controles de calidad aprobados	21/21
Diferencia de cantidad staging-hechos	0
Diferencias de claves o valores staging-hechos	0
Hechos duplicados o huérfanos detectados	0
Dos ejecuciones consecutivas sobre el mismo staging finalizaron con COMMIT, sin diferencias de cantidades ni errores de calidad. Se probaron también cambios SCD2, reasignación de hechos, modificaciones, nulos e inserciones con datos sintéticos.

Estos conteos corresponden a la fecha indicada; no representan los totales actualizados después de las ejecuciones posteriores de Airflow.
11.3. Prueba integral de Airflow (15 de diciembre de 2026)
DAG gridpulse_incremental, versión v3, ejecución manual manual__2026-12-15T13:00:39.369146+00:00. Se levantaron los servicios locales mediante Compose y se completaron las seis tareas en dos ejecuciones de la misma ventana.
Indicador	Primera ejecución	Reejecución
Inicio de ventana UTC	2026-12-12 13:00	2026-12-12 13:00
Fin exclusivo UTC	2026-12-15 13:00	2026-12-15 13:00
Horas recuperadas	72/72	72/72
Registros extraídos	18.863	18.863
Regiones observadas	74	74
Valores nulos	0	0
Valores negativos TI	2.483	2.483
Tareas exitosas	6/6	6/6
Duración total	2 min 57 s	1 min 18 s
Las duraciones son mediciones observadas, no un benchmark ni una garantía de rendimiento. La diferencia de tiempo entre ejecuciones no permite atribuir una causa sin mediciones adicionales.
11.4. Idempotencia de la reejecución (15 de diciembre de 2026)
Se reprocesó el mismo DAG run mediante la opción Clear y Downstream, conservando el intervalo. Los logs del segundo intento registraron:
Indicador	PostgreSQL	Redshift
Registros leídos	18.863	18.863
Insertados	0	0
Actualizados	0	0
Sin cambios	18.863	18.863
Las seis tareas finalizaron nuevamente con éxito, incluida la actualización del modelo y sus controles. No se insertaron nuevas mediciones ni se modificaron las existentes en esta reejecución. La auditoría registra cada intento por separado, por lo que sus tablas sí incorporan registros de ejecución.

12. Pruebas automatizadas y CI
Desde la raíz del repositorio, con el entorno virtual activo:
python -m pytest tests -v
Las pruebas que requieren conexión a las bases de datos se habilitan explícitamente mediante variables de entorno. Ejecutarlas únicamente sobre entornos autorizados para pruebas, después de configurar las credenciales:
$env:GRIDPULSE_RUN_POSTGRES_TESTS = "1"
$env:GRIDPULSE_RUN_REDSHIFT_TESTS = "1"
python -m pytest tests -v
Remove-Item Env:GRIDPULSE_RUN_POSTGRES_TESTS
Remove-Item Env:GRIDPULSE_RUN_REDSHIFT_TESTS
Para ejecutar solo las pruebas del modelo dimensional con integración Redshift:
$env:GRIDPULSE_RUN_REDSHIFT_TESTS = "1"
python -m pytest tests/test_redshift_model.py -v
Remove-Item Env:GRIDPULSE_RUN_REDSHIFT_TESTS
Las pruebas de integración emplean datos sintéticos, identificadores únicos, rollback y limpieza explícita de auditorías confirmadas; las del modelo dimensional utilizan tablas temporales aisladas por sesión. GitHub Actions automatiza las pruebas del repositorio en los Pull Requests. Las pruebas que requieren servicios externos no deben depender de credenciales expuestas en GitHub.
Resultados registrados antes de la última revisión
Grupo	Pruebas aprobadas acumuladas
Continuidad temporal	5
Metadatos	2
Transformación	9
Validación EIA	10
Persistencia PostgreSQL	6
Configuración de reintentos Redshift	6
Clasificación de excepciones	9
Ventanas temporales	5
Resiliencia y recuperación	6
Persistencia Redshift	4
Auditoría Redshift	3
Modelo dimensional: unitarias	8
Modelo dimensional: integración	2
Total acumulado	75
Ejecución	Aprobadas	Omitidas	Fallidas	Tiempo
07/12/2026 — suite anterior con integración	65	0	0	152,51 s
08/12/2026 — modelo dimensional con integración	10	0	0	176,90 s
08/12/2026 — regresión general sin integración	60	15	0	8,17 s
Las 75 pruebas cuentan con resultados satisfactorios acumulados en sus ejecuciones correspondientes. No se ha registrado una única ejecución de las 75 pruebas con todas las integraciones habilitadas simultáneamente. Las 15 omisiones de la regresión corresponden a seis pruebas PostgreSQL, siete de transferencia Redshift y dos del modelo dimensional, deshabilitadas por configuración. Se registraron advertencias de deprecación SSL de redshift_connector (16 en la suite anterior) y cuatro advertencias en la prueba dimensional pendientes de revisión.

La prueba integral de Airflow del 15/12 fue una ejecución funcional manual sobre el entorno existente, no un nuevo test automatizado de Pytest ni una prueba contra una base vacía. La regresión final de la versión actual queda pendiente de registrar.

13. Estructura del repositorio
gridpulse-energy-data-platform/
├── .github/
│   └── workflows/                  # Integración continua
├── dags/
│   ├── gridpulse_incremental.py    # DAG principal
│   └── gridpulse_smoke_test.py     # Prueba auxiliar de Airflow
├── src/
│   ├── ingestion/
│   │   └── eia_extractor.py       # Extracción histórica e incremental
│   ├── transformation/
│   │   └── eia_transformer.py     # Validación y Parquet
│   └── database/
│       ├── postgres_connection.py # Conexión operacional
│       ├── postgres_loader.py     # COPY, UPSERT y auditoría
│       ├── redshift_connection.py # Conexión SSL y esquema
│       ├── redshift_loader.py     # Transferencia, MERGE y resiliencia
│       └── redshift_model.py      # Inicialización, modelo y calidad
├── scripts/
│   ├── exploration/
│   │   ├── audit_eia_history.py
│   │   ├── explore_eia_coverage.py
│   │   ├── test_eia_connection.py
│   │   ├── test_postgres_connection.py
│   │   └── test_postgres_loader.py
│   └── legacy/
│       └── download_eia_history.py
├── sql/
│   ├── postgresql/
│   │   ├── 01_create_schema.sql
│   │   ├── 02_create_load_batches.sql
│   │   └── 03_create_eia_measurements.sql
│   └── redshift/
│       ├── 01_create_stg_eia_measurements.sql
│       ├── 02_create_transfer_batches.sql
│       ├── 03_create_dim_region.sql
│       ├── 04_create_dim_metric.sql
│       ├── 05_create_dim_time.sql
│       ├── 06_create_fact_energy_hourly.sql
│       ├── 07_load_dim_region.sql
│       ├── 08_load_dim_metric.sql
│       ├── 09_load_dim_time.sql
│       ├── 10_load_fact_energy_hourly.sql
│       ├── 11_create_mart_energy_daily.sql
│       └── 12_create_mart_forecast_accuracy.sql
├── tests/
│   ├── test_eia_continuity.py
│   ├── test_eia_metadata.py
│   ├── test_eia_transformer.py
│   ├── test_eia_validation.py
│   ├── test_postgres_persistence.py
│   ├── test_redshift_persistence.py
│   └── test_redshift_model.py
├── data/                         # Directorio local, no versionado
│   ├── raw/
│   └── staging/
├── Dockerfile                    # Imagen personalizada de Airflow
├── docker-compose.yml            # Servicios y volúmenes locales
├── .dockerignore                 # Restringe el contexto de construcción
├── requirements.txt              # Dependencias Python
├── .env.example                  # Plantilla sin secretos
├── .gitignore                    # Exclusión de datos y credenciales
└── README.md                     # Documentación del proyecto
Los scripts de exploración permiten diagnosticar conexiones, cobertura de la API, archivos históricos y carga PostgreSQL. El directorio legacy conserva la implementación histórica previa; no forma parte del DAG principal. Los scripts SQL numerados de PostgreSQL definen el esquema, la auditoría y las mediciones; los de Redshift definen staging, auditoría, dimensiones, hechos, sus cargas y vistas. Las pruebas se organizan por continuidad, metadatos, transformación, validación, persistencia y modelado.

Los datos y credenciales locales no se publican. .dockerignore limita el contexto de construcción a los archivos necesarios para instalar dependencias; el código y los datos se montan durante la ejecución.

14. Estado y limitaciones
Implementado y validado: extracción histórica e incremental, transformación y Parquet, consolidación PostgreSQL, transferencia y auditoría Redshift, modelo estrella con SCD2, Data Marts, controles de calidad, pruebas de componentes, despliegue integrado en el entorno existente y ejecución incremental end-to-end con idempotencia demostrada.

Limitaciones y verificaciones pendientes:
- La construcción de imagen se comprobó utilizando caché. La instalación en un entorno totalmente limpio, incluida la inicialización automática de PostgreSQL sobre un volumen nuevo y de Redshift sobre un esquema vacío, aún requiere validación.
- No se ha verificado una ejecución automática programada de la versión v3; sí su ejecución manual con data_interval inferido y su reejecución.
- No se implementa versionado individual de mediciones ni precedencia temporal entre cargas incrementales reprocesadas fuera de orden.
- La reconciliación PostgreSQL–staging Redshift es agregada; la reconciliación individual exhaustiva entre estos dos motores queda pendiente. La comparación individual staging–hechos sí está implementada.
- La dimensión temporal del 08/12 incluía 168 horas sin mediciones (1–7 de noviembre de 2026). Las pruebas incrementales no demuestran cobertura histórica completa; pueden existir otras discontinuidades entre ventanas procesadas. La recuperación de períodos faltantes y la revisión por serie requieren una carga complementaria.
- Los conflictos SCD2 históricos o anteriores a la primera versión registrada requieren reprocesamiento controlado.
- La actualización dimensional compara todo el staging; su optimización para volúmenes mayores no está contemplada en esta etapa.
- No se ha realizado una nueva prueba de desconexión física con el mecanismo final de resiliencia. La recuperación automática de auditorías tras un reinicio completo del proceso tampoco está implementada.
- Queda pendiente una prueba integral automatizada contra una base aislada, la regresión final de la suite actual, la ejecución conjunta de todas las integraciones y la revisión de advertencias SSL.
- La configuración de seguridad local no equivale a una configuración de producción. La comparación económica y de rendimiento frente a otras arquitecturas no forma parte de las evidencias disponibles.
Fuera del alcance actual: Amazon S3, visualización mediante herramientas de Business Intelligence y despliegue productivo en cloud.

15. Video de demostración y defensa
El video documentará el despliegue, la ejecución del DAG, la llegada de los datos al Data Warehouse y las decisiones de diseño.

Enlace: pendiente de incorporar una vez grabado y publicado.