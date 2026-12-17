# GridPulse — Energy Data Platform

GridPulse es una plataforma de ingeniería de datos orientada al procesamiento y análisis de información energética de Estados Unidos. Su objetivo es transformar mediciones horarias de sistemas eléctricos en información estructurada, trazable y disponible para el análisis en un Data Warehouse.

La plataforma integra extracción desde una API temporal, almacenamiento de datos en archivos, persistencia operacional y modelado analítico. El pipeline incremental se ejecuta mediante Apache Airflow, con auditoría, controles de calidad e idempotencia.

**Estado al 16 de diciembre de 2026:** pipeline incremental implementado y validado de punta a punta en el entorno existente, mediante ejecuciones manuales y programadas. Los cambios de orquestación y despliegue se integraron en `main` mediante el [Pull Request #8](https://github.com/eozcariz-hub/gridpulse-energy-data-platform/pull/8), con integración continua aprobada. La auditoría del 16/12 verificó los resultados de ambos motores, el modelo dimensional y las pruebas automatizadas. La regresión posterior a la revisión de documentación aprobó las 75 pruebas y una nueva ejecución manual del DAG v4 completó las seis tareas en dos minutos, todas en su primer intento. El enlace al video de demostración se incluye en la sección 15.

| Evidencia | Resultado verificado |
| --- | ---: |
| Mediciones históricas procesadas (carga inicial) | 4.921.272 |
| Mediciones consolidadas en PostgreSQL, staging y hechos de Redshift (corte de reconciliación del 16/12) | 4.990.987 en cada tabla |
| Mediciones en hechos de Redshift (ejecución final v4, 16/12, 06:20 ART) | 4.992.897 |
| Grupos mes–región–indicador reconciliados (16/12) | 7.383/7.383 |
| Cobertura horaria global (corte de reconciliación del 16/12) | 95,65 % (17.785/18.594 horas) |
| Tareas del DAG ejecutadas con éxito (15/12/2026) | 6/6 |
| Ventana incremental de revisión | 72 horas |
| Mediciones sin cambios al reprocesar la misma ventana | 18.863 |
| Nuevas mediciones insertadas en la reejecución | 0 en PostgreSQL y Redshift |
| Controles de calidad del modelo dimensional | 21 |
| Ejecución programada v3 (15/12/2026) | 6/6 tareas exitosas, 2 min 54 s |
| Regresión local sin integraciones (16/12) | 60 aprobadas, 15 omitidas, 0 fallidas |
| Suite final con integraciones (16/12) | 75 aprobadas, 0 omitidas, 0 fallidas, 303,89 s |
| Ejecución manual final v4 (16/12/2026) | 6/6 tareas, primer intento, 2 min |
| Controles de integridad en la ejecución final | 21/21 aprobados |
| Reproducibilidad | Imagen Docker reconstruida sin caché; SQL PostgreSQL ejecutado sobre una base vacía aislada |

La construcción de la imagen sin caché y la creación de estructuras PostgreSQL en una base vacía se verificaron por separado. El despliegue integral sobre un entorno completamente nuevo todavía requiere validación. Los resultados detallados, sus fechas y las discontinuidades temporales identificadas se documentan en las secciones 11, 12 y 14.

## 1. Fuente de datos y alcance

- U.S. Energy Information Administration (EIA), API v2, Form EIA-930.
- Endpoint: `https://api.eia.gov/v2/electricity/rto/region-data/data/`.
- Granularidad: una medición por hora UTC, región eléctrica e indicador.
- Extracción de todas las regiones disponibles para los indicadores seleccionados.
- Histórico inicial: noviembre de 2024 a octubre de 2026.
- Carga incremental diaria con ventana de revisión de 72 horas.

| Código | Indicador |
| --- | --- |
| D | Demanda eléctrica |
| DF | Pronóstico de demanda |
| NG | Generación neta |
| TI | Intercambio neto de energía |

La ventana incremental permite recuperar datos recientes y revisar correcciones de la fuente dentro del período procesado. No garantiza la recuperación de revisiones anteriores a la ventana ni de todas las interrupciones prolongadas.

## 2. Arquitectura y decisiones de diseño

**Flujo de datos — ETL operacional + ELT analítico**

```mermaid
flowchart LR
    EIA["API EIA<br/>Datos horarios"] --> RAW["Python<br/>Raw JSONL.GZ<br/>Metadatos"]
    RAW --> PQ["Polars<br/>Validación<br/>Staging Parquet"]
    PQ --> PG["PostgreSQL<br/>OLTP · UPSERT<br/>Auditoría"]
    PG -->|Python| RS["Amazon Redshift<br/>Staging · MERGE<br/>Modelo dimensional<br/>Data Marts"]
    classDef source fill:#eef2f6,stroke:#64748b,color:#172033
    classDef etl fill:#e8f1fc,stroke:#2563eb,color:#172033
    classDef elt fill:#e5f4ef,stroke:#16836f,color:#172033
    class EIA source
    class RAW,PQ,PG etl
    class RS elt
```

**Orquestación:** Apache Airflow · **Despliegue local:** Docker Compose · **Integración continua:** GitHub Actions.

La capa azul representa el flujo ETL operacional hasta PostgreSQL; la capa verde representa la carga y las transformaciones analíticas en Redshift. La transferencia entre ambos motores se realiza mediante Python.

La arquitectura combina **ETL (Extract, Transform, Load)** para la extracción, transformación y consolidación operacional, y **ELT (Extract, Load, Transform)** para el modelado analítico dentro de Amazon Redshift.

| Componente | Decisión y justificación |
| --- | --- |
| Python | Extracción de la API, transferencia entre motores y reutilización de funciones desde Airflow. |
| Raw JSONL.GZ | Conserva los registros originales de la API, uno por línea JSON, en archivos comprimidos mediante GZIP, con metadatos de extracción para trazabilidad y reprocesamiento. |
| Polars y Parquet | Transformación tabular, validación y almacenamiento columnar local, particionado por año y mes. |
| PostgreSQL | Base operacional (OLTP) con restricciones de integridad efectivas, consolidación mediante UPSERT, transacciones y auditoría. |
| Amazon Redshift | Data Warehouse (OLAP) columnar y de procesamiento paralelo para el modelo dimensional y las consultas analíticas. |
| Apache Airflow | Programación diaria, dependencias, seguimiento, logs y reejecución de tareas. |
| Docker Compose | Entorno local reproducible a partir de archivos de configuración versionados. |
| Pytest y GitHub Actions | Pruebas automatizadas y validación de cambios mediante CI. |

### ¿Por qué PostgreSQL antes de Redshift?

PostgreSQL cumple una función OLTP (Online Transaction Processing): consolida mediciones mediante una clave de negocio, aplica restricciones de integridad efectivas y registra la auditoría de cada carga. Amazon Redshift cumple una función OLAP (Online Analytical Processing): utiliza almacenamiento columnar y procesamiento paralelo para construir el modelo dimensional y resolver consultas analíticas.

Esta separación permite completar la persistencia operacional aunque Redshift no esté disponible. Las transferencias confirmadas y sus auditorías permiten identificar períodos pendientes; la recuperación de interrupciones prolongadas puede requerir reprocesamiento controlado. El modelado dimensional reside exclusivamente en Redshift.

La elección híbrida responde a criterios de integridad, trazabilidad y desacoplamiento operacional. No se afirma que sea más económica o rápida que una arquitectura ELT pura: esa comparación no fue validada mediante un benchmark.

## 3. Tecnologías

Python, SQL, Requests, Polars, Apache Parquet, PostgreSQL 16, Psycopg, pgAdmin 9, Amazon Redshift, `redshift_connector`, Apache Airflow 3.4.0, Docker, Docker Compose, Pytest, Git, GitHub y GitHub Actions. Las dependencias de Python se especifican en `requirements.txt`.

## 4. Instalación y ejecución rápida

### 4.1. Requisitos previos

- Git y Docker con Docker Compose (en Windows, Docker Desktop con el motor de contenedores Linux iniciado).
- Una clave válida de la API EIA.
- Acceso de red a una instancia de Amazon Redshift y un esquema existente asignado al usuario, con permisos para crear y operar tablas y vistas en ese esquema.
- Puertos locales 5432, 5050 y 8080 disponibles.
- Python compatible con `requirements.txt` solo si se desean ejecutar comandos o pruebas fuera de Docker.

Redshift es un servicio externo: Docker Compose no crea ni administra el cluster, la base de datos, el esquema asignado o los permisos de AWS.

### 4.2. Clonar y configurar

Comandos para PowerShell desde Windows:

```powershell
git clone https://github.com/eozcariz-hub/gridpulse-energy-data-platform.git
cd gridpulse-energy-data-platform
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

Crear `.env` únicamente si todavía no existe. Completar los valores de ejemplo con las credenciales propias o asignadas para la evaluación. Mantener las variables de conexión y los nombres de los servicios definidos por el proyecto, salvo que el entorno requiera otros valores.

| Variables | Uso |
| --- | --- |
| `EIA_API_KEY`, `EIA_API_URL` | Acceso a la API EIA. |
| `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD` | Base operacional; desde el host se usa `localhost` y desde Airflow, `postgres` (configurado en Compose). |
| `PGADMIN_DEFAULT_EMAIL`, `PGADMIN_DEFAULT_PASSWORD` | Acceso web a pgAdmin. |
| `REDSHIFT_HOST`, `REDSHIFT_PORT`, `REDSHIFT_DB`, `REDSHIFT_USER`, `REDSHIFT_PASSWORD`, `REDSHIFT_SCHEMA` | Conexión al Data Warehouse y selección del esquema existente. |
| `REDSHIFT_MAX_ATTEMPTS`, `REDSHIFT_RETRY_DELAY`, `REDSHIFT_RETRY_BACKOFF` | Política de reintentos de transferencia. |
| `AIRFLOW_DB_NAME`, `AIRFLOW_DB_USER`, `AIRFLOW_DB_PASSWORD` | Base de metadatos de Airflow, separada de la base operacional. |
| `AIRFLOW_JWT_SECRET` | Secreto de autenticación interna de Airflow. Debe configurarse antes de iniciar los servicios. |

Usar contraseñas fuertes y un secreto JWT aleatorio. Para las credenciales incluidas en URI de conexión, utilizar caracteres compatibles con URI o aplicar el escape correspondiente sin modificar inadvertidamente la contraseña real. No publicar `.env`, claves, contraseñas, JWT ni archivos de credenciales generados por Airflow. `.env.example` contiene únicamente valores de referencia.

### 4.3. Levantar el entorno

```powershell
docker compose config --quiet
docker compose up -d
docker compose ps
```

El archivo `Dockerfile` parte de `apache/airflow:3.4.0` e instala las dependencias de GridPulse. Compose construye la imagen `gridpulse-airflow:3.4.0` con la configuración `build` y `pull_policy: build`. Docker puede reutilizar la caché de construcción.

| Servicio | Responsabilidad | Acceso desde el host |
| --- | --- | --- |
| `postgres` | Persistencia operacional GridPulse | `localhost:5432` |
| `pgadmin` | Administración de PostgreSQL | http://localhost:5050 |
| `airflow-postgres` | Metadatos de Airflow | Red interna de Compose |
| `airflow-init` | Migración inicial de metadatos (`airflow db migrate`) | Servicio de inicialización; termina al completar su tarea |
| `airflow-apiserver` | API e interfaz web de Airflow | http://localhost:8080 |
| `airflow-scheduler` | Programación y ejecución mediante LocalExecutor | Red interna de Compose |
| `airflow-dag-processor` | Procesamiento de archivos DAG | Red interna de Compose |

Los archivos DAG, módulos Python, SQL y datos locales se montan desde el repositorio en los servicios correspondientes. Los volúmenes de Docker conservan las bases de datos, los logs y la configuración persistente de los servicios.

**Inicialización automática:**

- PostgreSQL ejecuta los tres scripts de `sql/postgresql/` montados en `/docker-entrypoint-initdb.d` al crear por primera vez el directorio de datos. Un volumen ya inicializado no vuelve a ejecutar esos scripts automáticamente.
- Airflow inicializa sus metadatos mediante `airflow-init`.
- El DAG crea las tablas de staging y auditoría de Redshift si no existen, usando `initialize_redshift()`. El modelo dimensional crea sus estructuras y vistas en la última tarea. El esquema externo debe existir previamente.

Se validó el despliegue sobre el entorno existente y, por separado, la ejecución de los tres scripts de inicialización PostgreSQL sobre una base vacía en un contenedor aislado. No se verificó el arranque integral de Compose sobre volúmenes completamente nuevos ni sobre un esquema Redshift vacío. No utilizar `docker compose down -v` como paso habitual, ya que elimina volúmenes del proyecto.

### 4.4. Acceso a Airflow

Abrir http://localhost:8080 e iniciar sesión con el usuario `admin`. Simple Auth Manager genera automáticamente la contraseña web, que puede consultarse localmente con:

```powershell
docker compose exec airflow-apiserver cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

No compartir ni grabar la salida de este comando. La contraseña web de `admin` no es `AIRFLOW_DB_PASSWORD` ni `AIRFLOW_JWT_SECRET`. El archivo de contraseña se conserva en el volumen del API server. Simple Auth Manager es adecuado para desarrollo y evaluación local; no representa una configuración de autenticación de producción.

### 4.5. Ejecutar el pipeline incremental

1. Abrir el DAG `gridpulse_incremental` en Airflow. Si se encuentra pausado, habilitarlo para programar las ejecuciones diarias.
2. Seleccionar **Trigger**, elegir una ejecución única con fecha lógica válida y mantener la opción de intervalo inferido de la fecha lógica y la programación.
3. Confirmar y comprobar que las seis tareas finalicen en estado exitoso. Consultar los logs de extracción, carga y transferencia; revisar el resumen del modelo en `update_model`.
4. Consultar las tablas y Data Marts del esquema configurado en Redshift (ejemplos en la sección 10).

No es necesario cargar los dos años de histórico para probar el DAG incremental. Una primera ejecución procesa su propia ventana de 72 horas; una reconstrucción del histórico es un procedimiento separado (sección 7).

Para reprocesar la misma ventana, seleccionar una ejecución ya finalizada, limpiar la tarea `extract_eia` junto con sus tareas posteriores (*Downstream*) y confirmar. Esto mantiene el identificador y el intervalo del DAG run y permite comprobar la idempotencia de las mediciones.

Para detener la programación, pausar el DAG en Airflow. Para detener los servicios locales conservando los datos:

```powershell
docker compose stop
```

### 4.6. Acceso a pgAdmin (opcional)

Abrir http://localhost:5050 e ingresar con las variables `PGADMIN_DEFAULT_EMAIL` y `PGADMIN_DEFAULT_PASSWORD`. Para registrar la base operacional desde pgAdmin, utilizar el host `postgres`, puerto 5432, nombre de base, usuario y contraseña definidos en `.env` (no el host `localhost`, que dentro del contenedor apunta al propio pgAdmin).

## 5. Orquestación incremental con Airflow

DAG: `dags/gridpulse_incremental.py`.

```mermaid
flowchart LR
    E[extract_eia] --> T[transform_eia]
    T --> P[load_postgres]
    P --> I[initialize_redshift]
    I --> R[transfer_redshift]
    R --> M[update_model]
```

| Tarea | Función | Reintentos Airflow |
| --- | --- | ---: |
| `extract_eia` | Extrae la ventana de la API, genera Raw comprimido y metadatos, comprueba los archivos esperados. | 0 |
| `transform_eia` | Transforma, valida y genera archivos Parquet con Polars. | 0 |
| `load_postgres` | Consolida las mediciones operacionales con COPY, UPSERT y auditoría. | 1 |
| `initialize_redshift` | Crea las tablas de staging y auditoría de transferencia si no existen. | 0 |
| `transfer_redshift` | Transfiere las mediciones consolidadas con MERGE y auditoría. | 0 |
| `update_model` | Actualiza dimensiones, hechos y vistas; ejecuta los controles de calidad. | 1 |

Los reintentos de `load_postgres` y `update_model` tienen una espera de 60 segundos. `transfer_redshift` utiliza el mecanismo interno de reintentos de Python para evitar multiplicarlo con reintentos de Airflow. La inicialización de Redshift se ubica después de la persistencia PostgreSQL para mantener la independencia operacional.

### Programación y ventana de datos

- `CronTriggerTimetable` con cron `0 18 * * *`, zona UTC e `interval=timedelta(hours=72)`.
- Frecuencia: diaria a las 18:00 UTC (15:00 en Argentina, UTC−3).
- Fecha inicial: 10 de diciembre de 2026, 18:00 UTC.
- `catchup=False`: no programa automáticamente todas las ejecuciones históricas pendientes.
- `max_active_runs=1`: limita el DAG a una ejecución activa.
- Las fechas de procesamiento se obtienen de `data_interval_start` y `data_interval_end`; el código normaliza los extremos a horas UTC y valida que la diferencia sea de 72 horas.
- La API recibe como hora final inclusiva la última hora anterior al fin exclusivo. La transferencia a Redshift emplea el mismo fin exclusivo.
- Cada intervalo diario superpone 48 horas con el anterior y avanza 24 horas. Los UPSERT y MERGE permiten revisar mediciones previamente procesadas.

Las tareas intercambian rutas de archivos y el límite temporal mediante XCom, no el contenido completo de las mediciones. Los archivos intermedios permanecen en el volumen local de datos. El DAG auxiliar `gridpulse_smoke_test.py` corresponde a pruebas de infraestructura, no al flujo incremental principal.

## 6. Extracción, transformación y persistencia operacional

### Extracción y staging

`src/ingestion/eia_extractor.py` realiza consultas a la API con Requests, paginación de 5.000 registros mediante `length` y `offset`, validaciones de origen y generación de archivos JSONL.GZ y metadatos. Se separan las cargas históricas de las incrementales. `extraer_datos()` escribe progresivamente cada registro original mediante `json.dumps()` y `gzip.open()`, valida el archivo descargado y publica los archivos definitivos una vez completadas las comprobaciones.

`src/transformation/eia_transformer.py` utiliza Polars para leer Raw, transformar el esquema, validar el resultado y escribir Parquet particionado por año y mes. Los valores nulos válidos se conservan y los valores negativos de intercambio neto (TI) no constituyen por sí mismos errores.

### PostgreSQL

El esquema `operational` contiene:

- `eia_measurements`: mediciones consolidadas.
- `load_batches`: auditoría de cargas históricas e incrementales.

La clave primaria de las mediciones es `(period_utc, region_code, metric_code)`. Una clave foránea `load_id` referencia la auditoría. Se aplican restricciones NOT NULL, CHECK y claves efectivas en el motor, incluidas las restricciones sobre indicadores, unidades de origen (`megawatthours`), tipos de carga y demanda no negativa.

La persistencia utiliza COPY hacia tablas temporales, clasificación de registros, bloqueo de la tabla durante la consolidación, UPSERT y transacciones. Inserta mediciones nuevas, actualiza solo cuando cambia el contenido, conserva los metadatos de mediciones sin cambios y evita que una carga histórica sobrescriba una medición consolidada mediante una carga incremental. Se verifica la reconciliación de cantidades; ante errores se revierten las modificaciones y se registra el estado de carga.

## 7. Carga histórica (opcional e independiente del DAG)

La carga histórica inicial se ejecuta por separado. No es requisito para comprobar el flujo incremental. El volumen completo es considerable: ejecutar únicamente cuando se desee construir o completar el histórico y exista capacidad y autorización en Redshift. No ejecutar simultáneamente con el DAG incremental.

Para utilizar los módulos desde el host, crear el entorno virtual y configurar `.env` como se indicó antes:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m scripts.exploration.test_postgres_connection
```

Los siguientes ejemplos reutilizan funciones del proyecto y permiten construir el histórico original. El intervalo mensual de descarga incluye ambos meses indicados; el intervalo de transferencia SQL utiliza un extremo final exclusivo. Son instrucciones de reconstrucción basadas en las interfaces existentes; la secuencia completa desde un entorno vacío no se ha validado en esta revisión.

**1. Descargar los archivos históricos.**

```powershell
python -m src.ingestion.eia_extractor --mode historical --start-month 2024-11 --end-month 2026-10
```

**2. Transformar y cargar los archivos históricos en PostgreSQL.**

```powershell
@'
from src.transformation.eia_transformer import process_historical_files
from src.database.postgres_loader import load_parquet_file

for path in process_historical_files():
    print(load_parquet_file(path, load_type="historical"))
'@ | python -
```

**3. Inicializar Redshift, transferir el histórico y actualizar el modelo.**

```powershell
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
```

Las transferencias históricas se confirman por mes; ante interrupciones se puede reanudar desde el período pendiente. Antes de reprocesar períodos antiguos que involucren conflictos de vigencia SCD2, revisar el impacto sobre las versiones regionales y aplicar un procedimiento controlado. No se debe borrar el esquema existente para realizar una carga histórica.

## 8. Integración con Amazon Redshift

`redshift_connection.py` utiliza SSL con validación del certificado y del host (`verify-full`), selecciona el esquema configurado mediante `search_path` y comprueba que sea el esquema activo.

Tablas de entrada:

- `stg_eia_measurements`: mediciones transferidas desde PostgreSQL.
- `transfer_batches`: auditoría de las transferencias.

`initialize_redshift()` reutiliza el ejecutor SQL y crea ambas tablas a partir de los scripts 01 y 02. Utiliza `CREATE TABLE IF NOT EXISTS`, transacción, rollback ante errores y cierre de conexión. No ejecuta instrucciones de borrado ni modifica las mediciones existentes.

### Estrategia de transferencia

- Lectura de PostgreSQL mediante cursor del lado del servidor y lotes de 2.500 registros.
- Inserción múltiple parametrizada en tablas temporales de Redshift.
- Clasificación de registros nuevos, modificados y sin cambios, seguida de MERGE para los registros que requieren modificaciones.
- COMMIT por mes histórico o por ventana incremental de 72 horas.
- ROLLBACK ante errores antes de confirmar la transacción.
- Conservación del `load_id` como referencia a la carga operacional de origen.

La consolidación y la prioridad de cargas se resuelven en PostgreSQL; Redshift recibe las mediciones resultantes.

### Auditoría y resiliencia

Cada intento registra UUID, tipo de carga, período, inicio, fin, cantidades leídas/insertadas/actualizadas/sin cambios, estado (`RUNNING`, `SUCCESS`, `FAILED`) y tipo de excepción si corresponde. Los cambios de mediciones y el estado `SUCCESS` se confirman dentro de la misma transacción.

El mecanismo de recuperación identifica errores de conexión seleccionados, realiza reconexiones, intenta reconciliar auditorías interrumpidas y puede recuperar resultados de transferencias ya confirmadas. Detiene el proceso si no puede reconciliar el estado de auditoría y propaga los errores no recuperables.

Configuración de referencia en `.env`:

```dotenv
REDSHIFT_MAX_ATTEMPTS=3
REDSHIFT_RETRY_DELAY=10
REDSHIFT_RETRY_BACKOFF=2
```

Se permiten hasta tres intentos totales, con esperas previstas de 10 y 20 segundos antes de los reintentos. Una falla de reconciliación puede interrumpir el proceso antes de agotar los intentos.

Durante la carga histórica se produjo una desconexión real de Redshift. Se conservó la información de los períodos confirmados, se recuperó la auditoría interrumpida y se reanudó la transferencia desde el período pendiente. El incidente motivó el desarrollo del mecanismo de resiliencia configurable, posteriormente probado mediante excepciones simuladas sobre conexiones reales.

## 9. Data Warehouse y modelo dimensional

El modelo utiliza un esquema estrella en Redshift. La tabla de hechos contiene una medición por hora UTC, región e indicador; `value_mwh` admite nulos que no se convierten en cero.

```mermaid
flowchart TD
    T[dim_time] --> F[fact_energy_hourly]
    R[dim_region] --> F
    M[dim_metric] --> F
    F --> D[mart_energy_daily]
    F --> A[mart_forecast_accuracy]
```

| Objeto | Función | Estrategia |
| --- | --- | --- |
| `dim_region` | Regiones eléctricas | SCD Tipo 2 (historial de nombres) |
| `dim_metric` | Indicadores y unidad | SCD Tipo 1 (último valor observado) |
| `dim_time` | Calendario horario UTC | Clave determinística `YYYYMMDDHH` |
| `fact_energy_hourly` | Mediciones energéticas | Inserción y actualización incremental |

**SCD (Slowly Changing Dimension)** designa las estrategias de manejo de cambios de atributos dimensionales:

- Tipo 2: `region_id`, `valid_from`, `valid_to`, `is_current`. Conserva versiones de nombres; vigencia inclusiva al inicio y exclusiva al final; `valid_to` nulo para la versión vigente. El cambio se fecha en la primera hora observada con el nuevo nombre.
- Tipo 1: actualiza el nombre del indicador según la última observación disponible, sin historial de versiones; normaliza la unidad a MWh.
- Calendario: incorpora todas las horas entre los extremos observados, aunque falten mediciones. No crea hechos artificiales para cubrir discontinuidades.
- Hechos: utiliza `time_id`, `region_id` y `metric_id`; compara el staging completo con el modelo existente, inserta registros nuevos, actualiza valores modificados y reasigna claves regionales cuando corresponde por cambios SCD2.

En Redshift las restricciones PK y FK declaradas son informativas. La unicidad y la integridad referencial se verifican mediante consultas de calidad. Los conflictos en nombres dentro de una misma hora, las discrepancias con versiones SCD2 cerradas y las observaciones anteriores a la primera versión de una región existente detienen la transformación y requieren reprocesamiento controlado.

### Proceso SQL y calidad de datos

`update_dimensional_model()` ejecuta los scripts 03 a 12, incluyendo 21 controles de calidad, en una transacción:

| Etapa | Operación | Controles |
| --- | --- | ---: |
| 1 | Crear estructuras dimensionales | — |
| 2 | Validar staging | 5 |
| 3 | Actualizar dimensiones | — |
| 4 | Validar dimensiones y correspondencias | 10 |
| 5 | Actualizar hechos | — |
| 6 | Validar modelo dimensional | 4 |
| 7 | Crear o reemplazar Data Marts | — |
| 8 | Validar cobertura de Data Marts | 2 |
| | **Total** | **21** |

Se verifican duplicados, conflictos de nombres, unidades, vigencias SCD2, continuidad del calendario, correspondencias dimensionales, integridad referencial, reconciliación individual de claves y valores entre staging y hechos y cobertura de demanda y pronósticos.

El módulo ejecuta COMMIT si todos los controles resultan satisfactorios. Ante errores, intenta revertir la transacción y propaga la excepción. Airflow realiza un reintento de esta tarea con una espera de 60 segundos. Si se necesita ejecutar únicamente el modelo desde el host, con staging ya cargado y `.env` configurado:

```powershell
python -m src.database.redshift_model
```

## 10. Data Marts y consultas de verificación

Los Data Marts son vistas SQL de consumo con granularidad por día UTC y región (código y nombre regional).

| Vista | Contenido |
| --- | --- |
| `mart_energy_daily` | Demanda, generación neta e intercambio neto diarios en MWh; demanda horaria máxima y número de horas de demanda no nula. |
| `mart_forecast_accuracy` | Horas con demanda y pronóstico disponibles, Bias, MAE y MAPE. |

- **Bias (MWh):** promedio de demanda real menos pronóstico. Un valor positivo indica subestimación promedio.
- **MAE (MWh):** promedio del error absoluto.
- **MAPE (%):** promedio del error porcentual absoluto; excluye del cálculo porcentual las horas con demanda real cero.

Las agregaciones se realizan por región, sin sumar indiscriminadamente regiones que puedan superponerse. Las sumas diarias representan las observaciones disponibles y no implican necesariamente 24 horas completas.

Ejemplos SQL de consulta, desde una sesión conectada al esquema asignado en Redshift (si fuera necesario, establecer previamente su `search_path`):

```sql
SELECT COUNT(*) FROM stg_eia_measurements;
SELECT COUNT(*) FROM fact_energy_hourly;

SELECT period_utc, region_code, metric_code, COUNT(*) AS copies
FROM stg_eia_measurements
GROUP BY period_utc, region_code, metric_code
HAVING COUNT(*) > 1;

SELECT * FROM transfer_batches ORDER BY started_at DESC LIMIT 5;
SELECT * FROM mart_energy_daily LIMIT 10;
SELECT * FROM mart_forecast_accuracy LIMIT 10;
```

En PostgreSQL, desde la base operacional, se pueden consultar las mediciones y la auditoría:

```sql
SELECT COUNT(*) FROM operational.eia_measurements;
SELECT * FROM operational.load_batches ORDER BY load_id DESC LIMIT 5;
```

Los conteos totales dependen de las ventanas e históricos efectivamente cargados.

## 11. Evidencias de funcionamiento

### 11.1. Histórico y transferencia inicial (7 de diciembre de 2026)

| Indicador | Resultado registrado |
| --- | ---: |
| Meses históricos procesados | 24 |
| Registros históricos | 4.921.272 |
| Registros incrementales de prueba | 20.203 |
| Total PostgreSQL | 4.941.475 |
| Total staging Redshift | 4.941.475 |
| Regiones históricas distintas | 78 |
| Indicadores | 4 |
| Valores nulos conservados | 96 |
| Tiempo de carga histórica PostgreSQL | 363,02 s |
| Diferencia de registros entre motores | 0 |
| Claves duplicadas | 0 |
| Grupos reconciliados | 7.104 |
| Grupos con diferencias agregadas | 0 |
| Tiempo de transferencia incremental de prueba | 30,50 s |
| Registros sin cambios en la reejecución de prueba | 20.203 |

La reconciliación compara cantidades, nulos y sumas energéticas por mes, región y métrica, con tolerancia numérica. La carga incremental de prueba correspondió al 8–10 de noviembre de 2026; no constituye una continuidad completa del histórico.

### 11.2. Modelo dimensional (8 de diciembre de 2026)

| Objeto o indicador | Resultado registrado |
| --- | ---: |
| `dim_region` | 78 registros |
| `dim_metric` | 4 registros |
| `dim_time` | 17.760 horas |
| `fact_energy_hourly` | 4.941.475 registros |
| `mart_energy_daily` | 54.546 filas |
| `mart_forecast_accuracy` | 48.896 filas |
| Scripts SQL del modelo ejecutados | 10/10 |
| Controles de calidad aprobados | 21/21 |
| Diferencia de cantidad staging-hechos | 0 |
| Diferencias de claves o valores staging-hechos | 0 |
| Hechos duplicados o huérfanos detectados | 0 |

Dos ejecuciones consecutivas sobre el mismo staging finalizaron con COMMIT, sin diferencias de cantidades ni errores de calidad. Se probaron también cambios SCD2, reasignación de hechos, modificaciones, nulos e inserciones con datos sintéticos.

Estos conteos corresponden a la fecha indicada; no representan los totales actualizados después de las ejecuciones posteriores de Airflow.

### 11.3. Prueba integral de Airflow (15 de diciembre de 2026)

DAG `gridpulse_incremental`, versión v3, ejecución manual `manual__2026-12-15T13:00:39.369146+00:00`. Se levantaron los servicios locales mediante Compose y se completaron las seis tareas en dos ejecuciones de la misma ventana.

| Indicador | Primera ejecución | Reejecución |
| --- | ---: | ---: |
| Inicio de ventana UTC | 2026-12-12 13:00 | 2026-12-12 13:00 |
| Fin exclusivo UTC | 2026-12-15 13:00 | 2026-12-15 13:00 |
| Horas recuperadas | 72/72 | 72/72 |
| Registros extraídos | 18.863 | 18.863 |
| Regiones observadas | 74 | 74 |
| Valores nulos | 0 | 0 |
| Valores negativos TI | 2.483 | 2.483 |
| Tareas exitosas | 6/6 | 6/6 |
| Duración total | 2 min 57 s | 1 min 18 s |

Las duraciones son mediciones observadas, no un benchmark ni una garantía de rendimiento. La diferencia de tiempo entre ejecuciones no permite atribuir una causa sin mediciones adicionales.

### 11.4. Idempotencia de la reejecución (15 de diciembre de 2026)

Se reprocesó el mismo DAG run mediante la opción Clear y Downstream, conservando el intervalo. Los logs del segundo intento registraron:

| Indicador | PostgreSQL | Redshift |
| --- | ---: | ---: |
| Registros leídos | 18.863 | 18.863 |
| Insertados | 0 | 0 |
| Actualizados | 0 | 0 |
| Sin cambios | 18.863 | 18.863 |

Las seis tareas finalizaron nuevamente con éxito, incluida la actualización del modelo y sus controles. No se insertaron nuevas mediciones ni se modificaron las existentes en esta reejecución. La auditoría registra cada intento por separado, por lo que sus tablas sí incorporan registros de ejecución.

### 11.5. Ejecución programada de Airflow (15 de diciembre de 2026)

La programación automática de la versión v3 se verificó en la interfaz de Airflow y en los logs de `extract_eia`, durante la auditoría del 16/12. La ejecución `scheduled__2026-12-15T18:00:00+00:00` figura como programada y exitosa, con las seis tareas completadas.

| Indicador | Resultado observado |
| --- | --- |
| Inicio de ejecución | 15/12/2026 18:00 UTC (15:00 en Argentina) |
| Inicio de ventana UTC | 2026-12-12 18:00 |
| Fin exclusivo UTC | 2026-12-15 18:00 |
| Última hora solicitada UTC | 2026-12-15 17:00 |
| Horas recuperadas a nivel global | 72/72 |
| Registros extraídos | 18.181 |
| Páginas recuperadas | 4 (5.000 + 5.000 + 5.000 + 3.181) |
| Regiones observadas | 74 |
| Valores nulos | 0 |
| Valores negativos TI | 2.296 |
| Duración de extracción | 104,50 s |
| Tareas exitosas | 6/6 |
| Duración total | 2 min 54 s |

El historial visible al 16/12 contenía cinco ejecuciones exitosas de v3 (cuatro manuales y una programada), dos exitosas de v2 y una exitosa y una fallida de v1. Estos resultados corresponden al historial observado, no a una garantía de disponibilidad futura.

### 11.6. Auditoría de bases de datos (16 de diciembre de 2026)

Se realizaron consultas SQL de solo lectura en PostgreSQL y Redshift. Los siguientes resultados representan el estado observado durante la auditoría, no una estimación del volumen ni una promesa de cobertura completa de la fuente.

| Indicador | PostgreSQL (`operational.eia_measurements`) | Redshift (`stg_eia_measurements`) |
| --- | ---: | ---: |
| Mediciones | 4.990.987 | 4.990.987 |
| Regiones distintas | 78 | 78 |
| Indicadores distintos | 4 | 4 |
| Valores nulos | 96 | 96 |
| Claves de negocio duplicadas | 0 | 0 |
| Primera medición UTC | 2024-11-01 00:00 | 2024-11-01 00:00 |
| Última medición UTC | 2026-12-15 17:00 | 2026-12-15 17:00 |

Se normalizaron a UTC las fechas que la interfaz de Redshift mostraba en UTC−3. El volumen aumentó en 49.512 mediciones respecto del corte inicial de 4.941.475.

**Cobertura temporal global (PostgreSQL)**

| Indicador | Resultado |
| --- | ---: |
| Horas esperadas entre los extremos, inclusive | 18.594 |
| Horas distintas con al menos una medición | 17.785 |
| Horas sin ninguna medición | 809 |
| Cobertura global | 95,65 % |

| Inicio faltante UTC (inclusive) | Fin faltante UTC (inclusive) | Horas |
| --- | --- | ---: |
| 2026-11-01 00:00 | 2026-11-07 23:00 | 168 |
| 2026-11-11 00:00 | 2026-12-07 16:00 | 641 |
| **Total** | | **809** |

Las discontinuidades son consistentes con las ventanas procesadas durante el desarrollo. La auditoría no determina por sí sola su causa ni demuestra pérdidas durante la transferencia. La cobertura global mide la existencia de al menos una medición por hora, no la completitud de cada serie región–indicador. No se realizó una carga complementaria durante esta auditoría.

**Modelo dimensional y Data Marts**

| Objeto | Registros al 16/12 |
| --- | ---: |
| `dim_region` | 78 |
| `dim_metric` | 4 |
| `dim_time` | 18.594 |
| `fact_energy_hourly` | 4.990.987 |
| `mart_energy_daily` | 55.212 |
| `mart_forecast_accuracy` | 49.482 |

| Control SQL | Inconsistencias detectadas |
| --- | ---: |
| Diferencia de conteo staging–hechos | 0 |
| Hechos huérfanos | 0 |
| Claves dimensionales duplicadas en hechos | 0 |
| Mediciones staging sin hecho correspondiente o con valor diferente (incluidos nulos) | 0 |
| Regiones sin exactamente una versión vigente SCD2 | 0 |
| Períodos de vigencia inválidos SCD2 | 0 |
| Superposiciones o discontinuidades entre versiones consecutivas SCD2 | 0 |

La comparación staging–hechos utilizó la hora, el indicador y la versión regional aplicable según el intervalo de vigencia. La dimensión temporal contiene el calendario completo entre los extremos observados, incluidas las horas sin hechos. El corte presenta 78 códigos regionales y 78 filas en la dimensión: no hay versiones regionales históricas adicionales en estos datos reales. El comportamiento ante cambios de nombre SCD2 se evaluó con datos sintéticos en las pruebas de integración. Los conteos de los Data Marts no equivalen a una comprobación exhaustiva de todos sus valores agregados.

### 11.7. Reconciliación PostgreSQL–Redshift (16 de diciembre de 2026)

Primero se compararon conteos, nulos y sumas por indicador:

| Indicador | Registros (ambos motores) | Nulos (ambos motores) | Suma MWh (ambos motores) |
| --- | ---: | ---: | ---: |
| D | 1.189.393 | 0 | 26.435.873.298,00 |
| DF | 1.174.868 | 0 | 25.944.598.242,00 |
| NG | 1.318.480 | 0 | 26.166.184.773,00 |
| TI | 1.308.246 | 96 | -246.701.437,00 |

Estas sumas se utilizan únicamente como control de reconciliación; no deben interpretarse como totales nacionales de energía, dado que las regiones pueden superponerse.

Luego se exportaron las agregaciones completas por mes UTC, región e indicador de cada motor. Se compararon ambos CSV en Python mediante una unión externa completa sobre las tres claves, normalizando las fechas y utilizando valores decimales para comparar las sumas exportadas con dos decimales.

| Control | PostgreSQL | Redshift |
| --- | ---: | ---: |
| Meses representados | 26 | 26 |
| Grupos | 7.383 | 7.383 |
| Mediciones representadas | 4.990.987 | 4.990.987 |
| Nulos | 96 | 96 |
| Claves agrupadas duplicadas | 0 | 0 |

| Resultado de comparación | Diferencias |
| --- | ---: |
| Grupos exclusivos de PostgreSQL | 0 |
| Grupos exclusivos de Redshift | 0 |
| Grupos con diferencia de cantidad | 0 |
| Grupos con diferencia de nulos | 0 |
| Grupos con diferencia de suma a dos decimales | 0 |

**Resultado:** 7.383 de 7.383 grupos reconciliados sin diferencias en los campos comparados. Es una reconciliación agregada; no demuestra igualdad individual de todas las mediciones entre PostgreSQL y staging de Redshift. En cambio, la reconciliación individual entre staging y hechos de Redshift sí se verificó (sección 11.6).

Consultas utilizadas para reproducir la reconciliación agrupada:

PostgreSQL:

```sql
SELECT
    DATE_TRUNC('month', period_utc AT TIME ZONE 'UTC') AS mes,
    region_code, metric_code,
    COUNT(*) AS registros,
    COUNT(*) - COUNT(value_mwh) AS nulos,
    ROUND(SUM(value_mwh)::NUMERIC, 2) AS total_mwh
FROM operational.eia_measurements
GROUP BY 1, 2, 3
ORDER BY 1, 2, 3;
```

Redshift (en el esquema asignado):

```sql
SELECT
    DATE_TRUNC('month', period_utc AT TIME ZONE 'UTC') AS mes,
    region_code, metric_code,
    COUNT(*) AS registros,
    COUNT(*) - COUNT(value_mwh) AS nulos,
    ROUND(SUM(value_mwh)::DECIMAL(30,2), 2) AS total_mwh
FROM stg_eia_measurements
GROUP BY 1, 2, 3
ORDER BY 1, 2, 3;
```

Exportar todos los grupos de ambos resultados, sin límites de filas, y comparar las claves y las tres medidas agregadas. Los conteos dependen del estado de las bases al momento de realizar la consulta; evitar cargas concurrentes durante la comparación.

### 11.8. Regresión funcional final (16 de diciembre de 2026)

Después de la revisión de documentación del código y de la regresión completa de Pytest, se lanzó una nueva ejecución manual del DAG. La interfaz de Airflow y los logs de `update_model` registraron:

| Indicador | Resultado |
| --- | --- |
| DAG y versión | `gridpulse_incremental`, v4 |
| Run ID | `manual__2026-12-16T09:18:23.428645+00:00` |
| Inicio y fin (UTC−3) | 06:18:23 – 06:20:23 |
| Duración total | 2 minutos |
| Tareas exitosas | 6/6, todas en su primer intento |
| Reintentos de Airflow | 0 |

| Tarea | Duración |
| --- | ---: |
| `extract_eia` | 44,7 s |
| `transform_eia` | 0,402 s |
| `load_postgres` | 0,496 s |
| `initialize_redshift` | 5,75 s |
| `transfer_redshift` | 18,4 s |
| `update_model` | 45,4 s |

Las ocho etapas de actualización dimensional terminaron correctamente. Los 21 controles internos aprobaron: cinco de staging, diez de dimensiones, cuatro del modelo dimensional y dos de Data Marts. El log confirmó `COMMIT - Transaction completed successfully`.

| Objeto | Filas al finalizar |
| --- | ---: |
| `dim_region` | 78 |
| `dim_metric` | 4 |
| `dim_time` | 18.609 |
| `fact_energy_hourly` | 4.992.897 |
| `mart_energy_daily` | 55.279 |
| `mart_forecast_accuracy` | 49.547 |

El conteo de hechos aumentó en 1.910 respecto del corte de reconciliación de las secciones 11.6 y 11.7. Los controles internos de Redshift no detectaron diferencias de claves, valores o conteos entre staging y hechos, duplicados ni hechos huérfanos. No se repitió la reconciliación completa PostgreSQL–Redshift para este nuevo corte, ni se recalculó la cobertura temporal global. Por ello, las cifras de la reconciliación anterior se conservan con su fecha y alcance originales.

### 11.9. Reproducibilidad del entorno (16 de diciembre de 2026)

Se ejecutaron diez controles sin eliminar los datos o volúmenes del proyecto:

| Control | Evidencia |
| --- | --- |
| Dependencias locales | `python -m pip check`, sin incompatibilidades |
| Requerimientos | `python -m pip install --dry-run -r requirements.txt`, dependencias satisfechas |
| Servicios Compose | Siete servicios en estado esperado; ambas bases PostgreSQL saludables e inicialización Airflow finalizada con código 0 |
| Dependencias del scheduler | `python -m pip check`, sin incompatibilidades |
| Montajes | `src`, `sql` y `data` disponibles en `/opt/gridpulse` |
| Versiones Python | Local 3.14.7; contenedor Airflow 3.13.18 |
| Construcción de imagen | `docker compose build`, correcta |
| Reconstrucción sin caché | `docker compose build --no-cache`, correcta; la capa de instalación de dependencias se ejecutó nuevamente |
| Nueva imagen | Contenedor temporal ejecutando `python -m pip check`, sin incompatibilidades |
| Inicialización PostgreSQL aislada | Tres scripts SQL ejecutados sobre una base vacía; tablas `operational.eia_measurements` y `operational.load_batches` verificadas |

La última prueba se realizó con PostgreSQL 16, sin red, sin puertos publicados y sin los volúmenes existentes. No se cargaron mediciones históricas. La prueba de SQL aislada no sustituye un despliegue integral desde un clon limpio con Airflow y Redshift nuevos.

## 12. Pruebas automatizadas y CI

Desde la raíz del repositorio, con el entorno virtual activo:

```powershell
python -m pytest -q
```

Para consultar el detalle de cada prueba:

```powershell
python -m pytest tests -v
```

El archivo `pytest.ini` configura `testpaths = tests` para limitar el descubrimiento automático a las pruebas del proyecto. De este modo, Pytest no interpreta el DAG auxiliar `dags/gridpulse_smoke_test.py` como un test unitario ni requiere instalar Airflow en el entorno de CI. Airflow se instala en su imagen Docker.

Las pruebas que requieren conexión a las bases de datos se habilitan explícitamente mediante variables de entorno. Ejecutarlas únicamente sobre entornos autorizados para pruebas, después de configurar las credenciales:

```powershell
$env:GRIDPULSE_RUN_POSTGRES_TESTS = "1"
$env:GRIDPULSE_RUN_REDSHIFT_TESTS = "1"
python -m pytest tests -v
Remove-Item Env:GRIDPULSE_RUN_POSTGRES_TESTS
Remove-Item Env:GRIDPULSE_RUN_REDSHIFT_TESTS
```

Para ejecutar solo las pruebas del modelo dimensional con integración Redshift:

```powershell
$env:GRIDPULSE_RUN_REDSHIFT_TESTS = "1"
python -m pytest tests/test_redshift_model.py -v
Remove-Item Env:GRIDPULSE_RUN_REDSHIFT_TESTS
```

Las pruebas de integración emplean datos sintéticos, identificadores únicos, rollback y limpieza explícita de auditorías confirmadas; las del modelo dimensional utilizan tablas temporales aisladas por sesión. GitHub Actions automatiza las pruebas del repositorio en los Pull Requests. Las pruebas que requieren servicios externos no deben depender de credenciales expuestas en GitHub.

### Resultados de las pruebas

| Grupo | Pruebas aprobadas |
| --- | ---: |
| Continuidad temporal | 5 |
| Metadatos | 2 |
| Transformación | 9 |
| Validación EIA | 10 |
| Persistencia PostgreSQL | 6 |
| Configuración de reintentos Redshift | 6 |
| Clasificación de excepciones | 9 |
| Ventanas temporales | 5 |
| Resiliencia y recuperación | 6 |
| Persistencia Redshift | 4 |
| Auditoría Redshift | 3 |
| Modelo dimensional: unitarias | 8 |
| Modelo dimensional: integración | 2 |
| **Total** | **75** |

| Ejecución | Aprobadas | Omitidas | Fallidas | Tiempo |
| --- | ---: | ---: | ---: | ---: |
| 07/12/2026 — suite anterior con integración | 65 | 0 | 0 | 152,51 s |
| 08/12/2026 — modelo dimensional con integración | 10 | 0 | 0 | 176,90 s |
| 08/12/2026 — regresión general sin integración | 60 | 15 | 0 | 8,17 s |
| 15/12/2026 — regresión final local (`python -m pytest tests -v`) | 60 | 15 | 0 | 20,71 s |
| 15/12/2026 — regresión local con `pytest.ini` (`python -m pytest -q`) | 60 | 15 | 0 | 1,03 s |
| 16/12/2026 — regresión sin integraciones (`python -m pytest -q`) | 60 | 15 | 0 | 2,83 s |
| 16/12/2026 — suite completa con ambas integraciones (`python -m pytest -q`) | 75 | 0 | 0 | 336,96 s |
| **16/12/2026 — regresión final posterior a la revisión de documentación** | **75** | **0** | **0** | **303,89 s** |

El 16/12 se ejecutaron las 75 pruebas en una única sesión de Pytest con `GRIDPULSE_RUN_POSTGRES_TESTS=1` y `GRIDPULSE_RUN_REDSHIFT_TESTS=1`. Resultado: **75 passed, 20 warnings in 336.96s (0:05:36)**, sin fallas ni omisiones. En la regresión posterior a la documentación se detectó que seis pruebas de PostgreSQL habían dejado de recolectarse. Se restauró la versión funcional de `tests/test_postgres_persistence.py`, se verificó la recolección de sus seis pruebas y se repitió la suite completa: **75 passed, 20 warnings in 303.89s (0:05:03)**, sin fallas ni omisiones. Las 15 omisiones de la regresión sin integraciones corresponden a seis pruebas PostgreSQL, siete de transferencia Redshift y dos del modelo dimensional, deshabilitadas por configuración.

### Advertencias de dependencias

Las 20 advertencias de la suite completa provienen de `redshift_connector` (versión 2.2.0 declarada en `requirements.txt`), en `core.py`, línea 689 del entorno utilizado: `SSLContext()` sin argumento de protocolo. El resumen de Pytest identificó:

| Advertencia (`DeprecationWarning`) | Cantidad |
| --- | ---: |
| `ssl.SSLContext() without protocol argument is deprecated` | 10 |
| `ssl.PROTOCOL_TLS is deprecated` | 10 |
| **Total** | **20** |

Las advertencias corresponden a dos pruebas del modelo dimensional y ocho de persistencia Redshift por cada tipo de advertencia. No causaron fallas en la ejecución. La revisión identificó su origen en una dependencia externa; no constituye una auditoría de seguridad TLS. Se conserva la dependencia actual y se documenta su actualización compatible como mantenimiento futuro, sin suprimir las advertencias.

### Validación de integración continua

El [Pull Request #8 — Airflow orchestration and automated deployment](https://github.com/eozcariz-hub/gridpulse-energy-data-platform/pull/8) incorporó la orquestación y el despliegue automatizado. Durante su validación se detectó un error de descubrimiento de pruebas: Pytest intentaba importar el DAG auxiliar en un entorno sin Airflow. Se corrigió mediante `pytest.ini`, sin modificar el pipeline ni deshabilitar pruebas del directorio `tests/`.

La [ejecución final de GitHub Actions](https://github.com/eozcariz-hub/gridpulse-energy-data-platform/actions/runs/49553738824) finalizó correctamente y el PR fue mergeado a `main` el 15/12/2026. El check de CI registró una duración de 16 segundos.

Las ejecuciones manuales y programada de Airflow del 15/12 fueron pruebas funcionales sobre el entorno existente, no tests automatizados de Pytest ni pruebas contra una base vacía. La suite completa con integraciones se aprobó localmente el 16/12; no se atribuye ese resultado a GitHub Actions.

## 13. Estructura del repositorio

```text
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
├── pytest.ini                    # Descubrimiento de pruebas en tests/
├── .env.example                  # Plantilla sin secretos
├── .gitignore                    # Exclusión de datos y credenciales
└── README.md                     # Documentación del proyecto
```

Los scripts de exploración permiten diagnosticar conexiones, cobertura de la API, archivos históricos y carga PostgreSQL. El directorio `legacy` conserva la implementación histórica previa; no forma parte del DAG principal. Los scripts SQL numerados de PostgreSQL definen el esquema, la auditoría y las mediciones; los de Redshift definen staging, auditoría, dimensiones, hechos, sus cargas y vistas. Las pruebas se organizan por continuidad, metadatos, transformación, validación, persistencia y modelado.

Los datos y credenciales locales no se publican. `.dockerignore` limita el contexto de construcción a los archivos necesarios para instalar dependencias; el código y los datos se montan durante la ejecución.

### Revisión de documentación y seguridad básica

Se revisaron módulos Python, DAG, scripts SQL, utilidades, pruebas y archivos de despliegue. Se conservaron las versiones funcionales cuando una modificación documental afectó la ejecución o el descubrimiento de pruebas. Durante la revisión se corrigió un comentario SQL que contenía un punto y coma incompatible con el separador de sentencias del ejecutor. La regresión final de 75 pruebas y el DAG v4 exitoso en su primer intento verificaron el estado resultante.

Se verificó que `.env.example` utilice valores de ejemplo, que `.env`, los archivos de datos y el entorno virtual no estén versionados en las rutas consultadas, y que `.gitignore` excluya `.env`, `.env.local`, `data/` y `.venv/`. Se revisaron referencias a credenciales y el historial de las rutas consultadas (`.env`, `data/`, `.venv/`). Estos controles no constituyen un escaneo exhaustivo de secretos en todo el historial ni una auditoría de seguridad de producción.

## 14. Estado y limitaciones

Implementado y validado en el entorno existente: extracción histórica e incremental, transformación y Parquet, consolidación PostgreSQL, transferencia y auditoría Redshift, modelo estrella con SCD2, Data Marts, controles de calidad, 75 pruebas automatizadas aprobadas en una ejecución con integraciones, integración continua aprobada y ejecución incremental end-to-end manual y programada, con idempotencia demostrada mediante una reejecución de la misma ventana. La auditoría del 16/12 verificó los conteos e integridad del modelo y la reconciliación agregada de 7.383 grupos entre motores. La regresión final posterior a la documentación aprobó las 75 pruebas y una nueva ejecución del DAG v4 completó las seis tareas en dos minutos, con los 21 controles internos de Redshift aprobados y 4.992.897 hechos al finalizar. Se verificaron también la reconstrucción de la imagen sin caché y la inicialización SQL aislada de PostgreSQL.

Limitaciones y verificaciones pendientes:

- La construcción de imagen se comprobó con y sin caché. Los scripts PostgreSQL se ejecutaron sobre una base vacía aislada. El despliegue integral desde un clon limpio, incluida la inicialización automática de Compose sobre volúmenes nuevos y la ejecución contra un esquema Redshift vacío, aún requiere validación.
- No se implementa versionado individual de mediciones ni precedencia temporal entre cargas incrementales reprocesadas fuera de orden.
- La reconciliación PostgreSQL–staging Redshift es agregada; la reconciliación individual exhaustiva entre estos dos motores queda pendiente. La comparación individual staging–hechos sí está implementada.
- En el corte de reconciliación del 16/12 se identificaron 809 horas globales sin mediciones en el período observado (168 horas del 1 al 7 de noviembre y 641 horas del 11 de noviembre al 7 de diciembre de 2026 a las 16:00 UTC, inclusive). La cobertura horaria global de ese corte fue 95,65 %; no se recalculó después de la ejecución final v4. La recuperación de períodos faltantes y la evaluación exhaustiva de completitud por serie quedan fuera de la auditoría realizada; requieren trabajo complementario.
- Los conflictos SCD2 históricos o anteriores a la primera versión registrada requieren reprocesamiento controlado.
- La actualización dimensional compara todo el staging; su optimización para volúmenes mayores no está contemplada en esta etapa.
- No se ha realizado una nueva prueba de desconexión física con el mecanismo final de resiliencia. La recuperación automática de auditorías tras un reinicio completo del proceso tampoco está implementada.
- Queda pendiente una prueba integral automatizada del pipeline contra un entorno aislado y vacío. La suite de 75 pruebas con ambas integraciones, la regresión local sin integraciones, GitHub Actions, la ejecución programada v3 y la ejecución manual final v4 ya se verificaron en el entorno existente. El CI de los cambios finales de documentación todavía está pendiente de publicación.
- La suite completa registró 20 advertencias de deprecación SSL en `redshift_connector`. Su origen está identificado; evaluar una actualización compatible de la dependencia en una futura revisión de mantenimiento.
- La configuración de seguridad local no equivale a una configuración de producción. La comparación económica y de rendimiento frente a otras arquitecturas no forma parte de las evidencias disponibles.

Fuera del alcance actual: Amazon S3, visualización mediante herramientas de Business Intelligence y despliegue productivo en cloud.

## 15. Video de demostración y defensa

El video documenta el despliegue, la ejecución del DAG, la llegada de los datos al Data Warehouse y las decisiones de diseño.

**Enlace:** [Video de defensa de GridPulse — Google Drive](https://drive.google.com/file/d/1kOSCgdlYOvCpljY1_mrPztJtidjsMp0I/view?usp=drive_link).
