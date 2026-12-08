GridPulse — Energy Data Platform
Descripción
GridPulse es un proyecto de ingeniería de datos orientado
a la extracción, almacenamiento, procesamiento y análisis
de información de sistemas eléctricos.

Se desarrolla como Trabajo Práctico Integrador de la
Diplomatura en Cloud Data Engineering del ITBA.
Fuente de datos
- U.S. Energy Information Administration (EIA).
- API v2 — Form EIA-930.
- Frecuencia horaria (UTC).
- Todas las regiones eléctricas disponibles.
- Histórico: noviembre de 2024 a octubre de 2026.
- Extracción incremental con ventana de revisión de 72 horas.
Indicadores
Código  Indicador
D   Demanda eléctrica
DF  Pronóstico de demanda
NG  Generación neta
TI  Intercambio neto de energía

Arquitectura objetivo
EIA API → Python → Raw JSONL.GZ → Polars →
Staging Parquet → PostgreSQL → Amazon Redshift →
Modelo dimensional → Data Marts.
- PostgreSQL: persistencia operativa, integridad y consolidación
  de mediciones.
- Amazon Redshift: Data Warehouse y procesamiento analítico.
- Apache Airflow: orquestación (pendiente de implementación).
- Docker Compose: despliegue de servicios locales.
- GitHub Actions: integración continua.
El proyecto combina procesos ETL para la extracción,
transformación y persistencia operativa, con un enfoque ELT
para las transformaciones analíticas implementadas en Redshift.

Al 8 de diciembre de 2026, el flujo de datos hasta los Data Marts
está implementado y validado por etapas. La orquestación integral
con Airflow y el despliegue integrado permanecen pendientes.
Tecnologías
- Python
- SQL
- Polars
- Apache Parquet
- PostgreSQL
- Psycopg
- pgAdmin
- Amazon Redshift
- Redshift Connector
- Apache Airflow
- Docker y Docker Compose
- Pytest
- Git y GitHub
- GitHub Actions
Configuración local
Crear y activar el entorno virtual:
python -m venv .venv
.\.venv\Scripts\Activate.ps1
Instalar las dependencias:
python -m pip install -r requirements.txt
Crear el archivo de configuración local:
Copy-Item .env.example .env
Configurar las variables de entorno de EIA,
PostgreSQL, pgAdmin y Amazon Redshift.

Las credenciales nunca deben incluirse en el repositorio.
Infraestructura PostgreSQL
Iniciar los servicios locales:
docker compose up -d
Servicios disponibles:
- PostgreSQL: localhost:5432
- pgAdmin: http://localhost:5050
Para inicializar la base de datos, ejecutar los scripts
SQL en el siguiente orden:
1. sql/postgresql/01_create_schema.sql
2. sql/postgresql/02_create_load_batches.sql
3. sql/postgresql/03_create_eia_measurements.sql
Verificar la conexión:
python -m scripts.exploration.test_postgres_connection
Persistencia operativa
El esquema operational contiene dos tablas principales:
- eia_measurements: mediciones consolidadas.
- load_batches: auditoría de las cargas.
La clave primaria de cada medición está compuesta por:
- period_utc
- region_code
- metric_code
La persistencia utiliza COPY, tablas temporales,
UPSERT y transacciones.
Políticas de actualización
- Insertar mediciones nuevas.
- Actualizar mediciones cuyo contenido haya cambiado.
- Omitir actualizaciones innecesarias.
- Conservar los metadatos cuando el contenido no cambia.
- Impedir que una carga histórica sobrescriba una
  medición consolidada mediante una carga incremental.
- Revertir las modificaciones ante errores.
- Registrar los resultados de cada carga.
Resultados de persistencia PostgreSQL
Indicador   Resultado
Archivos históricos 24
Registros históricos    4.921.272
Archivos incrementales de prueba    1
Registros incrementales 20.203
Total persistido    4.941.475
Regiones históricas distintas   78
Indicadores 4
Valores nulos conservados   96
Tiempo de carga histórica   363,02 segundos

La carga incremental de prueba corresponde al período
comprendido entre el 8 y el 10 de noviembre de 2026.
No constituye una continuación temporal completa
del histórico.
Integración con Amazon Redshift
Redshift recibe las mediciones consolidadas de PostgreSQL
mediante una transferencia directa implementada en Python.

La conexión utiliza SSL con validación del certificado
y configuración automática del esquema de trabajo.
Tablas de entrada
- stg_eia_measurements: mediciones transferidas desde PostgreSQL.
- transfer_batches: auditoría de las transferencias.
Scripts de inicialización:
1. sql/redshift/01_create_stg_eia_measurements.sql
2. sql/redshift/02_create_transfer_batches.sql
La auditoría operativa permanece en PostgreSQL.
Redshift mantiene su propia auditoría de transferencia,
conservando el load_id como referencia al origen.
Estrategia de transferencia
- Extracción mediante cursores del lado del servidor.
- Procesamiento por lotes de 2.500 registros.
- Inserción múltiple parametrizada.
- Tablas temporales.
- Clasificación de registros nuevos, modificados y sin cambios.
- Operaciones MERGE.
- Idempotencia.
- COMMIT independiente por mes histórico.
- COMMIT por ventana incremental de 72 horas.
- ROLLBACK ante errores antes de confirmar la transacción.
La transferencia incremental utiliza el fin exclusivo
del período procesado por la ingesta, independientemente
de la fecha de ejecución.

PostgreSQL conserva la responsabilidad de consolidar
las mediciones y resolver las prioridades entre cargas
históricas e incrementales.
Auditoría y trazabilidad
Cada intento de transferencia registra:
- Identificador único UUID.
- Tipo de carga.
- Período procesado.
- Fecha y hora de inicio y finalización.
- Registros leídos, insertados, actualizados y sin cambios.
- Estado RUNNING, SUCCESS o FAILED.
- Tipo de excepción ante errores.
La confirmación de las mediciones y del estado SUCCESS
se realiza dentro de una misma transacción.
Resiliencia
El mecanismo de resiliencia contempla:
- Identificación de errores de conexión recuperables.
- Reconexión automática.
- Recuperación de auditorías interrumpidas.
- Reintentos limitados.
- Espera exponencial entre intentos.
- Recuperación del resultado de transferencias confirmadas.
- Detención preventiva cuando no puede reconciliarse
  el estado de auditoría.
- Propagación de errores no recuperables.
Configuración inicial mediante variables de entorno:
REDSHIFT_MAX_ATTEMPTS=3
REDSHIFT_RETRY_DELAY=10
REDSHIFT_RETRY_BACKOFF=2
Estos parámetros permiten tres intentos totales,
con esperas de 10 y 20 segundos antes de los reintentos.

Los valores pueden modificarse sin alterar el código fuente.
Resultados de transferencia y reconciliación
Resultados validados al 7 de diciembre de 2026:
Indicador   Resultado
Meses históricos transferidos   24
Registros históricos    4.921.272
Registros incrementales 20.203
Total PostgreSQL    4.941.475
Total Redshift  4.941.475
Diferencia de registros 0
Claves duplicadas   0
Grupos reconciliados    7.104
Grupos con diferencias agregadas    0
Tiempo de transferencia incremental 30,50 segundos
Registros sin cambios en reejecución incremental    20.203

La reconciliación compara cantidades de registros,
cantidad de valores nulos y sumas energéticas por
mes, región y métrica, considerando una tolerancia
numérica para los valores de punto flotante.

Durante la carga histórica se produjo una interrupción
de conexión con Redshift. Se comprobó la conservación
de los períodos confirmados, se recuperó el registro
de auditoría interrumpido y se reanudó la transferencia
desde el período pendiente.

Este incidente motivó la incorporación del mecanismo
de resiliencia y reintentos configurables.
Data Warehouse y modelo dimensional
El modelo dimensional se implementa mediante SQL en Amazon Redshift,
sobre las mediciones consolidadas en stg_eia_measurements.
Utiliza un esquema estrella con tres dimensiones y una tabla de hechos.
                   dim_time
                       |
dim_region --- fact_energy_hourly --- dim_metric
                       |
                   Data Marts
La granularidad de la tabla de hechos es una medición por hora UTC,
región eléctrica e indicador. La medida value_mwh admite valores nulos,
que se conservan sin convertirlos en cero.
Objeto  Función Estrategia
dim_region  Regiones eléctricas SCD Tipo 2
dim_metric  Indicadores y unidad    SCD Tipo 1
dim_time    Calendario horario UTC  Clave determinística YYYYMMDDHH
fact_energy_hourly  Mediciones energéticas  Actualización de registros nuevos o modificados

Dimensiones y actualización incremental
- SCD Tipo 2 (Slowly Changing Dimension): conserva el historial de
  nombres regionales mediante region_id, valid_from, valid_to e
  is_current. La vigencia es inclusiva al inicio y exclusiva al final;
  la versión vigente tiene valid_to nulo. La fecha de cambio corresponde
  a la primera hora observada con el nuevo nombre.
- SCD Tipo 1: actualiza el nombre del indicador según la última
  observación disponible, sin conservar versiones anteriores. La unidad
  se normaliza a MWh en la dimensión.
- Calendario: contiene todas las horas UTC entre los extremos de
  cobertura observados, incluidas horas sin mediciones. No genera hechos
  artificiales para completar discontinuidades.
- Hechos: utiliza las claves time_id, region_id y metric_id.
  La carga compara el staging completo con el modelo existente, inserta
  registros nuevos, actualiza valores modificados y reasigna las claves
  regionales cuando corresponde por cambios SCD2.
- Las restricciones PK/FK declaradas en Redshift son informativas;
  la unicidad y la integridad se verifican mediante consultas de calidad.
Los conflictos de nombres en una misma hora, las discrepancias respecto
al historial regional cerrado y las observaciones anteriores a la primera
versión de una región existente detienen la transformación. Su resolución
requiere un reprocesamiento controlado.
Data Marts
Los Data Marts se implementan como vistas SQL de consumo, con granularidad
por día UTC y región (código y nombre regional).
Vista   Contenido
mart_energy_daily   Demanda, generación neta e intercambio neto diarios en MWh; demanda horaria máxima y cantidad de horas de demanda no nulas.
mart_forecast_accuracy  Horas con demanda y pronóstico disponibles, Bias, MAE y MAPE.

Indicadores del pronóstico:
- Bias (MWh): promedio de demanda real menos pronóstico. Un valor
  positivo indica subestimación promedio de la demanda.
- MAE (MWh): promedio del error absoluto.
- MAPE (%): promedio del error porcentual absoluto. Excluye las horas
  con demanda real igual a cero del cálculo porcentual.
Las agregaciones se realizan por región; no se suman indiscriminadamente
regiones eléctricas que puedan superponerse. Las sumas diarias reflejan
las observaciones disponibles, no necesariamente 24 horas completas.
Ejecución del modelo dimensional
Previamente deben existir las tablas de entrada de Redshift, con los datos
transferidos desde PostgreSQL y las variables de entorno configuradas.
Desde la raíz del repositorio, con el entorno virtual activo, ejecutar:
python -m src.database.redshift_model
El módulo reutiliza redshift_connection.py y ejecuta los scripts SQL
03 a 12, con la siguiente secuencia:
1. Crear las estructuras dimensionales.
2. Validar los datos de entrada.
3. Actualizar las dimensiones.
4. Validar las dimensiones y sus correspondencias.
5. Actualizar la tabla de hechos.
6. Validar el modelo dimensional.
7. Crear o reemplazar los Data Marts.
8. Validar la cobertura de los Data Marts.
Se ejecutan 21 controles de calidad en una sola transacción:
5 sobre staging, 10 sobre dimensiones, 4 sobre el modelo dimensional y
2 sobre la cobertura de los Data Marts. Se comprueban duplicados,
conflictos de nombres, unidades, vigencias SCD2, continuidad del calendario,
integridad referencial, conciliación individual de claves y valores entre
staging y hechos, y cobertura de demanda y pronósticos.

El proceso confirma la transacción mediante COMMIT si todos los controles
resultan satisfactorios. Ante errores, intenta ejecutar ROLLBACK y propaga
la excepción. Los reintentos de este módulo todavía no están orquestados
por Airflow.
Resultados del Data Warehouse
Resultados validados al 8 de diciembre de 2026:
Objeto o indicador  Resultado
dim_region  78 registros
dim_metric  4 registros
dim_time    17.760 horas
fact_energy_hourly  4.941.475 registros
mart_energy_daily   54.546 filas de vista
mart_forecast_accuracy  48.896 filas de vista
Scripts SQL ejecutados  10/10
Controles de calidad aprobados  21/21
Diferencias de cantidad entre staging y hechos  0
Diferencias de claves o valores entre staging y hechos  0
Hechos duplicados o huérfanos detectados    0

Dos ejecuciones consecutivas sobre el mismo staging finalizaron con COMMIT,
con las mismas cantidades de registros y sin errores de calidad.
La idempotencia del modelo también se probó con datos sintéticos, incluidos
cambios SCD2, reasignación de hechos, modificaciones de valores, valores
nulos e inserciones nuevas.

La dimensión temporal abarca desde el 1 de noviembre de 2024 a las 00:00 UTC
hasta el 10 de noviembre de 2026 a las 23:00 UTC. Incluye 168 horas sin
mediciones entre el 1 y el 7 de noviembre de 2026. El calendario continuo
no implica cobertura completa de la fuente. La recuperación de ese período
mediante una carga histórica complementaria permanece pendiente.
Pruebas automatizadas
Ejecutar las pruebas habituales:
python -m pytest tests -v
Habilitar las pruebas de integración:
$env:GRIDPULSE_RUN_POSTGRES_TESTS = "1"
$env:GRIDPULSE_RUN_REDSHIFT_TESTS = "1"

python -m pytest tests -v
Deshabilitar las pruebas de integración:
Remove-Item Env:GRIDPULSE_RUN_POSTGRES_TESTS
Remove-Item Env:GRIDPULSE_RUN_REDSHIFT_TESTS
Resultados obtenidos
Grupo   Pruebas aprobadas
Continuidad temporal    5
Metadatos   2
Transformación  9
Validación EIA  10
Persistencia PostgreSQL 6
Configuración de reintentos Redshift    6
Clasificación de excepciones    9
Ventanas temporales 5
Resiliencia y recuperación  6
Persistencia Redshift   4
Auditoría Redshift  3
Modelo dimensional: unitarias   8
Modelo dimensional: integración 2
Total acumulado 75

Resultados por ejecución:
Ejecución   Aprobadas   Omitidas    Fallidas    Tiempo
Suite completa anterior (07/12/2026, con integración)   65  0   0   152,51 s
Modelo dimensional (08/12/2026, con integración)    10  0   0   176,90 s
Regresión general (08/12/2026, sin integración) 60  15  0   8,17 s

Las 75 pruebas tienen resultados satisfactorios acumulados en las
ejecuciones correspondientes. Todavía no se ejecutó la suite ampliada
de 75 pruebas con todas las integraciones habilitadas en una sola corrida.
Las 15 omisiones de la regresión corresponden a 6 pruebas PostgreSQL,
7 de transferencia Redshift y 2 del modelo dimensional, deshabilitadas
por configuración.

La suite anterior registró 16 advertencias de deprecación SSL de
redshift_connector. La ejecución del modelo dimensional registró
4 advertencias cuyo detalle queda pendiente de revisión.

Las pruebas de integración utilizan datos sintéticos, identificadores
únicos, ROLLBACK y limpieza explícita de los registros de auditoría
confirmados. En la suite anterior se verificó que no quedaron mediciones
ni auditorías sintéticas. Las nuevas pruebas dimensionales utilizan tablas
temporales aisladas por sesión y reutilizan los scripts originales de carga.

Para ejecutar específicamente las pruebas del modelo dimensional con
integración Redshift:
$env:GRIDPULSE_RUN_REDSHIFT_TESTS = "1"
python -m pytest tests/test_redshift_model.py -v
Remove-Item Env:GRIDPULSE_RUN_REDSHIFT_TESTS
Estado del proyecto
- [x] Definición y alcance.
- [x] Conexión con la API EIA.
- [x] Extracción histórica.
- [x] Auditoría de cobertura.
- [x] Extracción incremental.
- [x] Validaciones y pruebas unitarias.
- [x] Integración continua.
- [x] Transformación y Staging Parquet.
- [x] Infraestructura PostgreSQL y pgAdmin.
- [x] Persistencia histórica e incremental.
- [x] Pruebas de integración PostgreSQL.
- [x] Integración con Amazon Redshift.
- [x] Transferencia histórica e incremental a Redshift.
- [x] Auditoría de transferencias.
- [x] Resiliencia y reintentos configurables.
- [x] Reconciliación PostgreSQL y Redshift.
- [x] Pruebas de integración Redshift.
- [x] Data Warehouse y modelo dimensional.
- [x] Data Marts.
- [x] Automatización del modelo dimensional mediante Python.
- [x] Controles de calidad y reconciliación staging-hechos.
- [x] Pruebas de integración SCD2, idempotencia y rollback del DW.
- [ ] Orquestación con Apache Airflow.
- [ ] Despliegue integrado con Docker Compose.
- [ ] Validación final end-to-end.
Estructura del proyecto
gridpulse-energy-data-platform/
├── src/
│   ├── ingestion/
│   ├── transformation/
│   └── database/
│       ├── postgres_connection.py
│       ├── postgres_loader.py
│       ├── redshift_connection.py
│       ├── redshift_loader.py
│       └── redshift_model.py
├── scripts/
│   ├── exploration/
│   └── legacy/
├── sql/
│   ├── postgresql/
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
├── data/
│   ├── raw/
│   └── staging/
├── docker-compose.yml
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
Los datos locales y las credenciales están excluidos
del control de versiones.
Limitaciones técnicas y validaciones pendientes
- Versionado individual de mediciones no implementado.
- Precedencia temporal entre cargas incrementales
  reprocesadas fuera de orden no implementada.
- Reconciliación PostgreSQL–staging Redshift agregada, sin comparación
  individual exhaustiva de todas las mediciones entre ambos motores.
  La reconciliación individual staging Redshift–hechos sí está implementada.
- Prueba integral de la función principal de transferencia en una base
  aislada; las pruebas del modelo dimensional utilizan tablas temporales.
- Ejecución de la suite ampliada de 75 pruebas con todas las integraciones
  habilitadas simultáneamente.
- Recuperación de las 168 horas sin mediciones del 1 al 7 de noviembre
  de 2026 y revisión de cobertura por serie.
- Reprocesamiento controlado de conflictos SCD2 históricos o anteriores
  a la primera versión registrada.
- La carga dimensional compara todo el staging; su optimización para
  mayores volúmenes queda fuera de esta etapa.
- Resiliencia validada mediante excepciones simuladas
  sobre conexiones reales, pendiente de una nueva prueba
  de desconexión física.
- Recuperación automática de auditorías interrumpidas
  después del reinicio completo del proceso.
- Revisión de las advertencias de deprecación SSL y de las cuatro
  advertencias de la prueba del modelo dimensional.
- Validación de la distribución de responsabilidades
  y políticas de reintentos entre Python y Airflow.
Ampliaciones fuera del alcance actual
- Almacenamiento en Amazon S3.
- Visualización mediante herramientas de Business Intelligence.
Estas ampliaciones quedan fuera del alcance actual
del Trabajo Práctico Integrador.
