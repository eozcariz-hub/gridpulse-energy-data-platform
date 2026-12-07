
# GridPulse — Energy Data Platform

## Descripción

GridPulse es un proyecto de ingeniería de datos orientado
a la extracción, almacenamiento, procesamiento y análisis
de información de sistemas eléctricos.

Se desarrolla como Trabajo Práctico Integrador de la
Diplomatura en Cloud Data Engineering del ITBA.

## Fuente de datos

- U.S. Energy Information Administration (EIA).
- API v2 — Form EIA-930.
- Frecuencia horaria (UTC).
- Todas las regiones eléctricas disponibles.
- Histórico: noviembre de 2024 a octubre de 2026.
- Extracción incremental con ventana de revisión de 72 horas.

## Indicadores

| Código | Indicador |
|--------|-----------|
| D | Demanda eléctrica |
| DF | Pronóstico de demanda |
| NG | Generación neta |
| TI | Intercambio neto de energía |

## Arquitectura objetivo

EIA API → Python → Raw JSONL.GZ → Polars →
Staging Parquet → PostgreSQL → Amazon Redshift →
Modelo dimensional → Data Marts.

- PostgreSQL: persistencia operativa, integridad y consolidación
  de mediciones.
- Amazon Redshift: Data Warehouse y procesamiento analítico.
- Apache Airflow: orquestación.
- Docker Compose: despliegue de servicios locales.
- GitHub Actions: integración continua.

El proyecto combina procesos ETL para la extracción,
transformación y persistencia operativa, con un enfoque ELT
para las transformaciones analíticas previstas en Redshift.

## Tecnologías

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

## Configuración local

Crear y activar el entorno virtual:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

Instalar las dependencias:

```powershell
python -m pip install -r requirements.txt
```

Crear el archivo de configuración local:

```powershell
Copy-Item .env.example .env
```

Configurar las variables de entorno de EIA,
PostgreSQL, pgAdmin y Amazon Redshift.

Las credenciales nunca deben incluirse en el repositorio.

## Infraestructura PostgreSQL

Iniciar los servicios locales:

```powershell
docker compose up -d
```

Servicios disponibles:

- PostgreSQL: localhost:5432
- pgAdmin: http://localhost:5050

Para inicializar la base de datos, ejecutar los scripts
SQL en el siguiente orden:

1. sql/postgresql/01_create_schema.sql
2. sql/postgresql/02_create_load_batches.sql
3. sql/postgresql/03_create_eia_measurements.sql

Verificar la conexión:

```powershell
python -m scripts.exploration.test_postgres_connection
```

## Persistencia operativa

El esquema operational contiene dos tablas principales:

- eia_measurements: mediciones consolidadas.
- load_batches: auditoría de las cargas.

La clave primaria de cada medición está compuesta por:

- period_utc
- region_code
- metric_code

La persistencia utiliza COPY, tablas temporales,
UPSERT y transacciones.

### Políticas de actualización

- Insertar mediciones nuevas.
- Actualizar mediciones cuyo contenido haya cambiado.
- Omitir actualizaciones innecesarias.
- Conservar los metadatos cuando el contenido no cambia.
- Impedir que una carga histórica sobrescriba una
  medición consolidada mediante una carga incremental.
- Revertir las modificaciones ante errores.
- Registrar los resultados de cada carga.

## Resultados de persistencia PostgreSQL

| Indicador | Resultado |
|-----------|-----------|
| Archivos históricos | 24 |
| Registros históricos | 4.921.272 |
| Archivos incrementales de prueba | 1 |
| Registros incrementales | 20.203 |
| Total persistido | 4.941.475 |
| Regiones históricas distintas | 78 |
| Indicadores | 4 |
| Valores nulos conservados | 96 |
| Tiempo de carga histórica | 363,02 segundos |

La carga incremental de prueba corresponde al período
comprendido entre el 8 y el 10 de noviembre de 2026.
No constituye una continuación temporal completa
del histórico.

## Integración con Amazon Redshift

Redshift recibe las mediciones consolidadas de PostgreSQL
mediante una transferencia directa implementada en Python.

La conexión utiliza SSL con validación del certificado
y configuración automática del esquema de trabajo.

### Tablas de entrada

- stg_eia_measurements: mediciones transferidas desde PostgreSQL.
- transfer_batches: auditoría de las transferencias.

Scripts de inicialización:

1. sql/redshift/01_create_stg_eia_measurements.sql
2. sql/redshift/02_create_transfer_batches.sql

La auditoría operativa permanece en PostgreSQL.
Redshift mantiene su propia auditoría de transferencia,
conservando el load_id como referencia al origen.

### Estrategia de transferencia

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

### Auditoría y trazabilidad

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

### Resiliencia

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

```dotenv
REDSHIFT_MAX_ATTEMPTS=3
REDSHIFT_RETRY_DELAY=10
REDSHIFT_RETRY_BACKOFF=2
```

Estos parámetros permiten tres intentos totales,
con esperas de 10 y 20 segundos antes de los reintentos.

Los valores pueden modificarse sin alterar el código fuente.

### Resultados de transferencia y reconciliación

Resultados validados al 7 de diciembre de 2026:

| Indicador | Resultado |
|-----------|-----------|
| Meses históricos transferidos | 24 |
| Registros históricos | 4.921.272 |
| Registros incrementales | 20.203 |
| Total PostgreSQL | 4.941.475 |
| Total Redshift | 4.941.475 |
| Diferencia de registros | 0 |
| Claves duplicadas | 0 |
| Grupos reconciliados | 7.104 |
| Grupos con diferencias agregadas | 0 |
| Tiempo de transferencia incremental | 30,50 segundos |
| Registros sin cambios en reejecución incremental | 20.203 |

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

## Pruebas automatizadas

Ejecutar las pruebas habituales:

```powershell
python -m pytest tests -v
```

Habilitar las pruebas de integración:

```powershell
$env:GRIDPULSE_RUN_POSTGRES_TESTS = "1"
$env:GRIDPULSE_RUN_REDSHIFT_TESTS = "1"

python -m pytest tests -v
```

Deshabilitar las pruebas de integración:

```powershell
Remove-Item Env:GRIDPULSE_RUN_POSTGRES_TESTS
Remove-Item Env:GRIDPULSE_RUN_REDSHIFT_TESTS
```

### Resultados obtenidos

| Grupo | Pruebas aprobadas |
|-------|-------------------|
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
| Total | 65 |

Resultado de la suite completa:

- 65 pruebas aprobadas.
- 0 pruebas fallidas.
- 0 pruebas omitidas.
- 16 advertencias de deprecación SSL de redshift_connector.
- Tiempo de ejecución: 152,51 segundos.

Las pruebas de integración utilizan datos sintéticos,
identificadores únicos, ROLLBACK y limpieza explícita
de los registros de auditoría confirmados.

Se verificó que no quedaron mediciones ni auditorías
sintéticas generadas por la suite de pruebas.

## Estado del proyecto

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
- [ ] Data Warehouse y modelo dimensional.
- [ ] Data Marts.
- [ ] Orquestación con Apache Airflow.
- [ ] Despliegue integrado con Docker Compose.
- [ ] Validación final end-to-end.

## Estructura del proyecto

```text
gridpulse-energy-data-platform/
├── src/
│   ├── ingestion/
│   ├── transformation/
│   └── database/
│       ├── postgres_connection.py
│       ├── postgres_loader.py
│       ├── redshift_connection.py
│       └── redshift_loader.py
├── scripts/
│   ├── exploration/
│   └── legacy/
├── sql/
│   ├── postgresql/
│   └── redshift/
│       ├── 01_create_stg_eia_measurements.sql
│       └── 02_create_transfer_batches.sql
├── tests/
│   ├── test_eia_continuity.py
│   ├── test_eia_metadata.py
│   ├── test_eia_transformer.py
│   ├── test_eia_validation.py
│   ├── test_postgres_persistence.py
│   └── test_redshift_persistence.py
├── data/
│   ├── raw/
│   └── staging/
├── docker-compose.yml
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
```

Los datos locales y las credenciales están excluidos
del control de versiones.

## Limitaciones técnicas y validaciones pendientes

- Versionado individual de mediciones no implementado.
- Precedencia temporal entre cargas incrementales
  reprocesadas fuera de orden no implementada.
- Reconciliación agregada, sin comparación individual
  exhaustiva de todas las mediciones.
- Pruebas automatizadas de la función principal de carga
  mediante una base de datos aislada.
- Resiliencia validada mediante excepciones simuladas
  sobre conexiones reales, pendiente de una nueva prueba
  de desconexión física.
- Recuperación automática de auditorías interrumpidas
  después del reinicio completo del proceso.
- Revisión de las advertencias de deprecación SSL.
- Validación de la distribución de responsabilidades
  y políticas de reintentos entre Python y Airflow.

## Ampliaciones fuera del alcance actual

- Almacenamiento en Amazon S3.
- Visualización mediante herramientas de Business Intelligence.

Estas ampliaciones quedan fuera del alcance actual
del Trabajo Práctico Integrador.
