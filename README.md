# GridPulse — Energy Data Engineering Platform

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

- PostgreSQL: persistencia operativa y consolidación
  de mediciones.
- Amazon Redshift: Data Warehouse y procesamiento analítico.
- Apache Airflow: orquestación.
- Docker Compose: despliegue de servicios locales.
- GitHub Actions: integración continua.

## Tecnologías

- Python
- SQL
- Polars
- Apache Parquet
- PostgreSQL
- Psycopg
- pgAdmin
- Amazon Redshift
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
PostgreSQL y pgAdmin.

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
- Impedir que una carga histórica sobrescriba una
  medición consolidada mediante una carga incremental.
- Revertir las modificaciones ante errores.
- Registrar los resultados de cada carga.

## Resultados de persistencia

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

## Pruebas automatizadas

Ejecutar las pruebas habituales:

```powershell
python -m pytest tests -v
```

Habilitar las pruebas de integración con PostgreSQL:

```powershell
$env:GRIDPULSE_RUN_POSTGRES_TESTS = "1"
python -m pytest tests -v
```

Deshabilitar las pruebas de integración:

```powershell
Remove-Item Env:GRIDPULSE_RUN_POSTGRES_TESTS
```

Resultados obtenidos:

| Grupo | Pruebas aprobadas |
|-------|-------------------|
| Continuidad temporal | 5 |
| Metadatos | 2 |
| Transformación | 9 |
| Validación EIA | 10 |
| Persistencia PostgreSQL | 6 |
| Total | 32 |

Las pruebas de integración utilizan datos sintéticos
y ROLLBACK para evitar modificaciones permanentes
sobre las mediciones reales.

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
- [ ] Integración con Amazon Redshift.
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
├── scripts/
│   ├── exploration/
│   └── legacy/
├── sql/
│   └── postgresql/
├── tests/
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

## Limitaciones y ampliaciones futuras

- Versionado individual de mediciones.
- Precedencia temporal entre cargas incrementales
  reprocesadas fuera de orden.
- Pruebas automatizadas de la función principal de
  carga mediante una base de datos aislada.
- Almacenamiento en Amazon S3.
- Visualización mediante herramientas de Business
  Intelligence.

Estas ampliaciones quedan fuera del alcance actual
del Trabajo Práctico Integrador.