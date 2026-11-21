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
- Volumen histórico descargado: 4.921.272 registros.

## Indicadores

| Código | Indicador |
|--------|-----------|
| D | Demanda eléctrica |
| DF | Pronóstico de demanda |
| NG | Generación neta |
| TI | Intercambio neto de energía |

## Arquitectura objetivo

EIA API → Python → JSONL.GZ → Parquet → Amazon Redshift
→ Modelo dimensional → Power BI

Orquestación: Apache Airflow.
Despliegue: Docker Compose.
Versionado y CI: GitHub y GitHub Actions.

## Tecnologías

- Python
- SQL
- Git y GitHub
- Apache Parquet
- Amazon Redshift
- Apache Airflow
- Docker
- Power BI

## Configuración local

Crear y activar el entorno virtual:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

Instalar las dependencias utilizadas actualmente:

```powershell
python -m pip install requests python-dotenv
```

Crear el archivo de configuración local:

```powershell
Copy-Item .env.example .env
```

Configurar una API key propia de EIA en el archivo .env.
Las credenciales nunca deben incluirse en el repositorio.

## Estado del proyecto

- [x] Definición y alcance.
- [x] Conexión con la API EIA.
- [x] Extracción histórica.
- [x] Auditoría inicial de cobertura.
- [ ] Validación de extracción incremental.
- [ ] Tests unitarios y CI.
- [ ] Staging Parquet.
- [ ] Data Warehouse y modelo dimensional.
- [ ] Orquestación con Airflow.
- [ ] Despliegue con Docker Compose.
- [ ] Visualización en Power BI.

## Estructura del proyecto

```text
gridpulse-energy-data-platform/
├── src/
│   └── ingestion/
│       └── eia_extractor.py
├── scripts/
│   ├── exploration/
│   └── legacy/
├── .env.example
├── .gitignore
└── README.md
```

- `src/`: código fuente principal del proyecto.
- `scripts/exploration/`: scripts de exploración, conexión y auditoría de datos.
- `scripts/legacy/`: versiones anteriores de los scripts de extracción.
- `.env.example`: plantilla de configuración sin credenciales.
- `.gitignore`: reglas de exclusión del control de versiones.