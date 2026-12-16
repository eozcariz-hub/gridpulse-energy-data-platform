"""Gestiona la conexión reutilizable a la base operacional PostgreSQL.

Centraliza la configuración de acceso utilizada por los módulos de carga
y transferencia de GridPulse. Las credenciales se obtienen de variables
de entorno, sin incorporarlas al código fuente. No crea tablas ni ejecuta
consultas de negocio; esa responsabilidad corresponde a otros módulos.
"""

import os
from pathlib import Path

import psycopg
from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parents[2]


def get_postgres_connection() -> psycopg.Connection:
    """Abre una conexión a PostgreSQL con la configuración del entorno.

    Carga las variables del archivo .env situado en la raíz del proyecto,
    sin sobrescribir las variables de entorno existentes (comportamiento
    predeterminado de load_dotenv). Esto permite utilizar la configuración
    inyectada por Docker Compose o ejecutar el módulo desde el host.

    Returns:
        psycopg.Connection: Conexión abierta con la base operacional.
        El código que la utiliza debe gestionar las transacciones y su cierre.

    Raises:
        KeyError: Si falta alguna variable de conexión requerida.
        ValueError: Si POSTGRES_PORT no puede convertirse a un entero.
        psycopg.OperationalError: Si falla el establecimiento de la conexión.
    """

    load_dotenv(PROJECT_ROOT / ".env")

    # El límite de 10 segundos corresponde al establecimiento de la conexión,
    # no a la duración de las consultas SQL.
    return psycopg.connect(
        host=os.environ["POSTGRES_HOST"],
        port=int(os.environ["POSTGRES_PORT"]),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=10,
    )
