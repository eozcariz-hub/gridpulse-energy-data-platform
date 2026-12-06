"""Reusable PostgreSQL connection for GridPulse."""

import os
from pathlib import Path

import psycopg
from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parents[2]


def get_postgres_connection() -> psycopg.Connection:
    """Create a PostgreSQL connection using environment variables."""

    load_dotenv(PROJECT_ROOT / ".env")

    return psycopg.connect(
        host=os.environ["POSTGRES_HOST"],
        port=int(os.environ["POSTGRES_PORT"]),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=10,
    )