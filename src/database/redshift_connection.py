"""Reusable Amazon Redshift connection for GridPulse."""

import os
from pathlib import Path

import redshift_connector
from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parents[2]


def get_redshift_connection() -> redshift_connector.Connection:
    """Create a secure Redshift connection and validate its schema."""

    load_dotenv(PROJECT_ROOT / ".env")

    schema = os.environ["REDSHIFT_SCHEMA"]
    quoted_schema = '"' + schema.replace('"', '""') + '"'

    conn = redshift_connector.connect(
        host=os.environ["REDSHIFT_HOST"],
        port=int(os.environ["REDSHIFT_PORT"]),
        database=os.environ["REDSHIFT_DB"],
        user=os.environ["REDSHIFT_USER"],
        password=os.environ["REDSHIFT_PASSWORD"],
        ssl=True,
        sslmode="verify-full",
        timeout=30,
    )

    try:
        with conn.cursor() as cursor:
            cursor.execute(f"SET search_path TO {quoted_schema}")
            cursor.execute("SELECT current_schema()")

            current_schema = cursor.fetchone()[0]

            if current_schema != schema:
                raise RuntimeError(
                    "Redshift schema validation failed."
                )

        conn.commit()
        return conn

    except Exception:
        conn.close()
        raise