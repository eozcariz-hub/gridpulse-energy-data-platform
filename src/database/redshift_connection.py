"""Gestiona la conexión reutilizable al Data Warehouse de GridPulse.

Centraliza la configuración de acceso a Amazon Redshift, el uso de TLS
con verificación del certificado y del nombre del servidor, y la selección
del esquema asignado al proyecto. Los módulos de transferencia y modelado
reutilizan esta conexión sin incorporar credenciales en el código fuente.
"""

import os
from pathlib import Path

import redshift_connector
from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parents[2]


def get_redshift_connection() -> redshift_connector.Connection:
    """Establece una conexión con Redshift y verifica el esquema activo.

    Carga la configuración del archivo .env sin sobrescribir las variables
    de entorno existentes. Utiliza SSL en modo verify-full para verificar
    el certificado del servidor y su identidad, con timeout de 30 segundos.
    Configura search_path y comprueba que el esquema activo coincida con
    REDSHIFT_SCHEMA antes de devolver la conexión. No crea el esquema:
    este debe existir y estar disponible para el usuario configurado.

    Returns:
        redshift_connector.Connection: Conexión abierta, con el esquema
            verificado y la transacción de configuración confirmada.
            El módulo llamador debe gestionar su cierre y sus transacciones.

    Raises:
        KeyError: Si falta una variable de entorno requerida.
        ValueError: Si REDSHIFT_PORT no puede convertirse a entero.
        RuntimeError: Si el esquema activo no coincide con el configurado.
        Exception: Los errores de conexión o configuración se propagan al
            llamador. Si falla la configuración tras conectar, se intenta
            cerrar la conexión antes de propagar la excepción.
    """

    load_dotenv(PROJECT_ROOT / ".env")

    schema = os.environ["REDSHIFT_SCHEMA"]
    # Escapar comillas del identificador SQL antes de configurar search_path.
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

        # Confirmar la configuración de sesión antes de entregar la conexión.
        conn.commit()
        return conn

    except Exception:
        # No devolver una conexión cuyo esquema no pudo verificarse.
        conn.close()
        raise
