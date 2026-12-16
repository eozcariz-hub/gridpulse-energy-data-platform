"""Diagnóstico manual de la conexión operacional a PostgreSQL.

Utiliza la configuración de conexión centralizada de GridPulse para consultar
información del servidor. No crea ni modifica tablas o mediciones.
Es un script de exploración independiente del DAG y de la suite de Pytest.
"""

from src.database.postgres_connection import get_postgres_connection


def main() -> None:
    """Comprueba la conexión y muestra los datos básicos de la sesión.

    Abre una conexión mediante get_postgres_connection(), ejecuta una consulta
    de diagnóstico y muestra la versión del motor, la base de datos activa y
    el usuario conectado. Los gestores de contexto administran el cursor y
    la conexión. La salida incluye el usuario de la sesión, por lo que debe
    revisarse antes de compartirla públicamente.

    Returns:
        None: Los resultados se muestran en la terminal.

    Raises:
        KeyError: Si falta una variable de entorno requerida por la conexión.
        ValueError: Si el puerto configurado no puede convertirse a entero.
        psycopg.Error: Si falla la conexión o la consulta SQL.
    """

    with get_postgres_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute("""
                SELECT
                    version(),
                    current_database(),
                    current_user;
            """)

            result = cursor.fetchone()

            print("Conexion a PostgreSQL exitosa")
            print(f"Version: {result[0]}")
            print(f"Base de datos: {result[1]}")
            print(f"Usuario: {result[2]}")


if __name__ == "__main__":
    main()
