"""Verify the PostgreSQL connection."""

from src.database.postgres_connection import get_postgres_connection


def main() -> None:
    """Connect to PostgreSQL and verify database information."""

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