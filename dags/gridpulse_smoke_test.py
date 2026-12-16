"""DAG auxiliar para comprobar el funcionamiento básico de Apache Airflow.

Se ejecuta manualmente y no forma parte del pipeline incremental de GridPulse.
Permite verificar que Airflow puede importar el DAG y ejecutar una tarea Python
sin acceder a la API EIA, PostgreSQL ni Redshift.
"""

from airflow.sdk import dag, task


@dag(
    dag_id="gridpulse_smoke_test",
    schedule=None,
    catchup=False,
    tags=["gridpulse", "test"],
)
def gridpulse_smoke_test():
    """Define un DAG de diagnóstico con una única tarea y sin programación.

    La ejecución manual permite comprobar la infraestructura de orquestación.
    No valida conexiones externas ni la calidad de los datos de GridPulse.
    """

    @task
    def check_airflow() -> None:
        """Escribe un mensaje de diagnóstico en el log de la tarea.

        No recibe parámetros, no devuelve datos y no modifica ningún recurso
        externo.
        """
        print("GridPulse Airflow OK")

    check_airflow()


gridpulse_smoke_test()
