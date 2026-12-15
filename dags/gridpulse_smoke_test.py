"""Temporary DAG to validate the Airflow infrastructure."""

from airflow.sdk import dag, task


@dag(
    dag_id="gridpulse_smoke_test",
    schedule=None,
    catchup=False,
    tags=["gridpulse", "test"],
)
def gridpulse_smoke_test():

    @task
    def check_airflow() -> None:
        print("GridPulse Airflow OK")

    check_airflow()


gridpulse_smoke_test()