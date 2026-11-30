from datetime import datetime
from airflow.sdk import dag, task

@dag(
    dag_id="mon_premier_dag",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
)
def pipeline():

    @task
    def extraire():
        return [1, 2, 3]

    @task
    def transformer(donnees):
        return [x * 2 for x in donnees]

    @task
    def charger(donnees):
        print(f"Chargement de : {donnees}")

    charger(transformer(extraire()))

pipeline()