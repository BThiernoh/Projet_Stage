from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    'owner': 'airflow',
    'email': ['thiernoh.univ@gmail.com'],
    'email_on_failure': True,
    'retries': 0,  # Pas de relance pour recevoir le mail immédiatement
}

with DAG(
    dag_id='test_alerte_mail',
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,  # Déclenchement manuel uniquement
    catchup=False,
    tags=['test'],
) as dag:

    tache_echec = BashOperator(
        task_id='forcer_echec',
        bash_command='echo "Test d\'echec pour alerte mail" && exit 1',
    )
