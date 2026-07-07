from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
import os

default_args = {
    'owner': 'saulo',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'pokemon_pipeline_etl',
    default_args=default_args,
    description='ETL diário dos dados da PokéAPI',
    schedule_interval='@daily',
    start_date=datetime(2026, 7, 7),
    catchup=False,
    tags=['pokemon', 'api', 'etl'],
) as dag:

    # A Task que orquestra o script isolado
    executar_script_extracao = BashOperator(
        task_id='extrair_e_carregar_dados',
        # Lembra que a pasta scripts está em /opt/airflow/scripts dentro do Docker
        bash_command='python -u /opt/airflow/scripts/extrair_pokemon.py',
        env={
            **os.environ,
            'DB_HOST': 'postgres', # Aqui a gente avisa o Python que no Docker o banco chama 'postgres'
            'DB_USER': 'airflow',
            'DB_PASS': 'airflow',
            'DB_NAME': 'airflow'
        }
    )

    executar_script_extracao
