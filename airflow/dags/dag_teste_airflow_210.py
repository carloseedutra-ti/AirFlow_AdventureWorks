from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator


def print_hello():
    print("Olá, Airflow 2.10! DAG de teste funcionando.")


with DAG(
    dag_id="dag_teste_airflow_210",
    description="DAG simples de teste para Airflow 2.10.5",
    start_date=datetime(2025, 1, 1),
    schedule_interval=None,  # executa só quando disparar manualmente
    catchup=False,
    default_args={
        "owner": "airflow",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["teste"],
) as dag:

    say_hello = PythonOperator(
        task_id="say_hello",
        python_callable=print_hello,
    )
