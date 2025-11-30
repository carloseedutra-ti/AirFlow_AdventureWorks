from datetime import datetime

from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import PythonOperator


def test_postgres_connection(**context):
    hook = PostgresHook(postgres_conn_id="postgres_etl")

    conn = hook.get_conn()
    cursor = conn.cursor()

    cursor.execute("SELECT 1 AS teste;")
    result = cursor.fetchone()

    print("Resultado do SELECT 1 no Postgres:", result)

    cursor.close()
    conn.close()


with DAG(
    dag_id="test_postgres_connection",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,  
    catchup=False,
    tags=["teste", "postgres"],
) as dag:

    testar_conexao_pg = PythonOperator(
        task_id="testar_conexao_postgres",
        python_callable=test_postgres_connection,
        provide_context=True,
    )
