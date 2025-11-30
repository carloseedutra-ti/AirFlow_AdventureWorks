from datetime import datetime

from airflow import DAG
from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook
from airflow.operators.python import PythonOperator


def test_mssql_connection(**context):
    hook = MsSqlHook(mssql_conn_id="mssql_adventureworks")

    conn = hook.get_conn()
    cursor = conn.cursor()

    cursor.execute("SELECT 1 AS teste;")
    result = cursor.fetchone()

    print("Resultado do SELECT 1 no SQL Server:", result)
    cursor.close()
    conn.close()


with DAG(
    dag_id="test_mssql_connection",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,  
    catchup=False,
    tags=["teste", "mssql"],
) as dag:

    testar_conexao = PythonOperator(
        task_id="testar_conexao_mssql",
        python_callable=test_mssql_connection,
        provide_context=True,
    )
