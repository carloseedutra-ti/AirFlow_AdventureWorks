from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook
from airflow.providers.postgres.hooks.postgres import PostgresHook


SOURCE_CONN_ID = "mssql_adventureworks"  
DW_CONN_ID = "postgres_etl"             


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


with DAG(
    dag_id="etl_adventureworks_dw",
    description="ETL AdventureWorks 2019 -> Data Warehouse (PostgreSQL ETL)",
    default_args=default_args,
    schedule_interval="0 3 * * *",  # todos os dias às 03 horas da manha
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["etl", "adventureworks", "dw"],
) as dag:

    # ------------- DIM CLIENTE -------------

    def extract_dim_cliente(**kwargs):
        """
        Extrai dados de clientes do AdventureWorks (SQL Server)
        """
        mssql = MsSqlHook(mssql_conn_id=SOURCE_CONN_ID)

        sql = """
            SELECT
                c.CustomerID,
                p.BusinessEntityID,
                p.FirstName,
                p.LastName,
                CONCAT(p.FirstName, ' ', p.LastName) AS NomeCompleto,
                e.EmailAddress,
                c.ModifiedDate
            FROM Sales.Customer c
            JOIN Person.Person p
                ON c.PersonID = p.BusinessEntityID
            LEFT JOIN Person.EmailAddress e
                ON e.BusinessEntityID = p.BusinessEntityID;
        """

        records = mssql.get_records(sql)
        kwargs["ti"].xcom_push(key="dim_cliente_raw", value=records)

    def transform_dim_cliente(**kwargs):
        """
        Tratamento simples: trim, lower em e-mail, etc.
        """
        ti = kwargs["ti"]
        raw_records = ti.xcom_pull(key="dim_cliente_raw", task_ids="extract_dim_cliente")

        transformed = []
        for row in raw_records:
            (
                customer_id,
                business_entity_id,
                first_name,
                last_name,
                nome_completo,
                email,
                modified_date,
            ) = row

            nome_completo = (nome_completo or "").strip()
            email = (email or "").lower().strip() if email else None

            transformed.append(
                (
                    customer_id,
                    business_entity_id,
                    first_name,
                    last_name,
                    nome_completo,
                    email,
                    modified_date,
                )
            )

        ti.xcom_push(key="dim_cliente_transformed", value=transformed)

    def load_dim_cliente(**kwargs):
        """
        Cria e carrega a dim_cliente no PostgreSQL (carga completa (full)).
        """
        ti = kwargs["ti"]
        records = ti.xcom_pull(
            key="dim_cliente_transformed", task_ids="transform_dim_cliente"
        )

        pg = PostgresHook(postgres_conn_id=DW_CONN_ID)

        create_sql = """
        CREATE TABLE IF NOT EXISTS dim_cliente (
            sk_cliente          SERIAL PRIMARY KEY,
            customer_id         INT,
            business_entity_id  INT,
            first_name          VARCHAR(50),
            last_name           VARCHAR(50),
            nome_completo       VARCHAR(200),
            email               VARCHAR(200),
            modified_date       TIMESTAMP
        );
        """
        pg.run(create_sql)

        pg.run("TRUNCATE TABLE dim_cliente RESTART IDENTITY;")

        if records:
            pg.insert_rows(
                table="dim_cliente",
                rows=records,
                target_fields=[
                    "customer_id",
                    "business_entity_id",
                    "first_name",
                    "last_name",
                    "nome_completo",
                    "email",
                    "modified_date",
                ],
                commit_every=1000,
            )

    # ------------- DIM PRODUTO -------------

    def extract_dim_produto(**kwargs):
        mssql = MsSqlHook(mssql_conn_id=SOURCE_CONN_ID)
        sql = """
            SELECT
                p.ProductID,
                p.Name,
                p.ProductNumber,
                p.Color,
                p.ListPrice,
                p.Size,
                pc.Name AS Categoria,
                psc.Name AS SubCategoria
            FROM Production.Product p
            LEFT JOIN Production.ProductSubcategory psc
                ON psc.ProductSubcategoryID = p.ProductSubcategoryID
            LEFT JOIN Production.ProductCategory pc
                ON pc.ProductCategoryID = psc.ProductCategoryID;
        """
        records = mssql.get_records(sql)
        kwargs["ti"].xcom_push(key="dim_produto_raw", value=records)

    def transform_dim_produto(**kwargs):
        ti = kwargs["ti"]
        raw_records = ti.xcom_pull(key="dim_produto_raw", task_ids="extract_dim_produto")

        transformed = []
        for row in raw_records:
            (
                product_id,
                name,
                product_number,
                color,
                list_price,
                size,
                categoria,
                subcategoria,
            ) = row

            transformed.append(
                (
                    product_id,
                    (name or "").strip(),
                    (product_number or "").strip(),
                    (color or "").strip() if color else None,
                    float(list_price or 0),
                    (size or "").strip() if size else None,
                    (categoria or "").strip() if categoria else None,
                    (subcategoria or "").strip() if subcategoria else None,
                )
            )

        ti.xcom_push(key="dim_produto_transformed", value=transformed)

    def load_dim_produto(**kwargs):
        ti = kwargs["ti"]
        records = ti.xcom_pull(
            key="dim_produto_transformed", task_ids="transform_dim_produto"
        )

        pg = PostgresHook(postgres_conn_id=DW_CONN_ID)

        create_sql = """
        CREATE TABLE IF NOT EXISTS dim_produto (
            sk_produto      SERIAL PRIMARY KEY,
            product_id      INT,
            name            VARCHAR(200),
            product_number  VARCHAR(50),
            color           VARCHAR(30),
            list_price      NUMERIC(18,2),
            size            VARCHAR(10),
            categoria       VARCHAR(100),
            subcategoria    VARCHAR(100)
        );
        """
        pg.run(create_sql)
        pg.run("TRUNCATE TABLE dim_produto RESTART IDENTITY;")

        if records:
            pg.insert_rows(
                table="dim_produto",
                rows=records,
                target_fields=[
                    "product_id",
                    "name",
                    "product_number",
                    "color",
                    "list_price",
                    "size",
                    "categoria",
                    "subcategoria",
                ],
                commit_every=1000,
            )

    # ------------- DIM DATA -------------

    def build_dim_data(**kwargs):
        """
        Gera a dimensão de datas diretamente no PostgreSQL.
        """
        pg = PostgresHook(postgres_conn_id=DW_CONN_ID)

        create_sql = """
        CREATE TABLE IF NOT EXISTS dim_data (
            sk_data     SERIAL PRIMARY KEY,
            data        DATE,
            ano         INT,
            mes         INT,
            dia         INT,
            nome_mes    VARCHAR(20),
            trimestre   INT
        );
        """
        pg.run(create_sql)
        pg.run("TRUNCATE TABLE dim_data RESTART IDENTITY;")

        generate_sql = """
        INSERT INTO dim_data (data, ano, mes, dia, nome_mes, trimestre)
        SELECT
            d::date AS data,
            EXTRACT(YEAR FROM d)::int AS ano,
            EXTRACT(MONTH FROM d)::int AS mes,
            EXTRACT(DAY FROM d)::int AS dia,
            TO_CHAR(d, 'TMMonth') AS nome_mes,
            EXTRACT(QUARTER FROM d)::int AS trimestre
        FROM generate_series('2010-01-01'::date, '2030-12-31'::date, interval '1 day') d;
        """
        pg.run(generate_sql)

    # ------------- FATO VENDAS -------------

    def extract_fato_vendas(**kwargs):
        """
        Extrai os detalhes de vendas da fonte (AdventureWorks).
        """
        mssql = MsSqlHook(mssql_conn_id=SOURCE_CONN_ID)
        sql = """
            SELECT
                soh.SalesOrderID,
                sod.SalesOrderDetailID,
                soh.OrderDate,
                soh.DueDate,
                soh.ShipDate,
                sod.ProductID,
                soh.CustomerID,
                soh.SalesPersonID,
                sod.OrderQty,
                sod.UnitPrice,
                sod.UnitPriceDiscount,
                sod.LineTotal
            FROM Sales.SalesOrderHeader soh
            JOIN Sales.SalesOrderDetail sod
                ON soh.SalesOrderID = sod.SalesOrderID;
        """
        records = mssql.get_records(sql)
        kwargs["ti"].xcom_push(key="fato_vendas_raw", value=records)

    def transform_fato_vendas(**kwargs):
        """
        Calcula métricas básicas: valor_total, custo_estimado, margem_lucro.
        """
        ti = kwargs["ti"]
        raw_records = ti.xcom_pull(key="fato_vendas_raw", task_ids="extract_fato_vendas")

        transformed = []
        for row in raw_records:
            (
                sales_order_id,
                sales_order_detail_id,
                order_date,
                due_date,
                ship_date,
                product_id,
                customer_id,
                salesperson_id,
                order_qty,
                unit_price,
                unit_price_discount,
                line_total,
            ) = row

            valor_total = float(line_total or 0)
            custo_estimado = valor_total * 0.6  
            margem = valor_total - custo_estimado

            transformed.append(
                (
                    sales_order_id,
                    sales_order_detail_id,
                    order_date,
                    product_id,
                    customer_id,
                    salesperson_id,
                    int(order_qty or 0),
                    float(unit_price or 0),
                    valor_total,
                    custo_estimado,
                    margem,
                )
            )

        ti.xcom_push(key="fato_vendas_transformed", value=transformed)

    def load_fato_vendas(**kwargs):
        """
        Cria e carrega fato_vendas no PostgreSQL.
        (Aqui ainda usando as chaves naturais. Em uma versão 2.0 você
         pode trocar por SK das dimensões com JOIN na dim_*)
        """
        ti = kwargs["ti"]
        records = ti.xcom_pull(
            key="fato_vendas_transformed", task_ids="transform_fato_vendas"
        )

        pg = PostgresHook(postgres_conn_id=DW_CONN_ID)

        create_sql = """
        CREATE TABLE IF NOT EXISTS fato_vendas (
            sk_fato             BIGSERIAL PRIMARY KEY,
            sales_order_id      INT,
            sales_order_detail_id INT,
            data_pedido         DATE,
            product_id          INT,
            customer_id         INT,
            salesperson_id      INT,
            quantidade          INT,
            preco_unitario      NUMERIC(18,2),
            valor_total         NUMERIC(18,2),
            custo_estimado      NUMERIC(18,2),
            margem_lucro        NUMERIC(18,2)
        );
        """
        pg.run(create_sql)
        pg.run("TRUNCATE TABLE fato_vendas RESTART IDENTITY;")

        if records:
            pg.insert_rows(
                table="fato_vendas",
                rows=records,
                target_fields=[
                    "sales_order_id",
                    "sales_order_detail_id",
                    "data_pedido",
                    "product_id",
                    "customer_id",
                    "salesperson_id",
                    "quantidade",
                    "preco_unitario",
                    "valor_total",
                    "custo_estimado",
                    "margem_lucro",
                ],
                commit_every=1000,
            )

    # ------------- TAREFAS -------------

    extract_dim_cliente_task = PythonOperator(
        task_id="extract_dim_cliente",
        python_callable=extract_dim_cliente,
    )

    transform_dim_cliente_task = PythonOperator(
        task_id="transform_dim_cliente",
        python_callable=transform_dim_cliente,
    )

    load_dim_cliente_task = PythonOperator(
        task_id="load_dim_cliente",
        python_callable=load_dim_cliente,
    )

    extract_dim_produto_task = PythonOperator(
        task_id="extract_dim_produto",
        python_callable=extract_dim_produto,
    )

    transform_dim_produto_task = PythonOperator(
        task_id="transform_dim_produto",
        python_callable=transform_dim_produto,
    )

    load_dim_produto_task = PythonOperator(
        task_id="load_dim_produto",
        python_callable=load_dim_produto,
    )

    build_dim_data_task = PythonOperator(
        task_id="build_dim_data",
        python_callable=build_dim_data,
    )

    extract_fato_vendas_task = PythonOperator(
        task_id="extract_fato_vendas",
        python_callable=extract_fato_vendas,
    )

    transform_fato_vendas_task = PythonOperator(
        task_id="transform_fato_vendas",
        python_callable=transform_fato_vendas,
    )

    load_fato_vendas_task = PythonOperator(
        task_id="load_fato_vendas",
        python_callable=load_fato_vendas,
    )

    # ------------- DEPENDÊNCIAS -------------

    
    extract_dim_cliente_task >> transform_dim_cliente_task >> load_dim_cliente_task
    extract_dim_produto_task >> transform_dim_produto_task >> load_dim_produto_task
    build_dim_data_task

    [load_dim_cliente_task, load_dim_produto_task, build_dim_data_task] >> extract_fato_vendas_task
    extract_fato_vendas_task >> transform_fato_vendas_task >> load_fato_vendas_task
