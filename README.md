# Docker Airflow + SQL Server (AdventureWorks) + Postgres (ETL) 

## Visao geral
- Stack dockerizada para testes de ETL com Airflow 2.10.5 (executor Local).
- SQL Server 2019 restaura o backup AdventureWorks2019 e cria login/usuario `airflow`.
- Postgres 16 provê dois bancos: `airflow` (metadata) e `etl` (destino do DW).
- Airflow conecta nas duas fontes (MSSQL e Postgres) via conexoes criadas no `airflow-init` e executa DAGs de carga e testes.

## Estrutura
- `airflow/`: Dockerfile, docker-compose e DAGs (`dags/`), consultas de KPI (`Sql/`), volumes para `logs/` e `plugins/`.
- `postgres/`: docker-compose e scripts de init em `postgres-init/` (cria DB `etl`).
- `sqlserver/`: docker-compose, script `scripts/init.sql` que restaura o backup `backup/AdventureWorks2019.bak` e cria o login.

## Pre-requisitos
- Docker e Docker Compose instalados.
- Espaço em disco para o backup (~200 MB) e volumes.
- Fazer download do backup do banco de dados AdventureWorks 2019 OLTP e salvar na pasta sqlserver/backup
  https://learn.microsoft.com/pt-br/sql/samples/adventureworks-install-configure?view=sql-server-ver17&tabs=ssms


## Como subir
1) SQL Server (restaura o backup)
```bash
cd sqlserver
docker-compose up -d          # aguarde ~40s pela restauracao do .bak
```
2) Postgres (metadata do Airflow + DW)
```bash
cd postgres
docker-compose up -d
```
3) Airflow (build da imagem com provider MSSQL)
```bash
cd airflow
docker-compose build
docker-compose up -d
```
- O servico `airflow-init` roda uma vez para migrar DB, criar usuario admin e registrar conexoes.
- Webserver: http://localhost:8080 (usuario `eduardo`, senha `Admin@123` conforme compose).

## Conexoes padrao (definidas no airflow-init)
- `mssql_adventureworks`: host `192.168.19.110`, porta `1433`, login `airflow`, senha `Admin12345678`, schema `AdventureWorks2019`.
- `postgres_etl`: host `192.168.19.110`, porta `5432`, login `eduardo`, senha `Admin1234567`, schema `etl`.
- Ajuste hosts/senhas no `airflow/docker-compose.yml`.

## DAGs principais (`airflow/dags`)
- `etl_adventureworks_dw`: extrai de AdventureWorks (MSSQL) e carrega em Postgres (`etl`) as dimensoes cliente, produto, data e fato vendas. Usa truncamento a cada execucao.
- `test_mssql_connection`: `SELECT 1` via `mssql_adventureworks`.
- `test_postgres_connection`: `SELECT 1` via `postgres_etl`.
- `dag_teste_airflow_210`: DAG de hello world.

## Consultas de KPI (`airflow/Sql`)
- Queries prontas sobre `fato_vendas` e dimensoes (ex.: total de vendas, ticket medio, top 10 produtos, variacao mensal).

## Credenciais e chaves
- Todas as senhas, Fernet key e conexoes estao em texto claro nos compose/scripts. Para uso fora de ambiente de laboratorio, mover para variaveis de ambiente/secret store e rotacionar as chaves.

## Comandos uteis
- Subir/derrubar: `docker-compose up -d` / `docker-compose down` em cada pasta (`sqlserver/`, `postgres/`, `airflow/`).
- Logs: `docker-compose logs -f <servico>`.
- Limpar volumes persistentes: remover `postgres/postgres-data/` e volume `mssql_data` (perde dados/backup restaurado).
