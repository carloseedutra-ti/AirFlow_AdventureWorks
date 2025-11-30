-- Criar banco ETL pertencente ao usuário eduardo
CREATE DATABASE "etl" OWNER eduardo;

-- Garantir que o usuário eduardo tem todos os privilégios em ambos os bancos
GRANT ALL PRIVILEGES ON DATABASE "airflow" TO eduardo;
GRANT ALL PRIVILEGES ON DATABASE "etl" TO eduardo;
