PRINT '=== INICIO INIT.SQL ===';
GO

USE master;
GO

-- 1. Restaurar o banco AdventureWorks2019 se ainda não existir
IF DB_ID('AdventureWorks2019') IS NULL
BEGIN
    PRINT 'Restaurando banco AdventureWorks2019 a partir do backup...';

    RESTORE DATABASE AdventureWorks2019
    FROM DISK = N'/var/opt/mssql/backup/AdventureWorks2019.bak'
    WITH
        MOVE N'AdventureWorks2019' TO N'/var/opt/mssql/data/AdventureWorks2019.mdf',
        MOVE N'AdventureWorks2019_log' TO N'/var/opt/mssql/data/AdventureWorks2019_log.ldf',
        REPLACE,
        RECOVERY;

    PRINT 'Restauração concluída.';
END
ELSE
BEGIN
    PRINT 'Banco AdventureWorks2019 já existe. Pulando restauração.';
END
GO

-- 2. Criar login airflow no servidor (se ainda não existir)
IF NOT EXISTS (SELECT 1 FROM sys.server_principals WHERE name = 'airflow')
BEGIN
    PRINT 'Criando login [airflow] no servidor...';
    CREATE LOGIN airflow WITH PASSWORD = 'Admin12345678', CHECK_POLICY = OFF;
END
ELSE
BEGIN
    PRINT 'Login [airflow] já existe. Pulando criação.';
END
GO

-- 3. Criar usuário airflow no banco AdventureWorks2019 e atribuir db_owner
USE AdventureWorks2019;
GO

IF NOT EXISTS (SELECT 1 FROM sys.database_principals WHERE name = 'airflow')
BEGIN
    PRINT 'Criando usuário [airflow] no banco AdventureWorks2019...';
    CREATE USER airflow FOR LOGIN airflow;
END
ELSE
BEGIN
    PRINT 'Usuário [airflow] já existe no banco AdventureWorks2019. Pulando criação.';
END
GO

PRINT 'Adicionando [airflow] à role db_owner...';
ALTER ROLE db_owner ADD MEMBER airflow;
GO

PRINT '=== FIM INIT.SQL ===';
GO
