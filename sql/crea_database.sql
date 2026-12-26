-- Eseguire in SSMS sull'istanza locale della tesi.
USE [master];
GO

IF DB_ID(N'OCEL_SOURCE') IS NULL
    EXEC (N'CREATE DATABASE [OCEL_SOURCE]');
GO

IF DB_ID(N'LOGISTICS_DWH') IS NULL
    EXEC (N'CREATE DATABASE [LOGISTICS_DWH]');
GO

SELECT name AS database_tesi, state_desc AS stato
FROM sys.databases
WHERE name IN (N'OCEL_SOURCE', N'LOGISTICS_DWH')
ORDER BY name;
