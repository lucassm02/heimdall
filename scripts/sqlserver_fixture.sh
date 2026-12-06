#!/usr/bin/env bash
set -euo pipefail

container=${HEIMDALL_TEST_MSSQL_CONTAINER:?set HEIMDALL_TEST_MSSQL_CONTAINER}
password=${HEIMDALL_TEST_MSSQL_SA_PASSWORD:-HeimdallTest!2026}
sqlcmd=(docker exec "$container" /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "$password" -C -b)

"${sqlcmd[@]}" -d master -Q "IF DB_ID('heimdall_test') IS NULL EXEC('CREATE DATABASE heimdall_test'); IF NOT EXISTS (SELECT 1 FROM sys.server_principals WHERE name='heimdall_reader') CREATE LOGIN heimdall_reader WITH PASSWORD='HeimdallReader!2026'"
"${sqlcmd[@]}" -d heimdall_test -Q "IF OBJECT_ID('dbo.orders','U') IS NULL CREATE TABLE dbo.orders (id BIGINT PRIMARY KEY, customer_id BIGINT NOT NULL, status NVARCHAR(40) NOT NULL, paid BIT NOT NULL); IF NOT EXISTS (SELECT 1 FROM sys.database_principals WHERE name='heimdall_reader') CREATE USER heimdall_reader FOR LOGIN heimdall_reader; GRANT SELECT ON dbo.orders TO heimdall_reader; DELETE FROM dbo.orders; INSERT INTO dbo.orders VALUES (1,7,N'open',0),(2,7,N'paid',1),(3,8,N'open',0)"
"${sqlcmd[@]}" -d heimdall_test -Q "IF OBJECT_ID('dbo.wide_orders','U') IS NULL CREATE TABLE dbo.wide_orders (id BIGINT PRIMARY KEY, status NVARCHAR(MAX) NOT NULL); GRANT SELECT ON dbo.wide_orders TO heimdall_reader; DELETE FROM dbo.wide_orders; INSERT INTO dbo.wide_orders VALUES (1,REPLICATE(CAST(N'X' AS NVARCHAR(MAX)),100000))"
