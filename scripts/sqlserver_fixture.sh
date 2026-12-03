#!/usr/bin/env bash
set -euo pipefail

container=${SENTRY_TEST_MSSQL_CONTAINER:?set SENTRY_TEST_MSSQL_CONTAINER}
password=${SENTRY_TEST_MSSQL_SA_PASSWORD:-SentryTest!2026}
sqlcmd=(docker exec "$container" /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "$password" -C -b)

"${sqlcmd[@]}" -d master -Q "IF DB_ID('sentry_test') IS NULL EXEC('CREATE DATABASE sentry_test'); IF NOT EXISTS (SELECT 1 FROM sys.server_principals WHERE name='sentry_reader') CREATE LOGIN sentry_reader WITH PASSWORD='SentryReader!2026'"
"${sqlcmd[@]}" -d sentry_test -Q "IF OBJECT_ID('dbo.orders','U') IS NULL CREATE TABLE dbo.orders (id BIGINT PRIMARY KEY, customer_id BIGINT NOT NULL, status NVARCHAR(40) NOT NULL, paid BIT NOT NULL); IF NOT EXISTS (SELECT 1 FROM sys.database_principals WHERE name='sentry_reader') CREATE USER sentry_reader FOR LOGIN sentry_reader; GRANT SELECT ON dbo.orders TO sentry_reader; DELETE FROM dbo.orders; INSERT INTO dbo.orders VALUES (1,7,N'open',0),(2,7,N'paid',1),(3,8,N'open',0)"
"${sqlcmd[@]}" -d sentry_test -Q "IF OBJECT_ID('dbo.wide_orders','U') IS NULL CREATE TABLE dbo.wide_orders (id BIGINT PRIMARY KEY, status NVARCHAR(MAX) NOT NULL); GRANT SELECT ON dbo.wide_orders TO sentry_reader; DELETE FROM dbo.wide_orders; INSERT INTO dbo.wide_orders VALUES (1,REPLICATE(CAST(N'X' AS NVARCHAR(MAX)),100000))"
