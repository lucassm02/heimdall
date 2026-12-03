#!/usr/bin/env bash
set -euo pipefail

container=${SENTRY_TEST_ORACLE_CONTAINER:?set SENTRY_TEST_ORACLE_CONTAINER}
docker exec -i "$container" bash -lc 'sqlplus -s sentry_reader/SentryOracleReader2026@localhost:1521/FREEPDB1' <<'SQL'
WHENEVER SQLERROR EXIT SQL.SQLCODE
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE orders PURGE';
EXCEPTION WHEN OTHERS THEN
  IF SQLCODE != -942 THEN RAISE; END IF;
END;
/
CREATE TABLE orders (id NUMBER(18) PRIMARY KEY, customer_id NUMBER(18) NOT NULL, status VARCHAR2(40), paid NUMBER(1));
INSERT INTO orders VALUES (1, 7, 'paid', 1);
INSERT INTO orders VALUES (2, 7, 'pending', 0);
INSERT INTO orders VALUES (3, 8, 'paid', 1);
COMMIT;
EXIT
SQL

docker exec -i "$container" bash -lc 'sqlplus -s system/SentryOracleTest2026@localhost:1521/FREEPDB1' <<'SQL'
WHENEVER SQLERROR EXIT SQL.SQLCODE
BEGIN
  EXECUTE IMMEDIATE 'DROP USER sentry_select CASCADE';
EXCEPTION WHEN OTHERS THEN
  IF SQLCODE != -1918 THEN RAISE; END IF;
END;
/
CREATE USER sentry_select IDENTIFIED BY SentryOracleSelect2026;
GRANT CREATE SESSION TO sentry_select;
GRANT SELECT ON sentry_reader.orders TO sentry_select;
EXIT
SQL
