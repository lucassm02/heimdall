#!/usr/bin/env bash
set -euo pipefail

container=${HEIMDALL_TEST_ORACLE_CONTAINER:?set HEIMDALL_TEST_ORACLE_CONTAINER}
docker exec -i "$container" bash -lc 'sqlplus -s heimdall_reader/HeimdallOracleReader2026@localhost:1521/FREEPDB1' <<'SQL'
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

docker exec -i "$container" bash -lc 'sqlplus -s system/HeimdallOracleTest2026@localhost:1521/FREEPDB1' <<'SQL'
WHENEVER SQLERROR EXIT SQL.SQLCODE
BEGIN
  EXECUTE IMMEDIATE 'DROP USER heimdall_select CASCADE';
EXCEPTION WHEN OTHERS THEN
  IF SQLCODE != -1918 THEN RAISE; END IF;
END;
/
CREATE USER heimdall_select IDENTIFIED BY HeimdallOracleSelect2026;
GRANT CREATE SESSION TO heimdall_select;
GRANT SELECT ON heimdall_reader.orders TO heimdall_select;
EXIT
SQL
