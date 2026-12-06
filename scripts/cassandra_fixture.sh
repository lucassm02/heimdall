#!/usr/bin/env bash
set -euo pipefail

container=${HEIMDALL_TEST_CASSANDRA_CONTAINER:?set HEIMDALL_TEST_CASSANDRA_CONTAINER}
docker exec -i "$container" cqlsh <<'CQL'
CREATE KEYSPACE IF NOT EXISTS heimdall_test WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
DROP TABLE IF EXISTS heimdall_test.orders;
CREATE TABLE heimdall_test.orders (customer_id bigint, id bigint, status text, paid boolean, PRIMARY KEY ((customer_id), id));
INSERT INTO heimdall_test.orders (customer_id,id,status,paid) VALUES (7,1,'paid',true);
INSERT INTO heimdall_test.orders (customer_id,id,status,paid) VALUES (7,2,'pending',false);
INSERT INTO heimdall_test.orders (customer_id,id,status,paid) VALUES (7,4,'shipped',true);
INSERT INTO heimdall_test.orders (customer_id,id,status,paid) VALUES (8,3,'paid',true);
CQL
python3 - <<'PY' | docker exec -i "$container" cqlsh
print("INSERT INTO heimdall_test.orders (customer_id,id,status,paid) VALUES (9,5,'" + "x" * 70000 + "',false);")
PY
