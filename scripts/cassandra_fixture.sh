#!/usr/bin/env bash
set -euo pipefail

container=${SENTRY_TEST_CASSANDRA_CONTAINER:?set SENTRY_TEST_CASSANDRA_CONTAINER}
docker exec -i "$container" cqlsh <<'CQL'
CREATE KEYSPACE IF NOT EXISTS sentry_test WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
DROP TABLE IF EXISTS sentry_test.orders;
CREATE TABLE sentry_test.orders (customer_id bigint, id bigint, status text, paid boolean, PRIMARY KEY ((customer_id), id));
INSERT INTO sentry_test.orders (customer_id,id,status,paid) VALUES (7,1,'paid',true);
INSERT INTO sentry_test.orders (customer_id,id,status,paid) VALUES (7,2,'pending',false);
INSERT INTO sentry_test.orders (customer_id,id,status,paid) VALUES (7,4,'shipped',true);
INSERT INTO sentry_test.orders (customer_id,id,status,paid) VALUES (8,3,'paid',true);
CQL
python3 - <<'PY' | docker exec -i "$container" cqlsh
print("INSERT INTO sentry_test.orders (customer_id,id,status,paid) VALUES (9,5,'" + "x" * 70000 + "',false);")
PY
