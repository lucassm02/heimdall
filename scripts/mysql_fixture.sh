#!/usr/bin/env bash
set -euo pipefail

mysql_container=${SENTRY_TEST_MYSQL_CONTAINER:-sentry-mysql-test}
mariadb_container=${SENTRY_TEST_MARIADB_CONTAINER:-sentry-mariadb-test}

for target in "$mysql_container" "$mariadb_container"; do
  if [[ "$target" == "$mysql_container" ]]; then
    client=mysql
  else
    client=mariadb
  fi
  docker exec -i "$target" "$client" -uroot -psentry_root_test sentry_test <<'SQL'
CREATE TABLE IF NOT EXISTS orders (
  id BIGINT PRIMARY KEY,
  customer_id BIGINT NOT NULL,
  status VARCHAR(32) NOT NULL,
  paid TINYINT(1) NOT NULL
) ENGINE=InnoDB;
DELETE FROM orders;
INSERT INTO orders(id, customer_id, status, paid) VALUES
  (1, 7, 'paid', 1),
  (2, 7, 'pending', 0),
  (3, 8, 'other', 0);
CREATE TABLE IF NOT EXISTS wide_orders (payload LONGTEXT NOT NULL) ENGINE=InnoDB;
DELETE FROM wide_orders;
INSERT INTO wide_orders(payload) VALUES (REPEAT('x', 70000));
CREATE OR REPLACE VIEW slow_orders AS SELECT SLEEP(2) AS id;
CREATE USER IF NOT EXISTS 'sentry_reader'@'%' IDENTIFIED BY 'SentryReader2026!';
GRANT SELECT ON sentry_test.* TO 'sentry_reader'@'%';
SQL
done
