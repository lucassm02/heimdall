#!/usr/bin/env bash
set -euo pipefail

container=${SENTRY_TEST_MONGO_CONTAINER:?SENTRY_TEST_MONGO_CONTAINER is required}
docker exec "$container" mongosh --quiet --username root --password SentryMongoRoot2026 --authenticationDatabase admin --eval '
const db = db.getSiblingDB("sentry_test");
db.orders.drop();
db.orders.insertMany([
  {id:1,customer_id:7,status:"open",paid:false},
  {id:2,customer_id:7,status:"paid",paid:true},
  {id:3,customer_id:8,status:"open",paid:false}
]);
db.wide_orders.drop();
db.wide_orders.insertOne({status:"x".repeat(100000)});
if (db.getUser("sentry_reader")) db.dropUser("sentry_reader");
db.createUser({user:"sentry_reader",pwd:"SentryMongoReader2026",roles:[{role:"read",db:"sentry_test"}]});
' >/dev/null
echo 'MongoDB conformance fixture ready'
