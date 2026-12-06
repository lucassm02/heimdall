#!/usr/bin/env bash
set -euo pipefail

container=${HEIMDALL_TEST_MONGO_CONTAINER:?HEIMDALL_TEST_MONGO_CONTAINER is required}
docker exec "$container" mongosh --quiet --username root --password HeimdallMongoRoot2026 --authenticationDatabase admin --eval '
const db = db.getSiblingDB("heimdall_test");
db.orders.drop();
db.orders.insertMany([
  {id:1,customer_id:7,status:"open",paid:false},
  {id:2,customer_id:7,status:"paid",paid:true},
  {id:3,customer_id:8,status:"open",paid:false}
]);
db.wide_orders.drop();
db.wide_orders.insertOne({status:"x".repeat(100000)});
if (db.getUser("heimdall_reader")) db.dropUser("heimdall_reader");
db.createUser({user:"heimdall_reader",pwd:"HeimdallMongoReader2026",roles:[{role:"read",db:"heimdall_test"}]});
' >/dev/null
echo 'MongoDB conformance fixture ready'
