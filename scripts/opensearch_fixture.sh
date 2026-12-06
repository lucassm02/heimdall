#!/usr/bin/env bash
set -euo pipefail

export HEIMDALL_TEST_ELASTICSEARCH_PORT=${HEIMDALL_TEST_OPENSEARCH_PORT:?set HEIMDALL_TEST_OPENSEARCH_PORT}
bash scripts/elasticsearch_fixture.sh
echo 'OpenSearch conformance fixture ready'
