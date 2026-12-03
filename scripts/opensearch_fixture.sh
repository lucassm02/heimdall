#!/usr/bin/env bash
set -euo pipefail

export SENTRY_TEST_ELASTICSEARCH_PORT=${SENTRY_TEST_OPENSEARCH_PORT:?set SENTRY_TEST_OPENSEARCH_PORT}
bash scripts/elasticsearch_fixture.sh
echo 'OpenSearch conformance fixture ready'
