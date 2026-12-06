#!/usr/bin/env bash
set -euo pipefail

python3 - <<'PY'
import datetime
import json
import os
import time
import urllib.error
import urllib.request

port = int(os.environ['HEIMDALL_TEST_DYNAMODB_PORT'])
endpoint = f'http://127.0.0.1:{port}/'

def call(action, payload):
    timestamp = datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    date = timestamp[:8]
    headers = {
        'Content-Type': 'application/x-amz-json-1.0',
        'X-Amz-Target': 'DynamoDB_20120810.' + action,
        'X-Amz-Date': timestamp,
        'Authorization': (
            'AWS4-HMAC-SHA256 Credential=local/' + date +
            '/us-east-1/dynamodb/aws4_request, '
            'SignedHeaders=content-type;host;x-amz-date;x-amz-target, '
            'Signature=' + '0' * 64
        ),
    }
    request = urllib.request.Request(endpoint, json.dumps(payload).encode(), headers)
    with urllib.request.urlopen(request, timeout=5) as response:
        return json.load(response)

if 'orders' in call('ListTables', {})['TableNames']:
    call('DeleteTable', {'TableName': 'orders'})
    for _ in range(50):
        if 'orders' not in call('ListTables', {})['TableNames']:
            break
        time.sleep(0.1)

call('CreateTable', {
    'TableName': 'orders',
    'AttributeDefinitions': [
        {'AttributeName': 'customer_id', 'AttributeType': 'N'},
        {'AttributeName': 'id', 'AttributeType': 'N'},
    ],
    'KeySchema': [
        {'AttributeName': 'customer_id', 'KeyType': 'HASH'},
        {'AttributeName': 'id', 'KeyType': 'RANGE'},
    ],
    'BillingMode': 'PAY_PER_REQUEST',
})
for _ in range(50):
    if call('DescribeTable', {'TableName': 'orders'})['Table']['TableStatus'] == 'ACTIVE':
        break
    time.sleep(0.1)

for customer, ident, status, paid in [
    (7, 1, 'paid', True),
    (7, 2, 'pending', False),
    (7, 4, 'shipped', True),
    (8, 3, 'paid', True),
    (9, 5, 'x' * 70000, False),
]:
    call('PutItem', {
        'TableName': 'orders',
        'Item': {
            'customer_id': {'N': str(customer)},
            'id': {'N': str(ident)},
            'status': {'S': status},
            'paid': {'BOOL': paid},
        },
    })
print('DynamoDB Local fixture ready')
PY
