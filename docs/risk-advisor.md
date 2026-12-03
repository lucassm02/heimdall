# Optional risk advisor

The operator can request `GET /v1/console/requests/{id}/risk-advice` from the request drawer. This is an advisory call only. Authentication and request scope are the same as the console request detail. The deterministic policy engine never reads the model response, so the model cannot approve, deny, retry or dispatch a request.

Set `SENTRY_RISK_ADVISOR_URL=http://127.0.0.1:18087/v1/analyze` to enable a local model adapter. The URL must use a loopback host, explicit port and exact path; redirects, proxies, credentials and query strings are rejected. The gateway applies a two-second timeout and an 8 KiB response cap. With no URL the response is `disabled`; on network, HTTP, schema or size failure it is `unavailable` and the deterministic decision remains available.

The adapter receives only this versioned JSON object, assembled from the already classified operation revision:

```json
{
  "contract_version": 1,
  "connector_kind": "postgres",
  "deterministic_level": "low",
  "capacity": "read",
  "scope": "filtered",
  "effect": "read_only_transaction",
  "reason_codes": []
}
```

The gateway sends no host, queue, table, path, operation name, purpose, credential, parameter value, result row, message body or receipt handle. The adapter must return a JSON object with exactly `level` (`low`, `medium`, `high` or `unclassified`), finite `confidence` between zero and one, and up to five lowercase ASCII `reason_codes` of at most 64 characters each. Free-form text and extra fields are refused. The console labels confidence as model-declared and shows the decision captured when the request started.

The local smoke fixture intentionally reports `high` for a deterministic `low` request. The API flags the disagreement, while a denied request remains denied. After the fixture stops, the API returns `unavailable` with the denied decision intact. The fixture rejects any metadata field outside the seven-field contract, giving a direct exposure check. It does not measure the accuracy or calibration of a real model. Operators must evaluate a chosen local model on their own representative metadata before treating its advice as useful; the deterministic risk classification and policy decision remain authoritative.
