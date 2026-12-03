# MinIO connector sheet

Version under test: Sentry workspace `0.1.0`, AWS SDK for Rust `aws-sdk-s3` `1.152.0`, and MinIO community `RELEASE.2025-09-07T16-13-09Z` from its [official release](https://github.com/minio/minio/releases/tag/RELEASE.2025-09-07T16-13-09Z).

| Capability | Supported subset |
| --- | --- |
| Destination | Explicit loopback host and port, region, and path-style S3 API |
| Authentication | MinIO access key ID in connection metadata; secret key encrypted in the vault; SigV4 |
| Operation | Approved `GetObject` for one literal bucket and key; no caller-selected path |
| Result | One UTF-8 row with `content`, `key`, and `size_bytes`, inspected before delivery |
| Bounds | At most 64 KiB of object data, lower operation byte cap, 30-second timeout, shared 64 KiB batch limit |
| Retry and cancellation | SDK retries disabled; local cancellation of the stream only |
| Consistency | Service-defined single-object read; no cross-object snapshot |

The `minio` kind has its own connection, policy and audit scope but uses the same bounded AWS SDK transport as `s3`. The direct test covers a synthetic object, masking, size refusal and cancellation. The API smoke runs the full grant, policy, execution, paging and revocation path for `minio`. Listing, writes, deletes, binary objects, TLS and remote endpoints are outside this subset. The connection probe requires `ListBuckets` permission.
