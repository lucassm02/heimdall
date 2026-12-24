# SFTP connector sheet

Version under test: Heimdall workspace `0.1.0`, `ssh2` crate `0.9.7` with vendored OpenSSL, and OpenSSH `10.2p1` on the local fixture.

| Capability | Supported subset |
| --- | --- |
| Destination | Host name or IP and port; pinned SHA-256 server host key, in hex or as OpenSSH shows it (`SHA256:…`). The console can read it from the server for the operator to compare |
| Authentication | RSA PEM private key encrypted in the vault; one declared SSH username |
| Operation | Approved read of one literal relative file path under a declared remote root |
| Result | One UTF-8 row with `content`, `path` and `size_bytes`, inspected before delivery |
| Bounds | At most 64 KiB of file data, lower per-operation byte cap, 30-second timeout and shared 64 KiB batch limit |
| Retry | Read-only; a failed read may be submitted again as a new authorized request |
| Cancellation | Local cancellation only; the remote SSH server does not confirm interruption |
| Consistency | A single file is read without a snapshot or version pin |

The template rejects absolute paths, empty segments, `.` and `..` segments, backslashes and controls. The connector resolves the remote root and file before opening, and rejects a resolved file outside the root. A remote actor able to replace a symlink between resolution and opening can still change the target; operators should use a dedicated, restricted SFTP account and directory. Binary files, writes, deletes, listings, password authentication, remote endpoints, alternate key formats and host-key rotation are outside this subset.

Run `bash scripts/sftp_fixture.sh`, source the generated `.heimdall-toolchain/sftp-fixture/metadata.env`, and start `sshd -D -e -f .heimdall-toolchain/sftp-fixture/sshd_config` to reproduce the local fixture. The direct ignored test covers host-key pinning, invalid credentials, content masking, byte-limit refusal, symlink escape and pre-start cancellation. The gateway smoke covers connection probing, unsafe-template rejection, grants and policy, worker execution, inspected paging and revocation. The dedicated `sftp` CI job repeats these scenarios on OpenSSH.
