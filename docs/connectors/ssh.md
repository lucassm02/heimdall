# SSH connector sheet

| Capability | Supported subset |
| --- | --- |
| Destination | Host name or IP and port; pinned SHA-256 host key, checked before the password or key is sent. `POST /v1/connections/host-key` reads it from the server for the operator to compare |
| Authentication | Password (also through keyboard-interactive) or an unencrypted private key in PEM or OpenSSH format, kept in the vault |
| Command | `{"command": "…", "stdin": "…"}`: one command in the login's shell, without a terminal, each in a new session. `stdin` may be a variable (`{"$var": "NAME"}`), for a program that reads a password |
| Result | First row with `exit_code` (or `exit_signal`), `stdout` and `stderr`; longer output goes on in the next rows, up to 8 MB |
| Cancellation | Heimdall ends, on the server, the processes that inherited the connection (`SSH_CONNECTION` in `/proc`) and confirms once the server reports the end. Not possible without `/proc` or for processes of another user, such as after `sudo`: the request then ends as cancelled locally |
| Deadline | The same stop, and the output so far comes back with a `note` |
| Patterns | Slots take one plain word (letters, digits and `._:+-`), never the program to run |

What a command can do is what the account can do. Prefer an account of its own for agents, without `sudo` or with the few commands it needs. Encrypted private keys, jump hosts, agent forwarding, terminals and port forwarding are not supported.

The ignored test `ssh::tests::real_ssh_runs_stops_and_checks_the_host` runs against the server of `scripts/sftp_fixture.sh`.
