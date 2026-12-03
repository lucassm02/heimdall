CREATE TABLE auth_tokens (
    id TEXT PRIMARY KEY,
    identity_id TEXT NOT NULL REFERENCES identities(id),
    token_hash BLOB NOT NULL UNIQUE,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    expires_at TEXT NOT NULL,
    revoked_at TEXT
);

CREATE INDEX auth_tokens_identity_idx ON auth_tokens(identity_id);

CREATE TABLE vault_metadata (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    key_version INTEGER NOT NULL,
    encrypted_canary BLOB NOT NULL
);

ALTER TABLE connections ADD COLUMN name TEXT NOT NULL DEFAULT '';
ALTER TABLE audit_events ADD COLUMN connection_id TEXT REFERENCES connections(id);
CREATE INDEX audit_events_connection_idx ON audit_events(connection_id, occurred_at);

CREATE TABLE result_metadata (
    id TEXT PRIMARY KEY,
    connection_id TEXT NOT NULL REFERENCES connections(id),
    request_id TEXT REFERENCES requests(id),
    summary_json TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
