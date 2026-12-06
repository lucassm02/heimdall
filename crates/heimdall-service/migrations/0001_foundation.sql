CREATE TABLE schema_migrations (
    version INTEGER PRIMARY KEY,
    applied_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE identities (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('agent', 'operator')),
    display_name TEXT NOT NULL,
    revoked_at TEXT
);

CREATE TABLE identity_roles (
    identity_id TEXT NOT NULL REFERENCES identities(id),
    role TEXT NOT NULL CHECK (role IN ('execute', 'approve', 'administer')),
    PRIMARY KEY (identity_id, role)
);

CREATE TABLE secret_refs (
    id TEXT PRIMARY KEY,
    encrypted_value BLOB NOT NULL,
    key_version INTEGER NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    revoked_at TEXT
);

CREATE TABLE connections (
    id TEXT PRIMARY KEY,
    owner_identity_id TEXT NOT NULL REFERENCES identities(id),
    kind TEXT NOT NULL,
    endpoint TEXT NOT NULL,
    scope_json TEXT NOT NULL,
    secret_ref_id TEXT REFERENCES secret_refs(id),
    revoked_at TEXT
);

CREATE TABLE connection_grants (
    connection_id TEXT NOT NULL REFERENCES connections(id),
    identity_id TEXT NOT NULL REFERENCES identities(id),
    role TEXT NOT NULL CHECK (role IN ('execute', 'approve', 'administer')),
    PRIMARY KEY (connection_id, identity_id, role)
);

CREATE TABLE sessions (
    id TEXT PRIMARY KEY,
    agent_id TEXT NOT NULL REFERENCES identities(id),
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    expires_at TEXT NOT NULL,
    revoked_at TEXT
);

CREATE TABLE operations (
    id TEXT PRIMARY KEY,
    connection_id TEXT NOT NULL REFERENCES connections(id),
    name TEXT NOT NULL,
    current_revision INTEGER NOT NULL DEFAULT 1
);

CREATE TABLE operation_revisions (
    operation_id TEXT NOT NULL REFERENCES operations(id),
    revision INTEGER NOT NULL,
    definition_json TEXT NOT NULL,
    definition_hash TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (operation_id, revision)
);

CREATE TABLE policies (
    id TEXT NOT NULL,
    version INTEGER NOT NULL,
    connection_id TEXT NOT NULL REFERENCES connections(id),
    rules_json TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (id, version)
);

CREATE TABLE requests (
    id TEXT PRIMARY KEY,
    correlation_id TEXT NOT NULL UNIQUE,
    session_id TEXT NOT NULL REFERENCES sessions(id),
    connection_id TEXT NOT NULL REFERENCES connections(id),
    operation_id TEXT NOT NULL,
    revision INTEGER NOT NULL,
    idempotency_key TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    protected_payload BLOB NOT NULL,
    purpose TEXT NOT NULL,
    state TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (session_id, idempotency_key),
    FOREIGN KEY (operation_id, revision) REFERENCES operation_revisions(operation_id, revision)
);

CREATE TABLE decisions (
    id TEXT PRIMARY KEY,
    request_id TEXT NOT NULL REFERENCES requests(id),
    policy_id TEXT NOT NULL,
    policy_version INTEGER NOT NULL,
    actor_id TEXT REFERENCES identities(id),
    decision TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    consumed_at TEXT,
    FOREIGN KEY (policy_id, policy_version) REFERENCES policies(id, version)
);

CREATE TABLE jobs (
    id TEXT PRIMARY KEY,
    request_id TEXT NOT NULL UNIQUE REFERENCES requests(id),
    state TEXT NOT NULL,
    available_at TEXT NOT NULL,
    attempt_id TEXT,
    lease_until TEXT
);

CREATE TABLE attempts (
    id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL REFERENCES jobs(id),
    worker_id TEXT NOT NULL,
    started_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    finished_at TEXT,
    outcome TEXT
);

CREATE TABLE audit_events (
    id TEXT PRIMARY KEY,
    correlation_id TEXT NOT NULL,
    actor_id TEXT REFERENCES identities(id),
    kind TEXT NOT NULL,
    occurred_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    details_json TEXT NOT NULL
);

CREATE INDEX audit_events_correlation_idx ON audit_events(correlation_id, occurred_at);
CREATE INDEX jobs_ready_idx ON jobs(state, available_at);
