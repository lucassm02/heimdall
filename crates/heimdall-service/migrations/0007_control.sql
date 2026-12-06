CREATE TABLE dispatch_control (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    suspended INTEGER NOT NULL DEFAULT 0 CHECK (suspended IN (0, 1)),
    generation INTEGER NOT NULL DEFAULT 0,
    changed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    actor_id TEXT REFERENCES identities(id)
);

INSERT INTO dispatch_control(id) VALUES (1);

CREATE INDEX requests_session_created_idx ON requests(session_id, created_at);
CREATE INDEX decisions_fingerprint_idx ON decisions(fingerprint);

CREATE TABLE connection_breakers (
    connection_id TEXT PRIMARY KEY REFERENCES connections(id),
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    open_until_epoch INTEGER NOT NULL DEFAULT 0,
    probe_inflight INTEGER NOT NULL DEFAULT 0 CHECK (probe_inflight IN (0, 1))
);
