-- Connections are open to every token with the execute (or approve) role unless restricted;
-- a restricted connection keeps the per-identity grants of earlier versions.
ALTER TABLE connections ADD COLUMN restricted INTEGER NOT NULL DEFAULT 0 CHECK (restricted IN (0, 1));
ALTER TABLE connections ADD COLUMN tags_json TEXT NOT NULL DEFAULT '[]';
-- Connections created before this version relied on grants; keep them restricted.
UPDATE connections SET restricted = 1;

-- Named secrets of one connection. Agents may list the names and reference them in
-- request parameters as {"$var": "NAME"}; only the worker job ever receives the value.
CREATE TABLE connection_variables (
    connection_id TEXT NOT NULL REFERENCES connections(id),
    name TEXT NOT NULL,
    secret_ref_id TEXT NOT NULL REFERENCES secret_refs(id),
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (connection_id, name)
);

-- The console signs in its single local user with a password (Argon2id hash). A login
-- issues a short-lived token for the operator identity that set the password.
CREATE TABLE console_password (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    identity_id TEXT NOT NULL REFERENCES identities(id),
    password_hash TEXT NOT NULL,
    changed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
