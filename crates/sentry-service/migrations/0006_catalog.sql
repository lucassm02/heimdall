ALTER TABLE operation_revisions ADD COLUMN author_id TEXT REFERENCES identities(id);
ALTER TABLE connections ADD COLUMN test_target INTEGER NOT NULL DEFAULT 0 CHECK (test_target IN (0,1));

CREATE TABLE simulation_runs (
    id TEXT PRIMARY KEY,
    operation_id TEXT NOT NULL,
    revision INTEGER NOT NULL,
    test_connection_id TEXT NOT NULL REFERENCES connections(id),
    actor_id TEXT NOT NULL REFERENCES identities(id),
    verdict_json TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (operation_id, revision) REFERENCES operation_revisions(operation_id, revision)
);

CREATE INDEX simulation_revision_idx ON simulation_runs(operation_id, revision, created_at);
CREATE TRIGGER simulation_runs_immutable BEFORE UPDATE ON simulation_runs
BEGIN SELECT RAISE(ABORT, 'simulation record is immutable'); END;
CREATE TRIGGER simulation_runs_no_delete BEFORE DELETE ON simulation_runs
BEGIN SELECT RAISE(ABORT, 'simulation record is immutable'); END;

CREATE TABLE policy_once_uses (
    policy_id TEXT NOT NULL,
    policy_version INTEGER NOT NULL,
    operation_id TEXT NOT NULL,
    revision INTEGER NOT NULL,
    request_id TEXT NOT NULL UNIQUE REFERENCES requests(id),
    PRIMARY KEY (policy_id, policy_version, operation_id, revision),
    FOREIGN KEY (policy_id, policy_version) REFERENCES policies(id, version)
);

CREATE TRIGGER policy_once_uses_immutable BEFORE UPDATE ON policy_once_uses
BEGIN SELECT RAISE(ABORT, 'single-use authorization is immutable'); END;
CREATE TRIGGER policy_once_uses_no_delete BEFORE DELETE ON policy_once_uses
BEGIN SELECT RAISE(ABORT, 'single-use authorization is immutable'); END;
