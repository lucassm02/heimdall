ALTER TABLE requests ADD COLUMN deadline_epoch INTEGER NOT NULL DEFAULT 0;
ALTER TABLE requests ADD COLUMN idempotency_hash TEXT NOT NULL DEFAULT '';
ALTER TABLE decisions ADD COLUMN fingerprint TEXT NOT NULL DEFAULT '';
ALTER TABLE decisions ADD COLUMN valid_until_epoch INTEGER NOT NULL DEFAULT 0;

ALTER TABLE audit_events ADD COLUMN policy_version INTEGER;
ALTER TABLE audit_events ADD COLUMN decision TEXT;
ALTER TABLE audit_events ADD COLUMN duration_ms INTEGER;
ALTER TABLE audit_events ADD COLUMN volume_bytes INTEGER NOT NULL DEFAULT 0;
ALTER TABLE audit_events ADD COLUMN outcome TEXT;

INSERT INTO policies(id, version, connection_id, rules_json)
SELECT 'default:' || id, 1, id, '{"rules":[]}' FROM connections;

CREATE TRIGGER requests_immutable BEFORE UPDATE OF
    session_id, connection_id, operation_id, revision, idempotency_key,
    payload_hash, protected_payload, purpose, deadline_epoch, idempotency_hash
ON requests BEGIN SELECT RAISE(ABORT, 'request is immutable'); END;
CREATE TRIGGER requests_no_delete BEFORE DELETE ON requests
BEGIN SELECT RAISE(ABORT, 'request is immutable'); END;

CREATE TRIGGER operation_revisions_immutable BEFORE UPDATE ON operation_revisions
BEGIN SELECT RAISE(ABORT, 'operation revision is immutable'); END;
CREATE TRIGGER operation_revisions_no_delete BEFORE DELETE ON operation_revisions
BEGIN SELECT RAISE(ABORT, 'operation revision is immutable'); END;
CREATE TRIGGER policies_immutable BEFORE UPDATE ON policies
BEGIN SELECT RAISE(ABORT, 'policy version is immutable'); END;
CREATE TRIGGER policies_no_delete BEFORE DELETE ON policies
BEGIN SELECT RAISE(ABORT, 'policy version is immutable'); END;
CREATE TRIGGER audit_events_immutable BEFORE UPDATE ON audit_events
BEGIN SELECT RAISE(ABORT, 'audit is append only'); END;
CREATE TRIGGER audit_events_no_delete BEFORE DELETE ON audit_events
BEGIN SELECT RAISE(ABORT, 'audit is append only'); END;
