-- The agent's own risk assessment of a free-form command, shown to the operator.
ALTER TABLE requests ADD COLUMN agent_risk TEXT CHECK (agent_risk IS NULL OR agent_risk IN ('low','moderate','high'));
ALTER TABLE requests ADD COLUMN agent_risk_reason TEXT;

DROP TRIGGER requests_immutable;
CREATE TRIGGER requests_immutable BEFORE UPDATE OF
    session_id, connection_id, operation_id, revision, idempotency_key,
    payload_hash, protected_payload, purpose, deadline_epoch, idempotency_hash,
    agent_risk, agent_risk_reason
ON requests BEGIN SELECT RAISE(ABORT, 'request is immutable'); END;
