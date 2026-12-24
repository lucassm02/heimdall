-- Calls of an API, read from its documentation, each with its own permission.
CREATE TABLE api_calls (
    connection_id TEXT NOT NULL REFERENCES connections(id),
    name TEXT NOT NULL,
    call_json TEXT NOT NULL,
    mode TEXT NOT NULL DEFAULT 'ask' CHECK (mode IN ('ask','allow','block')),
    -- Which parameter values run without asking, when mode is 'allow'.
    limits_json TEXT NOT NULL DEFAULT '{}',
    position INTEGER NOT NULL DEFAULT 0,
    uses INTEGER NOT NULL DEFAULT 0,
    last_used_at TEXT,
    PRIMARY KEY (connection_id, name)
);

-- Whether agents may send only the calls above.
ALTER TABLE connections ADD COLUMN calls_only INTEGER NOT NULL DEFAULT 0 CHECK (calls_only IN (0,1));
-- Where the calls were read from.
ALTER TABLE connections ADD COLUMN docs_source TEXT;
-- gRPC: the message descriptors, in base64.
ALTER TABLE connections ADD COLUMN message_schema TEXT;

-- The call a command came from, and its parameters as the agent sent them (encrypted, like the
-- command itself).
ALTER TABLE requests ADD COLUMN call_name TEXT;
ALTER TABLE requests ADD COLUMN protected_call BLOB;

DROP TRIGGER requests_immutable;
CREATE TRIGGER requests_immutable BEFORE UPDATE OF
    session_id, connection_id, operation_id, revision, idempotency_key,
    payload_hash, protected_payload, purpose, deadline_epoch, idempotency_hash,
    agent_risk, agent_risk_reason, source, pattern_id, call_name, protected_call
ON requests BEGIN SELECT RAISE(ABORT, 'request is immutable'); END;
