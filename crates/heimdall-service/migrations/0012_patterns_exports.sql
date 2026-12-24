-- Operator's text for agents, and whether the fixed structure lookups run without asking.
ALTER TABLE connections ADD COLUMN notes TEXT NOT NULL DEFAULT '';
ALTER TABLE connections ADD COLUMN structure_allowed INTEGER NOT NULL DEFAULT 0 CHECK (structure_allowed IN (0,1));

-- What the operator told the agent along with the decision.
ALTER TABLE decisions ADD COLUMN comment TEXT;

-- Why a run did not complete, in words for the agent, and how long it took.
ALTER TABLE attempts ADD COLUMN failure TEXT;
ALTER TABLE attempts ADD COLUMN dispatched_ms INTEGER;
ALTER TABLE attempts ADD COLUMN duration_ms INTEGER;

-- 'structure': the command was written by Heimdall's structure lookup.
ALTER TABLE requests ADD COLUMN source TEXT;
-- The approved pattern that let the request run without asking.
ALTER TABLE requests ADD COLUMN pattern_id TEXT;

DROP TRIGGER requests_immutable;
CREATE TRIGGER requests_immutable BEFORE UPDATE OF
    session_id, connection_id, operation_id, revision, idempotency_key,
    payload_hash, protected_payload, purpose, deadline_epoch, idempotency_hash,
    agent_risk, agent_risk_reason, source, pattern_id
ON requests BEGIN SELECT RAISE(ABORT, 'request is immutable'); END;

-- Families of commands an agent asked to run without approval each time. Valid only for the
-- agent that asked, on one connection.
CREATE TABLE command_patterns (
    id TEXT PRIMARY KEY,
    connection_id TEXT NOT NULL REFERENCES connections(id),
    agent_id TEXT NOT NULL REFERENCES identities(id),
    pattern_hash TEXT NOT NULL,
    pattern_json TEXT NOT NULL,
    examples_json TEXT NOT NULL,
    reason TEXT NOT NULL,
    agent_risk TEXT NOT NULL CHECK (agent_risk IN ('low','moderate','high')),
    agent_risk_reason TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending','active','denied','revoked')),
    comment TEXT,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    decided_at TEXT,
    decided_by TEXT REFERENCES identities(id),
    expires_epoch INTEGER,
    uses INTEGER NOT NULL DEFAULT 0,
    last_used_at TEXT
);
CREATE INDEX command_patterns_lookup ON command_patterns(connection_id, agent_id, state);
-- An approved pattern cannot turn into another one.
CREATE TRIGGER command_patterns_immutable BEFORE UPDATE OF
    connection_id, agent_id, pattern_hash, pattern_json, examples_json, reason, agent_risk, agent_risk_reason
ON command_patterns BEGIN SELECT RAISE(ABORT, 'pattern is immutable'); END;

-- Result files written for agents, and when each one has to go.
CREATE TABLE result_exports (
    id TEXT PRIMARY KEY,
    request_id TEXT NOT NULL REFERENCES requests(id),
    connection_id TEXT NOT NULL REFERENCES connections(id),
    agent_id TEXT NOT NULL REFERENCES identities(id),
    file_name TEXT NOT NULL,
    row_count INTEGER NOT NULL,
    byte_count INTEGER NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    expires_epoch INTEGER NOT NULL,
    removed_at TEXT,
    removed_reason TEXT
);
CREATE INDEX result_exports_live ON result_exports(removed_at, expires_epoch);
