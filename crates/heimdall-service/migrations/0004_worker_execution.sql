ALTER TABLE jobs ADD COLUMN cancel_requested_at TEXT;
ALTER TABLE jobs ADD COLUMN final_reason TEXT;
ALTER TABLE attempts ADD COLUMN lease_until_epoch INTEGER NOT NULL DEFAULT 0;
ALTER TABLE attempts ADD COLUMN dispatched_at TEXT;

CREATE TABLE result_payloads (
    result_id TEXT PRIMARY KEY REFERENCES result_metadata(id),
    encrypted_rows BLOB NOT NULL,
    row_count INTEGER NOT NULL,
    byte_count INTEGER NOT NULL
);

CREATE INDEX jobs_lease_idx ON jobs(state, lease_until);
