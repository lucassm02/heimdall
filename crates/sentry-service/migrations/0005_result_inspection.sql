CREATE TABLE result_batches (
    result_id TEXT NOT NULL REFERENCES requests(id),
    attempt_id TEXT NOT NULL REFERENCES attempts(id),
    sequence INTEGER NOT NULL,
    encrypted_rows BLOB NOT NULL,
    row_count INTEGER NOT NULL,
    byte_count INTEGER NOT NULL,
    PRIMARY KEY (result_id, attempt_id, sequence)
);
CREATE INDEX result_batches_attempt_idx ON result_batches(attempt_id, sequence);

ALTER TABLE attempts ADD COLUMN safe_batches INTEGER NOT NULL DEFAULT 0;
ALTER TABLE attempts ADD COLUMN safe_rows INTEGER NOT NULL DEFAULT 0;
ALTER TABLE attempts ADD COLUMN safe_bytes INTEGER NOT NULL DEFAULT 0;
