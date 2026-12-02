-- +goose Up
-- The egress flushes already added to ingot.egress_usage, by the ID each
-- instance gives a flush. A flush whose write fails at the instance may still
-- have committed: a lost reply, or a commit cancelled while it waited for a
-- synchronous standby, which PostgreSQL keeps committed locally. The instance
-- retries the flush under the same ID, and the add records the ID in the same
-- statement as the counts, so the retry finds it here and adds nothing.
--
-- A row only has to outlive the retries of its flush, which an instance
-- repeats every few seconds until one succeeds. The usage reporter deletes the
-- rows older than the retention of acknowledged counts.
CREATE TABLE ingot.egress_flushes (
    id       uuid        PRIMARY KEY,
    added_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX egress_flushes_added_at_idx ON ingot.egress_flushes (added_at);

-- +goose Down
DROP TABLE ingot.egress_flushes;
