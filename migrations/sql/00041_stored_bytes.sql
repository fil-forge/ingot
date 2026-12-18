-- +goose Up
-- The gateway counts the bytes its buckets store, as S3 bills them, and
-- reports them to the auth service beside the object counts. The upload
-- service's view of a space cannot give them once a region codes: the pieces
-- of a stripe are not listed in the space, and a blob's size carries the
-- encryption envelope.
--
-- A bucket keeps two totals over its life, as for objects: the bytes it has
-- gained and the bytes it has lost. A version adds its size when it commits
-- and loses it when it is removed for good; a part of a multipart upload
-- adds its size when it is stored and loses it when it is replaced, left out
-- at Complete, or aborted. A bucket that exists already starts both at zero,
-- so its stored bytes are wrong until `ingot usage backfill` adds what it
-- held before.
ALTER TABLE ingot.buckets
    ADD COLUMN bytes_added bigint NOT NULL DEFAULT 0 CHECK (bytes_added >= 0),
    ADD COLUMN bytes_removed bigint NOT NULL DEFAULT 0 CHECK (bytes_removed >= 0);

-- The byte totals ride in each hour's object usage row, copied from the
-- bucket by the same writes, and reported and acknowledged with it. A row is
-- due whenever any of its four totals differs from the one acknowledged.
ALTER TABLE ingot.object_usage
    ADD COLUMN bytes_added bigint NOT NULL DEFAULT 0 CHECK (bytes_added >= 0),
    ADD COLUMN bytes_removed bigint NOT NULL DEFAULT 0 CHECK (bytes_removed >= 0),
    ADD COLUMN bytes_added_reported bigint NOT NULL DEFAULT 0 CHECK (bytes_added_reported >= 0),
    ADD COLUMN bytes_removed_reported bigint NOT NULL DEFAULT 0 CHECK (bytes_removed_reported >= 0),
    DROP CONSTRAINT object_usage_check,
    ADD CONSTRAINT object_usage_due_check CHECK ((dirty_since IS NULL) = (
        added = added_reported AND removed = removed_reported AND
        bytes_added = bytes_added_reported AND bytes_removed = bytes_removed_reported));

DROP INDEX ingot.object_usage_due_idx;
CREATE INDEX object_usage_due_idx ON ingot.object_usage (hour, space)
    WHERE added <> added_reported OR removed <> removed_reported
       OR bytes_added <> bytes_added_reported OR bytes_removed <> bytes_removed_reported;

-- +goose Down
DROP INDEX ingot.object_usage_due_idx;
CREATE INDEX object_usage_due_idx ON ingot.object_usage (hour, space)
    WHERE added <> added_reported OR removed <> removed_reported;
-- A row due only for its bytes is up to date once they are gone. The
-- constraint that counts the bytes goes first, or it refuses the update.
ALTER TABLE ingot.object_usage DROP CONSTRAINT object_usage_due_check;
UPDATE ingot.object_usage SET dirty_since = NULL
 WHERE added = added_reported AND removed = removed_reported;
ALTER TABLE ingot.object_usage
    DROP COLUMN bytes_added,
    DROP COLUMN bytes_removed,
    DROP COLUMN bytes_added_reported,
    DROP COLUMN bytes_removed_reported,
    ADD CONSTRAINT object_usage_check CHECK ((dirty_since IS NULL) = (added = added_reported AND removed = removed_reported));
ALTER TABLE ingot.buckets
    DROP COLUMN bytes_added,
    DROP COLUMN bytes_removed;
