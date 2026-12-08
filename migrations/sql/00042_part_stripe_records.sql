-- +goose Up
-- The encoded record of each stripe of a part stored as erasure coding
-- stripes, each once. A part's stripes are concluded when it is uploaded, and
-- their records are written as catalog blocks only by the Complete that
-- commits the object, so the part carries them until then. NULL for a part
-- stored as blobs.
ALTER TABLE ingot.multipart_parts ADD COLUMN stripe_records bytea[];

-- +goose Down
ALTER TABLE ingot.multipart_parts DROP COLUMN stripe_records;
