-- +goose Up
-- index_size records the byte length of the shipped sharded-dag-index blob,
-- written with index_digest when the segment ships. In a region that codes,
-- the index is stored as a stripe of copies, and DeleteBucket names that
-- stripe by the blob's digest and size. NULL means the segment shipped no
-- index, or shipped before the column existed, when the index was stored as
-- a plain blob.
ALTER TABLE ingot.segments ADD COLUMN index_size bigint;

-- +goose Down
ALTER TABLE ingot.segments DROP COLUMN index_size;
