-- +goose Up
-- A read finds a stripe's piece by the piece's own digest.
CREATE INDEX stripe_pieces_digest_idx ON ingot.stripe_pieces (space, digest);

-- +goose Down
DROP INDEX ingot.stripe_pieces_digest_idx;
