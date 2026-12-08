-- +goose Up
-- The pieces of the erasure coding stripes a space holds or is adding, one row
-- for each slot. stripe is the multihash of S, the link of the stripe's
-- record, which is also the digest the stripe's references, intent and
-- encryption parameters are kept under.
--
-- A stripe's rows are written before its puts are concluded, with no
-- location: they mark the digest as a stripe's, so a release of it sends
-- /stripe/remove. provider and url are filled from the /stripe/accept
-- receipt. They are keyed by slot because pieces can share a digest: every
-- piece of a stripe of copies has the same one, and so have the data pieces
-- of a plaintext body of repeated bytes.
CREATE TABLE ingot.stripe_pieces (
    space    text   NOT NULL,
    stripe   bytea  NOT NULL,
    slot     int    NOT NULL,
    digest   bytea  NOT NULL,                 -- the piece's sha256 multihash
    provider text   NOT NULL DEFAULT '',      -- node DID that issued the location commitment
    url      text   NOT NULL DEFAULT '',      -- retrieval URL for the piece
    PRIMARY KEY (space, stripe, slot)
);

-- +goose Down
DROP TABLE ingot.stripe_pieces;
