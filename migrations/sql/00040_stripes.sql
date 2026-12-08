-- +goose Up
-- The pieces of the erasure coding stripes a space holds or is adding, one row
-- for each slot. stripe is the multihash of S, the link of the stripe's
-- record, which is also the digest the stripe's references, intent and
-- encryption parameters are kept under.
--
-- A stripe's rows are written with its intent before its puts are concluded,
-- with no location, and its release deletes them once the upload service has
-- removed the stripe. provider and url are filled from the /stripe/accept
-- receipt. They are keyed by slot because pieces can share a digest: every
-- piece of a stripe of copies has the same one, and so have the data pieces
-- of a plaintext body of repeated bytes.
--
-- size, add_task, accept_task and put_invocation are a parked piece's put
-- state: what concluding the stripe needs of the piece, kept while the stripe
-- of a multipart part waits for its accept. They are NULL otherwise, and are
-- cleared when the stripe is accepted, or when the upload service does not
-- accept it. put_invocation is the sealed /http/put invocation, whose
-- metadata carries derived signer keys: it is sensitive, as a blob park's is
-- (ingot.blob_parks).
CREATE TABLE ingot.stripe_pieces (
    space          text   NOT NULL,
    stripe         bytea  NOT NULL,
    slot           int    NOT NULL,
    digest         bytea  NOT NULL,                 -- the piece's sha256 multihash
    provider       text   NOT NULL DEFAULT '',      -- node DID that issued the location commitment
    url            text   NOT NULL DEFAULT '',      -- retrieval URL for the piece
    size           bigint,                          -- the piece's byte count
    add_task       bytea,                           -- /stripe/add task CID
    accept_task    bytea,                           -- /stripe/accept task CID
    put_invocation bytea,                           -- sealed /http/put invocation (sensitive)
    PRIMARY KEY (space, stripe, slot)
);

-- A read finds a stripe's piece by the piece's own digest.
CREATE INDEX stripe_pieces_digest_idx ON ingot.stripe_pieces (space, digest);

-- The encoded record of each stripe of a part stored as erasure coding
-- stripes, each once. The records are written as catalog blocks only by the
-- Complete that commits the object, so the part carries them until then.
-- A part with records names stripes in blob_digests, so its accepts and its
-- releases are queue-space-stripe tasks. NULL for a part stored as blobs.
ALTER TABLE ingot.multipart_parts ADD COLUMN stripe_records bytea[];

-- The stripes a catalog segment's CAR and its index blob are stored as, each
-- the multihash of S as in stripe_pieces.stripe. A ship writes both before it
-- sends anything, so that DeleteBucket can remove what an interrupted ship
-- stored. NULL for a segment whose ship stores blobs.
ALTER TABLE ingot.segments ADD COLUMN car_stripe bytea;
ALTER TABLE ingot.segments ADD COLUMN index_stripe bytea;

-- +goose Down
ALTER TABLE ingot.segments DROP COLUMN index_stripe;
ALTER TABLE ingot.segments DROP COLUMN car_stripe;
ALTER TABLE ingot.multipart_parts DROP COLUMN stripe_records;
DROP TABLE ingot.stripe_pieces;
