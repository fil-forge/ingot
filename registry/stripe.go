package registry

import (
	"context"
	"fmt"

	"github.com/fil-forge/ucantone/did"
	"github.com/multiformats/go-multihash"
)

// StripePiece is one row of ingot.stripe_pieces: the piece in one slot of an
// erasure coding stripe. Provider and URL are empty until the stripe's
// /stripe/accept receipt has located the piece.
type StripePiece struct {
	Slot     int
	Digest   multihash.Multihash
	Provider string
	URL      string
}

// StripeStore reads the pieces of the stripes a space holds. A stripe is
// kept under the multihash of S, the link of its record.
type StripeStore interface {
	// StripePieces returns the pieces of stripe in space, in slot order. A
	// digest that is no stripe's has none, which is not an error.
	StripePieces(ctx context.Context, space did.DID, stripe multihash.Multihash) ([]StripePiece, error)
	// PieceReader locates a piece by its own digest, for a read.
	PieceReader
}

func (r *Postgres) StripePieces(ctx context.Context, space did.DID, stripe multihash.Multihash) ([]StripePiece, error) {
	rows, err := r.pool.Query(ctx,
		`SELECT slot, digest, provider, url FROM ingot.stripe_pieces WHERE space = $1 AND stripe = $2 ORDER BY slot`,
		space, []byte(stripe))
	if err != nil {
		return nil, fmt.Errorf("registry: stripe pieces: %w", err)
	}
	defer rows.Close()
	var out []StripePiece
	for rows.Next() {
		var p StripePiece
		var digest []byte
		if err := rows.Scan(&p.Slot, &digest, &p.Provider, &p.URL); err != nil {
			return nil, fmt.Errorf("registry: scan stripe piece: %w", err)
		}
		p.Digest = digest
		out = append(out, p)
	}
	return out, rows.Err()
}

func (r *Postgres) PieceLocations(ctx context.Context, space did.DID, digest multihash.Multihash) ([]BlobLocation, error) {
	rows, err := r.pool.Query(ctx,
		`SELECT provider, url FROM ingot.stripe_pieces
		  WHERE space = $1 AND digest = $2 AND url <> '' ORDER BY stripe, slot`,
		space, []byte(digest))
	if err != nil {
		return nil, fmt.Errorf("registry: piece locations: %w", err)
	}
	defer rows.Close()
	var out []BlobLocation
	for rows.Next() {
		loc := BlobLocation{Space: space, Digest: digest, Size: pieceSizeUnknown}
		if err := rows.Scan(&loc.Provider, &loc.URL); err != nil {
			return nil, fmt.Errorf("registry: scan piece location: %w", err)
		}
		out = append(out, loc)
	}
	return out, rows.Err()
}

// PutStripePieces records the located pieces of a stripe stored outside a
// task: the copies of a catalog segment or of its index.
func (r *Postgres) PutStripePieces(ctx context.Context, space did.DID, stripe multihash.Multihash, pieces []StripePiece) error {
	st := locatedPieces(space, stripe, pieces)
	if _, err := r.pool.Exec(ctx, st.SQL, st.Args...); err != nil {
		return fmt.Errorf("registry: put stripe pieces: %w", err)
	}
	return nil
}

// InvalidatePieceLocation records that provider no longer holds the pieces of space with
// digest, after the node answered that it does not. A read then tries the
// other locations first and finds none of them on that node.
func (r *Postgres) InvalidatePieceLocation(ctx context.Context, space did.DID, digest multihash.Multihash, provider string) error {
	_, err := r.pool.Exec(ctx,
		`UPDATE ingot.stripe_pieces SET provider = '', url = ''
		  WHERE space = $1 AND digest = $2 AND provider = $3`,
		space, []byte(digest), provider)
	if err != nil {
		return fmt.Errorf("registry: invalidate piece location: %w", err)
	}
	return nil
}

// The writes a queue-space-shard task records about a stripe, for the task to
// commit (Statement).

// StripeStarted is the writes that record a stripe about to be concluded:
// the intent that says it may be on the network, and a row for each piece,
// in slot order, with no location yet. A stripe the space holds already
// keeps its intent and its pieces' locations.
func StripeStarted(in UploadIntent, pieces []multihash.Multihash) []Statement {
	return []Statement{
		{`INSERT INTO ingot.upload_intents (space, digest, size, state, bucket)
		  VALUES ($1, $2, $3, $4, $5)
		  ON CONFLICT (space, digest) DO NOTHING`,
			[]any{in.Space, []byte(in.Digest), in.Size, IntentUploading, nullString(in.Bucket)}},
		{`INSERT INTO ingot.stripe_pieces (space, stripe, slot, digest)
		  SELECT $1, $2, p.slot - 1, p.digest FROM unnest($3::bytea[]) WITH ORDINALITY AS p(digest, slot)
		  ON CONFLICT (space, stripe, slot) DO NOTHING`,
			[]any{in.Space, []byte(in.Digest), digestArray(pieces)}},
	}
}

// StripeAccepted is the writes that record a stripe's acceptance: each
// piece where the receipt locates it, and the intent marked accepted. A
// published intent stays published.
func StripeAccepted(space did.DID, stripe multihash.Multihash, pieces []StripePiece) []Statement {
	return []Statement{
		locatedPieces(space, stripe, pieces),
		{`UPDATE ingot.upload_intents SET state = 'accepted', updated_at = now()
		  WHERE space = $1 AND digest = $2 AND state = 'uploading'`,
			[]any{space, []byte(stripe)}},
	}
}

// locatedPieces is the write that records each piece of stripe where it is
// located.
func locatedPieces(space did.DID, stripe multihash.Multihash, pieces []StripePiece) Statement {
	slots := make([]int32, len(pieces))
	digests := make([][]byte, len(pieces))
	providers := make([]string, len(pieces))
	urls := make([]string, len(pieces))
	for i, p := range pieces {
		slots[i], digests[i], providers[i], urls[i] = int32(p.Slot), p.Digest, p.Provider, p.URL
	}
	return Statement{`INSERT INTO ingot.stripe_pieces (space, stripe, slot, digest, provider, url)
		  SELECT $1, $2, * FROM unnest($3::int[], $4::bytea[], $5::text[], $6::text[])
		  ON CONFLICT (space, stripe, slot) DO UPDATE
		    SET digest = EXCLUDED.digest, provider = EXCLUDED.provider, url = EXCLUDED.url`,
		[]any{space, []byte(stripe), slots, digests, providers, urls}}
}

// ReleasedStripe is the write that forgets a stripe's pieces in space once
// its release has had the upload service remove it.
func ReleasedStripe(space did.DID, stripe multihash.Multihash) Statement {
	return Statement{`DELETE FROM ingot.stripe_pieces WHERE space = $1 AND stripe = $2`, []any{space, []byte(stripe)}}
}
