package s3frontend

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"

	"github.com/fil-forge/libforge/erasure"
	"github.com/fil-forge/ucantone/did"
	"github.com/filecoin-project/go-fee/aesstream"
	"github.com/multiformats/go-multihash"
	"go.uber.org/zap"

	msbucket "github.com/fil-forge/ingot/bucket"
)

// checkedStripeRange is a stripe's decrypted range that, when a chunk fails
// authentication, looks for the pieces that sent wrong bytes and reads on
// around them from the byte it reached. Ranges of pieces are not checked
// against anything but the chunks' tags.
// shortcut: a stripe stored as received has no tags, so wrong bytes from a
// piece are served as sent; hash its pieces too if plaintext buckets are
// offered on striped regions.
type checkedStripeRange struct {
	o        *decryptingOpener
	ctx      context.Context
	space    did.DID
	ref      msbucket.BlobRef
	pos, end int64
	cur      io.ReadCloser
	err      error
}

func (r *checkedStripeRange) Read(p []byte) (int, error) {
	for r.err == nil {
		n, err := r.cur.Read(p)
		r.pos += int64(n)
		if !errors.Is(err, aesstream.ErrCorrupted) {
			return n, err
		}
		if n > 0 {
			return n, nil
		}
		_ = r.cur.Close()
		r.cur = nil
		found, ferr := r.o.findWrongPieces(r.ctx, r.space, r.ref, r.pos)
		switch {
		case ferr != nil:
			r.err = ferr
		case !found:
			r.err = err
		default:
			r.cur, r.err = r.o.decrypt(r.ctx, r.space, r.ref, r.pos, r.end, r.o.stripes.wrong[string(r.ref.Digest)])
		}
	}
	return 0, r.err
}

func (r *checkedStripeRange) Close() error {
	if r.cur == nil {
		return nil
	}
	return r.cur.Close()
}

// findWrongPieces marks the pieces of a coded stripe that sent wrong bytes
// for the chunk holding plaintext byte pos, and reports whether it found
// any. It decrypts the chunk again with each piece left out in turn, and
// when none of those decrypts, checks every whole piece against its digest.
func (o *decryptingOpener) findWrongPieces(ctx context.Context, space did.DID, ref msbucket.BlobRef, pos int64) (bool, error) {
	rec, err := o.stripes.get(ctx, ref.Digest)
	if err != nil {
		return false, err
	}
	rs := rec.ReedSolomon
	if rs == nil {
		// The copy read is the one at the location offset: read on from the
		// next while one is left.
		if recs := o.stripes; recs.wrongCopies[string(ref.Digest)]+1 < int(rec.Copies.Copies) {
			if recs.wrongCopies == nil {
				recs.wrongCopies = map[string]int{}
			}
			recs.wrongCopies[string(ref.Digest)]++
			if recs.logger != nil {
				recs.logger.Warn("stripe copy sent wrong bytes; reading the next", zap.Stringer("stripe", msbucket.StripeLink(ref.Digest)))
			}
			return true, nil
		}
		return false, fmt.Errorf("%w: every copy of stripe %s sent wrong bytes", errStripeUnreadable, msbucket.StripeLink(ref.Digest))
	}
	layout, err := erasure.NewLayout(rs.Size, rs.K, uint64(len(rs.Pieces))-rs.K, rs.CellSize)
	if err != nil {
		return false, err
	}
	wrong := maps.Clone(o.stripes.wrong[string(ref.Digest)])
	if wrong == nil {
		wrong = map[int]bool{}
	}
	for slot := range rs.Pieces {
		if wrong[slot] || len(rs.Pieces)-len(wrong)-1 < int(rs.K) {
			continue
		}
		excluded := maps.Clone(wrong)
		excluded[slot] = true
		if o.decrypts(ctx, space, ref, pos, excluded) {
			o.stripes.markWrong(ref.Digest, slot)
			return true, nil
		}
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
	}
	found := false
	for slot, piece := range rs.Pieces {
		if !wrong[slot] && !o.pieceMatches(ctx, space, piece, int64(layout.PieceSize(slot))) {
			o.stripes.markWrong(ref.Digest, slot)
			found = true
		}
	}
	return found, ctx.Err()
}

// decrypts reports whether the chunk holding plaintext byte pos decrypts
// with the pieces in the slots excluded left out.
func (o *decryptingOpener) decrypts(ctx context.Context, space did.DID, ref msbucket.BlobRef, pos int64, excluded map[int]bool) bool {
	rc, err := o.decrypt(ctx, space, ref, pos, pos, excluded)
	if err != nil {
		return false
	}
	defer rc.Close()
	_, err = io.Copy(io.Discard, rc)
	return err == nil
}

// pieceMatches reports whether the whole piece, size bytes, hashes to its
// digest. A piece that cannot be read, or stalls, does not: it is left out
// as a wrong one is.
func (o *decryptingOpener) pieceMatches(ctx context.Context, space did.DID, piece multihash.Multihash, size int64) bool {
	dec, err := multihash.Decode(piece)
	if err != nil {
		return false
	}
	rc, err := openGuarded(ctx, o.read, space, piece, 0, size-1, 0)
	if err != nil {
		return false
	}
	defer rc.Close()
	// One byte past the size is enough to tell a node that sends more.
	lr := &io.LimitedReader{R: rc, N: size + 1}
	sum, err := multihash.SumStream(lr, dec.Code, -1)
	return err == nil && lr.N == 1 && bytes.Equal(sum, piece)
}
