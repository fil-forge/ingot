package s3frontend

import (
	"context"
	"errors"
	"io"
	"maps"

	"github.com/fil-forge/ucantone/did"
	"github.com/filecoin-project/go-fee/aesstream"
	"github.com/multiformats/go-multihash"
	"go.uber.org/zap"

	msbucket "github.com/fil-forge/ingot/bucket"
)

// checkedStripeRange is a stripe's decrypted range that, when a chunk fails
// authentication, looks for the piece or copy that sent wrong bytes, and
// reads on without it from the byte it reached. Ranges of pieces are checked
// against nothing but the chunks' tags; checking whole pieces against their
// digests is repair's job.
// shortcut: a stripe stored as received has no tags, so wrong bytes from a
// piece are served as sent; check ranges of its pieces too (BLAKE3 piece
// digests) if plaintext buckets are offered on striped regions.
type checkedStripeRange struct {
	o        *decryptingOpener
	ctx      context.Context
	space    did.DID
	ref      msbucket.BlobRef
	pos, end int64
	cur      io.ReadCloser
	read     *stripeRead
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
		found, ferr := r.o.findWrongPiece(r.ctx, r.space, r.ref, r.pos, r.read)
		switch {
		case ferr != nil:
			r.err = ferr
		case !found:
			// More than one piece is wrong, or none is and the stripe was
			// stored wrong: either way it needs repair.
			r.read.unreadable = true
			r.o.b.logger.Error("stripe chunk fails authentication with any one piece left out; the stripe needs repair",
				zap.Stringer("space", r.space), zap.Stringer("stripe", msbucket.StripeLink(r.ref.Digest)), zap.Int64("offset", r.pos), zap.Error(err))
			r.err = err
		default:
			r.cur, r.err = r.o.decrypt(r.ctx, r.space, r.ref, r.pos, r.end, nil, r.read)
		}
	}
	return 0, r.err
}

func (r *checkedStripeRange) Close() error {
	r.read.done()
	if r.cur == nil {
		return nil
	}
	return r.cur.Close()
}

// findWrongPiece finds what sent wrong bytes for the chunk holding plaintext
// byte pos, marks it so that the rest of the body is read without it, and
// reports whether it found one. In a stripe of copies it is the copy that was
// being read. In a coded stripe it is the piece whose leaving out makes the
// chunk decrypt, tried for each piece in turn. An error other than a failed
// tag ends the search.
func (o *decryptingOpener) findWrongPiece(ctx context.Context, space did.DID, ref msbucket.BlobRef, pos int64, read *stripeRead) (bool, error) {
	rec, err := o.stripes.get(ctx, ref.Digest)
	if err != nil {
		return false, err
	}
	rs := rec.ReedSolomon
	if rs == nil {
		return o.stripes.markWrong(ctx, ref.Digest, copySlot, rec.Copies.Digest, read), nil
	}
	wrong := o.stripes.wrongSlots(ref.Digest)
	for slot := range rs.Pieces {
		if wrong[slot] || len(rs.Pieces)-len(wrong)-1 < int(rs.K) {
			continue
		}
		excluded := map[int]bool{slot: true}
		maps.Copy(excluded, wrong)
		ok, err := o.decrypts(ctx, space, ref, pos, excluded)
		if err != nil {
			return false, err
		}
		if ok {
			o.stripes.markWrong(ctx, ref.Digest, slot, multihash.Multihash(rs.Pieces[slot]), read)
			return true, nil
		}
	}
	return false, nil
}

// decrypts reports whether the chunk holding plaintext byte pos decrypts
// with the pieces in the slots excluded left out: false for a failed tag,
// and an error for any other failure.
func (o *decryptingOpener) decrypts(ctx context.Context, space did.DID, ref msbucket.BlobRef, pos int64, excluded map[int]bool) (bool, error) {
	// The candidate's own read is not counted: it is part of this one.
	rc, err := o.decrypt(ctx, space, ref, pos, pos, excluded, &stripeRead{ctx: ctx})
	if err != nil {
		return false, err
	}
	defer rc.Close()
	_, err = io.Copy(io.Discard, rc)
	if errors.Is(err, aesstream.ErrCorrupted) {
		return false, nil
	}
	return err == nil, err
}
