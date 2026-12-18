package s3frontend

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sync"

	"github.com/fil-forge/libforge/erasure"
	"github.com/fil-forge/ucantone/did"
	"github.com/fil-forge/versitygw/s3err"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
	"go.uber.org/zap"

	"github.com/fil-forge/ingot/blockstore"
)

// This file reads a range of a stripe's stored bytes past the pieces that
// fail. A coded stripe is read from its data pieces while they answer; when
// the read tier gives up on one (every location of the piece failed in one of
// the ways blockstore.Failure names, or the piece has no location) the rest of
// the range is read from k of the pieces left, data pieces before parity, and
// the failed piece's cells are decoded from them. Any other error ends the
// read: it would be the same for every piece. The read tier itself moves a
// stripe of copies from one copy to the next. Either way the read carries on
// from the first byte it has not returned, so a failure after part of the
// response is sent costs the client nothing.

// errStripeUnreadable fails a read of a stripe once fewer than k of its
// pieces can be read.
var errStripeUnreadable = errors.New("s3frontend: fewer of the stripe's pieces can be read than it needs")

// errServiceUnavailable answers a request whose stripe cannot be read now:
// S3 clients retry a 503. versitygw has no ServiceUnavailable error of its
// own.
var errServiceUnavailable = s3err.APIError{
	Code:           "ServiceUnavailable",
	Description:    "Service is unable to handle request.",
	HTTPStatusCode: http.StatusServiceUnavailable,
}

// stripeReadError is the S3 answer to err from a read of a body: 503
// ServiceUnavailable for a stripe that cannot be read now, and err
// otherwise.
func stripeReadError(err error) error {
	if errors.Is(err, errStripeUnreadable) {
		return errServiceUnavailable
	}
	return err
}

// pieceUnavailable reports whether err is the read tier giving up on a piece
// that other pieces can stand in for.
func pieceUnavailable(err error) bool {
	return errors.Is(err, blockstore.ErrNoLocationAnswered) || errors.Is(err, blockstore.ErrNotFound)
}

// codedStripeReader reads stored bytes [off, end) of a coded stripe.
type codedStripeReader struct {
	ctx    context.Context
	blobs  blockstore.BlobReader
	space  did.DID
	s      cid.Cid
	pieces []multihash.Multihash
	layout erasure.Layout
	logger *zap.Logger

	off, end uint64
	// failed are the pieces the read does without.
	failed map[int]bool
	read   *stripeRead
	// readFrom records the node each piece is read from.
	readFrom func(slot int, node did.DID)

	cur  io.Reader
	open pieceReads
}

func (r *codedStripeReader) Read(p []byte) (int, error) {
	for {
		if r.off >= r.end {
			return 0, io.EOF
		}
		if r.cur == nil {
			if err := r.reopen(); err != nil {
				return 0, err
			}
		}
		n, err := r.cur.Read(p)
		r.off += uint64(n)
		if err == nil || (err == io.EOF && r.off >= r.end) {
			return n, err
		}
		if ferr := r.fail(err); ferr != nil {
			return n, ferr
		}
		if n > 0 {
			return n, nil
		}
	}
}

// fail closes the reads behind a read that failed with err, and marks the
// piece it names failed when other pieces can stand in for it. It returns
// the error that ends the read when nothing can be read past it.
func (r *codedStripeReader) fail(err error) error {
	_ = r.closeCur()
	if r.ctx.Err() != nil {
		return err
	}
	var se *erasure.SlotError
	if !errors.As(err, &se) || !pieceUnavailable(err) {
		return fmt.Errorf("s3frontend: stripe %s: %w", r.s, err)
	}
	r.markFailed(se.Slot, err)
	return nil
}

func (r *codedStripeReader) markFailed(slot int, err error) {
	r.failed[slot] = true
	r.read.degraded.Store(true)
	r.logger.Warn("stripe piece failed; reading around it", zap.Stringer("stripe", r.s), zap.Int("slot", slot), zap.Error(err))
}

// reopen opens the reads of the rest of the range: of the data pieces while
// none of them has failed, and otherwise of the rows that hold the range in
// k pieces that have not.
func (r *codedStripeReader) reopen() error {
	off, length := r.off, r.end-r.off
	for {
		var avail []int
		for slot := range r.layout.Slots() {
			if !r.failed[slot] {
				avail = append(avail, slot)
			}
		}
		if len(avail) < r.layout.K() {
			r.read.unreadable = true
			return fmt.Errorf("%w: stripe %s has %d of %d", errStripeUnreadable, r.s, len(avail), r.layout.K())
		}
		ranges := make(map[int]erasure.Range)
		degraded := slices.ContainsFunc(avail[:r.layout.K()], func(slot int) bool { return slot >= r.layout.K() })
		if !degraded {
			data, err := r.layout.DataRanges(off, length)
			if err != nil {
				return fmt.Errorf("s3frontend: stripe %s: %w", r.s, err)
			}
			for slot, rg := range data {
				ranges[slot] = rg
			}
		} else {
			first, last, err := r.layout.RowsOf(off, length)
			if err != nil {
				return fmt.Errorf("s3frontend: stripe %s: %w", r.s, err)
			}
			for _, slot := range avail[:r.layout.K()] {
				if ranges[slot], err = r.layout.RowRange(slot, first, last); err != nil {
					return fmt.Errorf("s3frontend: stripe %s: %w", r.s, err)
				}
			}
		}
		readers, errs := r.openPieces(ranges)
		if len(errs) > 0 {
			_ = r.open.Close()
			r.open = nil
			if r.ctx.Err() != nil {
				return r.ctx.Err()
			}
			for _, err := range errs {
				if !pieceUnavailable(err) {
					return err
				}
			}
			for slot, err := range errs {
				r.markFailed(slot, err)
			}
			continue
		}
		var err error
		if !degraded {
			in := make([]io.Reader, r.layout.K())
			for slot, rd := range readers {
				in[slot] = rd
			}
			r.cur, err = r.layout.NewRangeReader(off, length, in)
		} else {
			r.cur, err = r.layout.NewDegradedRangeReader(off, length, readers)
		}
		if err != nil {
			_ = r.closeCur()
			return fmt.Errorf("s3frontend: stripe %s: %w", r.s, err)
		}
		return nil
	}
}

// openPieces opens the given range of each piece in parallel, each a request
// to its own node, and returns the reads it opened and the pieces it could
// not open. A piece whose range is empty is read as nil.
func (r *codedStripeReader) openPieces(ranges map[int]erasure.Range) (map[int]io.Reader, map[int]error) {
	readers := make(map[int]io.Reader, len(ranges))
	errs := make(map[int]error)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for slot, rg := range ranges {
		if rg.Length == 0 {
			mu.Lock()
			readers[slot] = nil
			mu.Unlock()
			continue
		}
		wg.Go(func() {
			rc, err := blockstore.OpenBlobRangeOf(r.ctx, r.blobs, r.space, r.pieces[slot], int64(rg.Offset), int64(rg.Offset+rg.Length-1))
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs[slot] = fmt.Errorf("s3frontend: stripe piece %d of %s: %w", slot, r.s, err)
				return
			}
			readers[slot] = rc
			r.open = append(r.open, rc)
			if node, ok := blockstore.NodeOf(rc); ok && r.readFrom != nil {
				r.readFrom(slot, node)
			}
		})
	}
	wg.Wait()
	return readers, errs
}

func (r *codedStripeReader) closeCur() error {
	err := r.open.Close()
	r.cur, r.open = nil, nil
	return err
}

func (r *codedStripeReader) Close() error { return r.closeCur() }

// copiesReader reads stored bytes [off, end] of a stripe of copies, all of
// which have one digest: the read tier reads it from one copy, and from the
// next when that one fails. It is opened at the first Read.
type copiesReader struct {
	ctx      context.Context
	blobs    blockstore.BlobReader
	space    did.DID
	digest   multihash.Multihash
	off, end int64 // end inclusive
	cur      io.ReadCloser
	read     *stripeRead
	// readFrom records the node the copy is read from, or last read from.
	readFrom func(node did.DID)
}

func (r *copiesReader) Read(p []byte) (int, error) {
	if r.off > r.end {
		return 0, io.EOF
	}
	var err error
	if r.cur == nil {
		if r.cur, err = blockstore.OpenBlobRangeOf(r.ctx, r.blobs, r.space, r.digest, r.off, r.end); err != nil {
			r.cur = nil
			return 0, r.unreadable(err)
		}
	}
	n, err := r.cur.Read(p)
	// After every read: the read tier moves to the next copy when one fails.
	if node, ok := blockstore.NodeOf(r.cur); ok && r.readFrom != nil {
		r.readFrom(node)
	}
	r.off += int64(n)
	if err != nil && err != io.EOF {
		err = r.unreadable(err)
	}
	return n, err
}

// unreadable is err from the read tier, marked errStripeUnreadable when the
// tier ran out of copies.
func (r *copiesReader) unreadable(err error) error {
	if !pieceUnavailable(err) {
		return err
	}
	r.read.unreadable = true
	return fmt.Errorf("%w: %w", errStripeUnreadable, err)
}

func (r *copiesReader) Close() error {
	if r.cur == nil {
		return nil
	}
	return r.cur.Close()
}

// openFirstStripe reads the first byte of a body stored as stripes before the
// response is answered, which opens the pieces of the first stripe in the
// range: when fewer than k of them open, the read answers 503
// ServiceUnavailable with no body, which the client retries.
func openFirstStripe(body io.ReadCloser) (io.ReadCloser, error) {
	br := bufio.NewReader(body)
	if _, err := br.Peek(1); err != nil && err != io.EOF {
		_ = body.Close()
		return nil, stripeReadError(err)
	}
	return struct {
		io.Reader
		io.Closer
	}{br, body}, nil
}
