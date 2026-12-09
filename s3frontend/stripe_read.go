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
	"time"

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
// one fails (an error, or a read that stalls) the rest of the range is read
// from k of the pieces left, data pieces before parity, and the failed
// piece's cells are decoded from them. A stripe of copies is read from one
// copy and, when it fails, from the copies again. Either way the read carries
// on from the first byte it has not returned, so a failure after part of the
// response is sent costs the client nothing.

// pieceStallTimeout is how long a read of a piece may go unanswered before
// the piece counts as failed.
// shortcut: one fixed timeout for every piece; make it a setting once reads
// on real nodes are measured.
var pieceStallTimeout = 30 * time.Second

// errStripeUnreadable fails a read of a stripe once fewer than k of its
// pieces can be read.
var errStripeUnreadable = errors.New("s3frontend: fewer of the stripe's pieces can be read than it needs")

// errServiceUnavailable answers a GetObject whose first stripe cannot be
// read now: S3 clients retry a 503. versitygw has no ServiceUnavailable
// error of its own.
var errServiceUnavailable = s3err.APIError{
	Code:           "ServiceUnavailable",
	Description:    "Please reduce your request rate.",
	HTTPStatusCode: http.StatusServiceUnavailable,
}

// codedStripeReader reads stored bytes [off, end) of a coded stripe.
type codedStripeReader struct {
	ctx    context.Context
	read   blockstore.BlobReader
	space  did.DID
	s      cid.Cid
	pieces []multihash.Multihash
	layout erasure.Layout
	logger *zap.Logger

	off, end uint64
	// retried are the pieces asked for again after an open or read of them
	// failed, and failed those that failed again, which the read does
	// without.
	retried, failed map[int]bool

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
// piece it names (retry). It returns the error that ends the read when nothing can be read past it.
func (r *codedStripeReader) fail(err error) error {
	_ = r.closeCur()
	if r.ctx.Err() != nil {
		return err
	}
	var se *erasure.SlotError
	if !errors.As(err, &se) {
		return fmt.Errorf("s3frontend: stripe %s: %w", r.s, err)
	}
	r.retry(se.Slot, err)
	return nil
}

// retry marks a piece whose open or read failed with err: asked for again
// the first time, done without the next.
func (r *codedStripeReader) retry(slot int, err error) {
	if r.retried[slot] {
		r.markFailed(slot, err)
		return
	}
	r.retried[slot] = true
	r.logger.Warn("stripe piece read failed; asking for it again", zap.Stringer("stripe", r.s), zap.Int("slot", slot), zap.Error(err))
}

func (r *codedStripeReader) markFailed(slot int, err error) {
	r.failed[slot] = true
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
			for slot, err := range errs {
				r.retry(slot, err)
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
		attempt := 0
		if r.retried[slot] {
			attempt = 1
		}
		wg.Go(func() {
			rc, err := openGuarded(r.ctx, r.read, r.space, r.pieces[slot], int64(rg.Offset), int64(rg.Offset+rg.Length-1), attempt)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs[slot] = fmt.Errorf("s3frontend: stripe piece %d of %s: %w", slot, r.s, err)
				return
			}
			readers[slot] = rc
			r.open = append(r.open, rc)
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
// which have one digest: the read tier tries each copy in turn, and a read
// that fails or stalls is opened again from where it stopped, from the next
// copy, once for each copy.
type copiesReader struct {
	ctx    context.Context
	read   blockstore.BlobReader
	space  did.DID
	digest multihash.Multihash
	tries  int

	off, end int64 // end inclusive
	cur      io.ReadCloser
	// attempt counts the reads that failed, and is the copy the next read
	// starts at.
	attempt int
}

func (r *copiesReader) Read(p []byte) (int, error) {
	for {
		if r.off > r.end {
			return 0, io.EOF
		}
		n, err := 0, error(nil)
		if r.cur == nil {
			r.cur, err = openGuarded(r.ctx, r.read, r.space, r.digest, r.off, r.end, r.attempt)
		}
		if err == nil {
			n, err = r.cur.Read(p)
			r.off += int64(n)
			if err == nil || (err == io.EOF && r.off > r.end) {
				return n, err
			}
			_ = r.cur.Close()
			r.cur = nil
		}
		if r.attempt++; r.attempt >= r.tries || r.ctx.Err() != nil {
			return n, fmt.Errorf("%w: %w", errStripeUnreadable, err)
		}
		if n > 0 {
			return n, nil
		}
	}
}

func (r *copiesReader) Close() error {
	if r.cur == nil {
		return nil
	}
	return r.cur.Close()
}

// openGuarded opens stored bytes [start, end] of a piece, from its locations
// starting at the attempt-th, and fails the open or a read of it that goes
// unanswered for pieceStallTimeout.
func openGuarded(ctx context.Context, read blockstore.BlobReader, space did.DID, digest multihash.Multihash, start, end int64, attempt int) (io.ReadCloser, error) {
	ctx, cancel := context.WithCancel(blockstore.WithLocationOffset(ctx, attempt))
	timer := time.AfterFunc(pieceStallTimeout, cancel)
	rc, err := blockstore.OpenBlobRangeOf(ctx, read, space, digest, start, end)
	timer.Stop()
	if err != nil {
		cancel()
		return nil, err
	}
	return &guardedRead{rc: rc, timer: timer, cancel: cancel}, nil
}

// guardedRead is a piece's read whose stall cancels it. Only a read waiting
// on the node counts: a client that pauses between reads stalls nothing.
type guardedRead struct {
	rc     io.ReadCloser
	timer  *time.Timer
	cancel context.CancelFunc
}

func (g *guardedRead) Read(p []byte) (int, error) {
	g.timer.Reset(pieceStallTimeout)
	defer g.timer.Stop()
	return g.rc.Read(p)
}

func (g *guardedRead) Close() error {
	g.timer.Stop()
	g.cancel()
	return g.rc.Close()
}

// openFirstStripe reads the first byte of a body stored as stripes before the
// response is answered, which opens the pieces of the first stripe in the
// range: when fewer than k of them open, the read answers 503
// ServiceUnavailable with no body, which the client retries.
func openFirstStripe(body io.ReadCloser) (io.ReadCloser, error) {
	br := bufio.NewReader(body)
	if _, err := br.Peek(1); err != nil && err != io.EOF {
		_ = body.Close()
		if errors.Is(err, errStripeUnreadable) {
			return nil, errServiceUnavailable
		}
		return nil, err
	}
	return struct {
		io.Reader
		io.Closer
	}{br, body}, nil
}
