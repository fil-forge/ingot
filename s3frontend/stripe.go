package s3frontend

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"io"

	stripecmds "github.com/fil-forge/libforge/commands/stripe"
	"github.com/fil-forge/libforge/erasure"
	"github.com/fil-forge/ucantone/did"
	"github.com/fil-forge/versitygw/s3err"
	"github.com/multiformats/go-multihash"
	"go.opentelemetry.io/otel/attribute"
	"go.uber.org/zap"

	"github.com/fil-forge/ingot/blockstore"
	msbucket "github.com/fil-forge/ingot/bucket"
	"github.com/fil-forge/ingot/internal/tracing"
	"github.com/fil-forge/ingot/uploader"
)

// This file stores a body as erasure coding stripes, which a region that
// codes does with every body. A stripe chunk is sealed as a blob is, and
// what would be the blob's stored bytes are coded into k data pieces and m
// parity pieces, each sent to its own node through one /stripe/add. The
// body's list then names each stripe by S, the link of its record, and
// everything a blob has under its digest (the encryption parameters, the
// references, the add and release tasks) a stripe has under the multihash of
// S.

// stripeMinCoded is the shortest stripe chunk that is coded. A shorter one is
// stored as stripeCopies full copies, which costs fewer allocations than
// coding it would and serves a read from one node.
const (
	stripeMinCoded = 5 << 20
	stripeCopies   = 3
)

// stripeChunkLimit is the most plaintext one stripe holds: k blobs' worth,
// less a cell for each, because a stripe's first data pieces can be up to a
// cell longer than its last and must still fit a node's blob ceiling.
func stripeChunkLimit(k int, maxBlobSize int64) int64 {
	if maxBlobSize <= 0 {
		maxBlobSize = msbucket.DefaultMaxBlobSize
	}
	return int64(k) * (maxBlobSize - min(erasure.DefaultCellCap, maxBlobSize/2))
}

// readableBody refuses a body stored as stripes with NotImplemented: the
// gateway reads a stripe's stored bytes only to re-hash a multipart
// upload's parts at its Complete.
func readableBody(body msbucket.Body) error {
	if body.Striped() {
		return s3err.GetAPIError(s3err.ErrNotImplemented)
	}
	return nil
}

// writtenStripe is a stripe whose pieces were sent and not yet concluded.
type writtenStripe struct {
	// pieces are the stripe's pieces in slot order, each parked on its node
	// under the digest hashed on the way.
	pieces []uploader.UploadedBlob
	// record is the stripe's encoded record, whose link is S.
	record []byte
}

// writeStripe is WriteSizedBlob in a region that codes: r yields exactly n
// plaintext bytes, which are sealed and sent to the stripe's nodes as they
// are read, coded when there are stripeMinCoded of them or more and as full
// copies otherwise. It returns the multihash of S. A piece that fails to send
// fails the write, and there is nothing to abort: the upload service drops a
// stripe that is never concluded.
func (w *bodyWriter) writeStripe(ctx context.Context, r io.Reader, n int64) (_ multihash.Multihash, err error) {
	ctx, span := tracing.Start(ctx, "stripe.stream", attribute.Int64("ingot.blob.plaintext_bytes", n))
	defer func() { tracing.End(span, err) }()

	chunk, err := w.seal(r, n)
	if err != nil {
		return nil, err
	}
	defer chunk.Close()
	stored := uint64(chunk.size)
	span.SetAttributes(attribute.Int64("ingot.blob.bytes", chunk.size))

	scheme, slotCount := stripecmds.Copies(stripeCopies), stripeCopies
	var layout erasure.Layout
	if n >= stripeMinCoded {
		k, m := uint64(w.stripeK), uint64(w.stripeM)
		cell := erasure.CellSize(stored, w.stripeK, erasure.DefaultCellCap)
		if layout, err = erasure.NewLayout(stored, k, m, cell); err != nil {
			return nil, fmt.Errorf("s3frontend: stripe layout: %w", err)
		}
		scheme, slotCount = stripecmds.ReedSolomon(k, m, cell), layout.Slots()
	}
	slots, err := w.stripes.StartStripe(ctx, w.space, scheme, stored)
	switch {
	case errors.Is(err, uploader.ErrStripeNoCandidate):
		w.logger.Warn("stripe not started; the client is told to retry", zap.Stringer("space", w.space), zap.Error(err))
		return nil, s3err.GetAPIError(s3err.ErrSlowDown)
	case errors.Is(err, uploader.ErrStripeUnplaceable):
		// A setup error, which no retry cures: the write fails as an
		// internal error and the log says what to change.
		w.logger.Error("the routing policy of the space cannot place a stripe; fix its failure domains", zap.Stringer("space", w.space), zap.String("scheme", scheme.Key()), zap.Error(err))
		return nil, fmt.Errorf("s3frontend: start stripe: %w", err)
	case err != nil:
		return nil, fmt.Errorf("s3frontend: start stripe: %w", err)
	}
	if len(slots) != slotCount {
		return nil, fmt.Errorf("s3frontend: start stripe: %d allocations for %d slots", len(slots), slotCount)
	}

	// Each piece goes to its node through its own pipe as the stored bytes
	// are coded or copied, and is hashed on the way. A PUT that fails cancels the
	// others and closes its pipe, which stops the coder.
	putCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	writers := make([]io.Writer, len(slots))
	pipes := make([]*io.PipeWriter, len(slots))
	hashers := make([]hash.Hash, len(slots))
	puts := make(chan error, len(slots))
	for slot, sb := range slots {
		pr, pw := io.Pipe()
		pipes[slot], hashers[slot] = pw, sha256.New()
		writers[slot] = io.MultiWriter(pw, hashers[slot])
		go func() {
			err := w.stream.PutBlob(putCtx, sb, pr)
			if err != nil {
				cancel()
				pr.CloseWithError(err)
				err = fmt.Errorf("put piece %d: %w", slot, err)
			} else {
				pr.CloseWithError(errPutFinished)
			}
			puts <- err
		}()
	}
	var sendErr error
	if scheme.ReedSolomon != nil {
		sendErr = layout.Encode(chunk.body, writers)
	} else {
		_, sendErr = io.Copy(io.MultiWriter(writers...), chunk.body)
	}
	errs := []error{sendErr}
	for _, pw := range pipes {
		pw.CloseWithError(sendErr) // nil ends the piece
	}
	for range slots {
		errs = append(errs, <-puts)
	}
	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("s3frontend: stream stripe: %w", err)
	}

	digests := make([]multihash.Multihash, len(slots))
	parked := make([]uploader.UploadedBlob, len(slots))
	for slot, sb := range slots {
		if digests[slot], err = multihash.Encode(hashers[slot].Sum(nil), multihash.SHA2_256); err != nil {
			return nil, fmt.Errorf("s3frontend: piece digest: %w", err)
		}
		parked[slot] = sb.Parked(digests[slot])
	}
	rec, err := stripecmds.RecordFor(scheme, stored, digests)
	if err != nil {
		return nil, fmt.Errorf("s3frontend: stripe record: %w", err)
	}
	s, err := rec.Link()
	if err != nil {
		return nil, fmt.Errorf("s3frontend: stripe record: %w", err)
	}
	var raw bytes.Buffer
	if err := rec.MarshalCBOR(&raw); err != nil {
		return nil, fmt.Errorf("s3frontend: stripe record: %w", err)
	}
	if err := w.record(ctx, s.Hash(), chunk.cek, encWrite{desc: chunk.desc, storedSize: chunk.size, stripe: &writtenStripe{pieces: parked, record: raw.Bytes()}}); err != nil {
		return nil, err
	}
	span.SetAttributes(attribute.String("ingot.blob.result", "striped"))
	return s.Hash(), nil
}

// stripeRecords returns the encoded records of the body's stripes, each
// once, for the commit to write as catalog blocks. A body of blobs has none.
func (wb writtenBody) stripeRecords() [][]byte {
	var out [][]byte
	seen := map[string]bool{}
	for _, blob := range wb.Blobs {
		k := string(blob.Digest)
		if st := wb.stripes[k]; st != nil && !seen[k] {
			seen[k] = true
			out = append(out, st.record)
		}
	}
	return out
}

// recordsByStripe are the records of a body's stripes, by the string of each
// stripe's digest, the multihash of S. They read the stripes of a multipart
// upload's parts for its Complete, and nothing else: an object stored as
// stripes is not read (readableBody).
type recordsByStripe map[string]stripecmds.Record

// stripeSize is the length of the stored bytes of the stripe rec records.
func stripeSize(rec stripecmds.Record) int64 {
	if rs := rec.ReedSolomon; rs != nil {
		return int64(rs.Size)
	}
	return int64(rec.Copies.Size)
}

// stripeBodyOpener is bodyOpener for a body of stripes, given their encoded
// records. A stripe the records do not cover is not read.
func (b *Backend) stripeBodyOpener(ctx context.Context, space did.DID, stripes msbucket.BlobIndex, records [][]byte, plaintext bool, start, end int64) (msbucket.BlobRangeOpener, error) {
	recs := make(recordsByStripe, len(records))
	for _, raw := range records {
		var rec stripecmds.Record
		if err := rec.UnmarshalCBOR(bytes.NewReader(raw)); err != nil {
			return nil, fmt.Errorf("s3frontend: stripe record: %w", err)
		}
		s, err := rec.Link()
		if err != nil {
			return nil, fmt.Errorf("s3frontend: stripe record: %w", err)
		}
		recs[string(s.Hash())] = rec
	}
	return b.rangeOpener(ctx, space, stripes, recs, plaintext, start, end)
}

// open opens stored bytes [start, end] of the stripe with the given digest,
// from its data pieces alone, read in the order the layout deals them, or
// from one copy of a stripe of copies. Each piece is read by its own digest,
// which the read tier locates at the node that holds it. A piece that cannot
// be opened fails the read: nothing is rebuilt from parity.
func (recs recordsByStripe) open(ctx context.Context, read blockstore.BlobReader, space did.DID, digest multihash.Multihash, start, end int64) (io.ReadCloser, error) {
	st, ok := recs[string(digest)]
	if !ok {
		return nil, fmt.Errorf("s3frontend: stripe %s has no record; refusing to read it", msbucket.StripeLink(digest))
	}
	rs := st.ReedSolomon
	if rs == nil {
		return blockstore.OpenBlobRangeOf(ctx, read, space, st.Copies.Digest, start, end)
	}
	if uint64(len(rs.Pieces)) < rs.K {
		return nil, fmt.Errorf("s3frontend: stripe %s records %d pieces for %d data pieces", msbucket.StripeLink(digest), len(rs.Pieces), rs.K)
	}
	layout, err := erasure.NewLayout(rs.Size, rs.K, uint64(len(rs.Pieces))-rs.K, rs.CellSize)
	if err != nil {
		return nil, fmt.Errorf("s3frontend: stripe %s: %w", msbucket.StripeLink(digest), err)
	}
	off, length := uint64(start), uint64(end-start+1)
	ranges, err := layout.DataRanges(off, length)
	if err != nil {
		return nil, fmt.Errorf("s3frontend: stripe %s: %w", msbucket.StripeLink(digest), err)
	}
	readers := make([]io.Reader, len(ranges))
	var opened pieceReads
	for slot, rg := range ranges {
		if rg.Length == 0 {
			continue
		}
		rc, err := blockstore.OpenBlobRangeOf(ctx, read, space, rs.Pieces[slot], int64(rg.Offset), int64(rg.Offset+rg.Length-1))
		if err != nil {
			_ = opened.Close()
			return nil, fmt.Errorf("s3frontend: stripe piece %d of %s: %w", slot, msbucket.StripeLink(digest), err)
		}
		readers[slot] = rc
		opened = append(opened, rc)
	}
	span, err := layout.NewRangeReader(off, length, readers)
	if err != nil {
		_ = opened.Close()
		return nil, fmt.Errorf("s3frontend: stripe %s: %w", msbucket.StripeLink(digest), err)
	}
	return stripeSpan{Reader: span, Closer: opened}, nil
}

// stripeSpan is a range of a stripe's stored bytes and the piece reads
// behind it.
type stripeSpan struct {
	io.Reader
	io.Closer
}

// pieceReads are the open reads of a stripe's pieces.
type pieceReads []io.Closer

func (p pieceReads) Close() error {
	errs := make([]error, len(p))
	for i, rc := range p {
		errs[i] = rc.Close()
	}
	return errors.Join(errs...)
}

// plainStripeOpener is the BlobRangeOpener of stripes stored as received,
// whose stored bytes are their plaintext.
type plainStripeOpener struct {
	read    blockstore.BlobReader
	stripes recordsByStripe
}

func (o plainStripeOpener) OpenBlobRange(ctx context.Context, space did.DID, ref msbucket.BlobRef, start, end int64) (io.ReadCloser, error) {
	return o.stripes.open(ctx, o.read, space, ref.Digest, start, end)
}
