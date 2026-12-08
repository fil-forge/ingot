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
	"github.com/fil-forge/versitygw/s3err"
	"github.com/multiformats/go-multihash"
	"go.opentelemetry.io/otel/attribute"
	"go.uber.org/zap"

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
// gateway writes stripes and reads none.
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

	piece, err := w.seal(r, n)
	if err != nil {
		return nil, err
	}
	defer piece.Close()
	stored := uint64(piece.size)
	span.SetAttributes(attribute.Int64("ingot.blob.bytes", piece.size))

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
		sendErr = layout.Encode(piece.body, writers)
	} else {
		_, sendErr = io.Copy(io.MultiWriter(writers...), piece.body)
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
	if err := w.record(ctx, s.Hash(), piece.cek, encWrite{desc: piece.desc, storedSize: piece.size, stripe: &writtenStripe{pieces: parked, record: raw.Bytes()}}); err != nil {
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
