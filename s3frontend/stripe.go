package s3frontend

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"io"
	"maps"
	"sync"

	stripecmds "github.com/fil-forge/libforge/commands/stripe"
	"github.com/fil-forge/libforge/digestutil"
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
func stripeChunkLimit(k int, maxBlobSize int64, cellCap uint64) int64 {
	if maxBlobSize <= 0 {
		maxBlobSize = msbucket.DefaultMaxBlobSize
	}
	return int64(k) * (maxBlobSize - min(int64(cellCap), maxBlobSize/2))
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
		cell := erasure.CellSize(stored, w.stripeK, w.stripeCellCap)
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

// recordsByStripe are the records of a body's stripes, by the string of
// each stripe's digest, the multihash of S. A record it does not hold is
// read from the catalog when catalog is set: an object's stripes are read
// that way, and a multipart upload's parts, read for its Complete, carry
// their records with them. A body is read one stripe at a time, so it is not
// read concurrently.
type recordsByStripe struct {
	known   map[string]stripecmds.Record
	catalog blockstore.Reader
	space   did.DID
	logger  *zap.Logger
	metrics *stripeMetrics

	mu sync.Mutex
	// wrong are the slots of each stripe found to send wrong bytes, read
	// around for the rest of the body, and nodes the node each slot of a
	// stripe was last read from (copySlot for a stripe of copies), by digest.
	wrong map[string]map[int]bool
	nodes map[string]map[int]did.DID
}

// copySlot stands for the copy being read of a stripe of copies.
const copySlot = -1

// readFrom records that the stripe's piece in slot is being read from node.
func (recs *recordsByStripe) readFrom(digest multihash.Multihash, slot int, node did.DID) {
	recs.mu.Lock()
	defer recs.mu.Unlock()
	if recs.nodes == nil {
		recs.nodes = map[string]map[int]did.DID{}
	}
	if recs.nodes[string(digest)] == nil {
		recs.nodes[string(digest)] = map[int]did.DID{}
	}
	recs.nodes[string(digest)][slot] = node
}

// wrongSlots is a copy of the slots of the stripe found to send wrong bytes.
func (recs *recordsByStripe) wrongSlots(digest multihash.Multihash) map[int]bool {
	recs.mu.Lock()
	defer recs.mu.Unlock()
	return maps.Clone(recs.wrong[string(digest)])
}

// markWrong has the rest of the body read without the stripe's piece in slot,
// whose digest is piece, which sent wrong bytes: around the slot of a coded stripe, and, for either
// scheme, skipping its node for the rest of the request. It reports false
// when it does not know the node a stripe of copies was read from.
func (recs *recordsByStripe) markWrong(ctx context.Context, digest multihash.Multihash, slot int, piece multihash.Multihash, read *stripeRead) bool {
	recs.mu.Lock()
	node, known := recs.nodes[string(digest)][slot]
	if slot != copySlot {
		if recs.wrong == nil {
			recs.wrong = map[string]map[int]bool{}
		}
		if recs.wrong[string(digest)] == nil {
			recs.wrong[string(digest)] = map[int]bool{}
		}
		recs.wrong[string(digest)][slot] = true
	}
	recs.mu.Unlock()
	// A copy whose node is excluded already would be read again.
	if slot == copySlot && (!known || blockstore.NodeMemoryOf(ctx).Excluded(node)) {
		return false
	}
	read.degraded.Store(true)
	read.pieceFailure("wrong_bytes", node)
	if known {
		blockstore.NodeMemoryOf(ctx).Exclude(node)
	}
	if recs.logger != nil {
		recs.logger.Warn("stripe piece sent wrong bytes; reading without it",
			zap.Stringer("stripe", msbucket.StripeLink(digest)), zap.Int("slot", slot),
			zap.String("piece", digestutil.Format(piece)), zap.Stringer("node", node))
	}
	return true
}

// catalogRecords reads the records of space's stripes from the catalog.
func catalogRecords(catalog blockstore.Reader, space did.DID) *recordsByStripe {
	return &recordsByStripe{known: map[string]stripecmds.Record{}, catalog: catalog, space: space}
}

// recordLoads is how many stripe records load reads from the catalog at
// once.
const recordLoads = 16

// load reads the records of the given stripes that it does not know yet,
// recordLoads at a time: read from the network, one after another they
// would cost a round trip each before the first byte is served.
func (recs *recordsByStripe) load(ctx context.Context, digests []multihash.Multihash) error {
	var missing []multihash.Multihash
	for _, d := range digests {
		if _, ok := recs.known[string(d)]; !ok {
			missing = append(missing, d)
		}
	}
	got := make([]stripecmds.Record, len(missing))
	errs := make([]error, len(missing))
	slots := make(chan struct{}, recordLoads)
	var wg sync.WaitGroup
	for i, d := range missing {
		wg.Go(func() {
			slots <- struct{}{}
			defer func() { <-slots }()
			got[i], errs[i] = recs.fetch(ctx, d)
		})
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return err
	}
	for i, d := range missing {
		recs.known[string(d)] = got[i]
	}
	return nil
}

// get returns the record of the stripe with the given digest.
func (recs *recordsByStripe) get(ctx context.Context, digest multihash.Multihash) (stripecmds.Record, error) {
	if rec, ok := recs.known[string(digest)]; ok {
		return rec, nil
	}
	rec, err := recs.fetch(ctx, digest)
	if err != nil {
		return stripecmds.Record{}, err
	}
	recs.known[string(digest)] = rec
	return rec, nil
}

// fetch reads the record of the stripe with the given digest from the
// catalog.
func (recs *recordsByStripe) fetch(ctx context.Context, digest multihash.Multihash) (stripecmds.Record, error) {
	s := msbucket.StripeLink(digest)
	if recs.catalog == nil {
		return stripecmds.Record{}, fmt.Errorf("s3frontend: stripe %s has no record; refusing to read it", s)
	}
	var rec stripecmds.Record
	if err := recs.catalog.Get(ctx, recs.space, s, &rec); err != nil {
		return stripecmds.Record{}, fmt.Errorf("s3frontend: stripe %s record: %w", s, err)
	}
	// The catalog is read from the network too: a record that is not S's
	// would read another stripe's pieces.
	got, err := rec.Link()
	if err != nil {
		return stripecmds.Record{}, fmt.Errorf("s3frontend: stripe %s record: %w", s, err)
	}
	if !got.Equals(s) {
		return stripecmds.Record{}, fmt.Errorf("s3frontend: stripe %s: the catalog holds a record of %s", s, got)
	}
	return rec, nil
}

// encodedRecords reads the records of space's stripes from the catalog and
// encodes them, for a commit that lists the stripes again: a pinned copy's.
func (b *Backend) encodedRecords(ctx context.Context, space did.DID, stripes msbucket.BlobRefs) ([][]byte, error) {
	recs := catalogRecords(b.read, space)
	digests := make([]multihash.Multihash, len(stripes))
	for i, st := range stripes {
		digests[i] = st.Digest
	}
	if err := recs.load(ctx, digests); err != nil {
		return nil, err
	}
	out := make([][]byte, 0, len(stripes))
	for _, st := range stripes {
		rec, err := recs.get(ctx, st.Digest)
		if err != nil {
			return nil, err
		}
		var raw bytes.Buffer
		if err := rec.MarshalCBOR(&raw); err != nil {
			return nil, fmt.Errorf("s3frontend: encode stripe %s record: %w", msbucket.StripeLink(st.Digest), err)
		}
		out = append(out, raw.Bytes())
	}
	return out, nil
}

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
	recs := &recordsByStripe{known: make(map[string]stripecmds.Record, len(records)), logger: b.logger, metrics: b.stripeMetrics}
	for _, raw := range records {
		var rec stripecmds.Record
		if err := rec.UnmarshalCBOR(bytes.NewReader(raw)); err != nil {
			return nil, fmt.Errorf("s3frontend: stripe record: %w", err)
		}
		s, err := rec.Link()
		if err != nil {
			return nil, fmt.Errorf("s3frontend: stripe record: %w", err)
		}
		recs.known[string(s.Hash())] = rec
	}
	return b.rangeOpener(ctx, space, stripes, recs, plaintext, start, end)
}

// open opens stored bytes [start, end] of the stripe with the given digest:
// from its data pieces, read in the order the layout deals them, and past
// the ones that fail from k of its pieces (codedStripeReader), or from one
// copy of a stripe of copies (copiesReader), counted in the stripe metrics
// when it is closed. Each piece is read by its own
// digest, which the read tier locates at the node that holds it. Nothing is
// fetched until the first Read.
//
// excluded, when not nil, are the slots of a coded stripe read around in
// place of those found to send wrong bytes. read is the read of the stripe
// this open counts towards, ctx carrying its node memory and failure report
// (stripeMetrics.startRead).
func (recs *recordsByStripe) open(ctx context.Context, blobs blockstore.BlobReader, space did.DID, digest multihash.Multihash, start, end int64, excluded map[int]bool, read *stripeRead) (io.ReadCloser, error) {
	st, err := recs.get(ctx, digest)
	if err != nil {
		return nil, err
	}
	s := msbucket.StripeLink(digest)
	rs := st.ReedSolomon
	obj := objectReadFrom(ctx)
	if rs == nil {
		if obj != nil {
			obj.copies.Store(true)
		}
		return &copiesReader{ctx: ctx, blobs: blobs, space: space, digest: st.Copies.Digest, off: start, end: end, read: read,
			readFrom: func(node did.DID) { recs.readFrom(digest, copySlot, node) }}, nil
	}
	if obj != nil {
		obj.coded.Store(true)
	}
	if uint64(len(rs.Pieces)) < rs.K {
		return nil, fmt.Errorf("s3frontend: stripe %s records %d pieces for %d data pieces", s, len(rs.Pieces), rs.K)
	}
	layout, err := erasure.NewLayout(rs.Size, rs.K, uint64(len(rs.Pieces))-rs.K, rs.CellSize)
	if err != nil {
		return nil, fmt.Errorf("s3frontend: stripe %s: %w", s, err)
	}
	pieces := make([]multihash.Multihash, len(rs.Pieces))
	for i, p := range rs.Pieces {
		pieces[i] = p
	}
	logger := recs.logger
	if logger == nil {
		logger = zap.NewNop()
	}
	if excluded == nil {
		excluded = recs.wrongSlots(digest)
	}
	failed := maps.Clone(excluded)
	if failed == nil {
		failed = map[int]bool{}
	}
	return &codedStripeReader{
		ctx: ctx, blobs: blobs, space: space, s: s, pieces: pieces, layout: layout, logger: logger,
		off: uint64(start), end: uint64(end) + 1,
		failed: failed, read: read,
		readFrom: func(slot int, node did.DID) { recs.readFrom(digest, slot, node) },
	}, nil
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
	stripes *recordsByStripe
}

func (o plainStripeOpener) OpenBlobRange(ctx context.Context, space did.DID, ref msbucket.BlobRef, start, end int64) (io.ReadCloser, error) {
	read, ctx := o.stripes.metrics.startRead(ctx)
	rc, err := o.stripes.open(ctx, o.read, space, ref.Digest, start, end, nil, read)
	if err != nil {
		return nil, err
	}
	return countedStripeRange{ReadCloser: rc, read: read}, nil
}

// countedStripeRange is a read of a stripe counted when it is closed.
type countedStripeRange struct {
	io.ReadCloser
	read *stripeRead
}

func (c countedStripeRange) Close() error {
	c.read.done()
	return c.ReadCloser.Close()
}
