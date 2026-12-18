package logstore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	block "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/zap"

	"github.com/fil-forge/ingot/blockstore"
	"github.com/fil-forge/ingot/internal/tracing"
	"github.com/fil-forge/libforge/blobindex/datamodel"
)

// PlaneLog is one plane's independent LSM pipeline: one open segment
// accepting appends, plus N sealed segments (some shipped, some pending)
// that serve reads. It seals on its own threshold and retains on its own
// window, and ships its sealed segments when its owner calls Ship: it tells
// the owner through OnSealed when there is one to ship. A plane configured
// never to ship retains every sealed CAR on local disk forever.
//
// Concurrency:
//   - catMu (RWMutex) guards open + sealed slice.
//   - appMu (Mutex) serializes appenders so the open-segment append fd
//     has a single writer.
type PlaneLog struct {
	plane  blockstore.Plane
	bucket string // the bucket this log belongs to; stamps segment rows
	dir    string
	pc     PlaneConfig
	meta   Meta
	logger *zap.Logger

	catMu  sync.RWMutex
	open   *Segment
	sealed []*Segment // newest-first; includes shipped-and-retained

	appMu sync.Mutex
	// shipMu serializes Ship calls, so one segment is never shipped twice
	// at once.
	shipMu sync.Mutex

	closing chan struct{}
	wg      sync.WaitGroup

	openedAt time.Time

	// sealReq is a coalesced "seal the open segment now" signal.
	sealReq chan struct{}
	// notifyReq is a coalesced "report a seal to the owner" signal, for a
	// seal made under appMu.
	notifyReq chan struct{}

	// appendDuration records each append's write and fsync. It records
	// nothing when the plane has no meter.
	appendDuration metric.Float64Histogram
}

// appendDurationBounds are the upper bounds, in seconds, of
// ingot.catalog.append.duration: an fsync takes a millisecond or two on an
// idle drive and tens to hundreds on a busy one.
var appendDurationBounds = []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// newAppendDuration returns the append histogram on meter, or one that
// records nothing when meter is nil or refuses it.
func newAppendDuration(meter metric.Meter, logger *zap.Logger) metric.Float64Histogram {
	if meter == nil {
		return noop.Float64Histogram{}
	}
	h, err := meter.Float64Histogram("ingot.catalog.append.duration", metric.WithUnit("s"),
		metric.WithDescription("Time to write one batch of catalog blocks to its bucket's log and fsync it, after the wait for the log's lock"),
		metric.WithExplicitBucketBoundaries(appendDurationBounds...))
	if err != nil {
		logger.Warn("catalog append metric not created", zap.Error(err))
		return noop.Float64Histogram{}
	}
	return h
}

// openPlaneLog initializes one plane's pipeline: scans its subdir,
// reconciles with Meta, force-seals any previously-open segment, tells the
// owner of any sealed segment left unshipped, and starts the seal ticker.
func openPlaneLog(ctx context.Context, plane blockstore.Plane, bucket, dir string, pc PlaneConfig, meta Meta, logger *zap.Logger) (*PlaneLog, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("logstore: mkdir %s: %w", dir, err)
	}
	pl := &PlaneLog{
		plane:     plane,
		bucket:    bucket,
		dir:       dir,
		pc:        pc,
		meta:      meta,
		logger:    logger,
		closing:   make(chan struct{}),
		sealReq:   make(chan struct{}, 1),
		notifyReq: make(chan struct{}, 1),

		appendDuration: newAppendDuration(pc.Meter, logger),
	}
	if err := pl.recover(ctx); err != nil {
		return nil, err
	}

	for _, seg := range pl.sealed {
		if !seg.IsShipped() && !seg.IsRetired() {
			pl.notifySealed()
			break
		}
	}

	pl.wg.Add(1)
	go pl.sealTickerLoop()

	return pl, nil
}

// Append persists one batch's blocks to the open segment and returns that
// segment's seq. opRoots are the bucket-root advances the batch records. A
// call with no blocks AND no op-roots is a no-op — it does not even create a
// segment, and returns seq 0. The CAR is fsynced before Append returns.
func (pl *PlaneLog) Append(ctx context.Context, blocks []block.Block, opRoots ...blockstore.OpRoot) (seq uint64, err error) {
	if len(blocks) == 0 && len(opRoots) == 0 {
		return 0, nil
	}
	// The span covers the wait for the append lock and the segment write and
	// fsync every acked write waits on.
	var size int
	for _, b := range blocks {
		size += len(b.RawData())
	}
	ctx, span := tracing.Start(ctx, "log.append",
		attribute.Int("ingot.log.blocks", len(blocks)),
		attribute.Int("ingot.log.bytes", size),
	)
	defer func() { tracing.End(span, err) }()

	if err := checkBatchFits(blocks); err != nil {
		return 0, err
	}

	pl.appMu.Lock()
	defer pl.appMu.Unlock()

	open, err := pl.ensureOpenLockedAppMu(ctx)
	if err != nil {
		return 0, err
	}
	// A segment already holding blocks seals rather than take a batch that
	// could carry it past SealBlocks: its index could not be built, so it
	// could never ship. The batch stays whole, since its journal rows are
	// filed under one seq, so a batch of more than SealBlocks blocks still
	// goes into one segment. checkBatchFits has refused one no index holds.
	// Blocks the segment already holds add nothing to it, so they are
	// counted out once the batch's length alone says it may not fit.
	if n := open.Blocks(); n > 0 && n+len(blocks) > pl.pc.SealBlocks && n+open.countFresh(blocks) > pl.pc.SealBlocks {
		sealed, err := pl.sealOpenLockedAppMu(ctx, true)
		if err != nil {
			return 0, err
		}
		if sealed {
			// Telling the owner queues the ship, which this write does
			// not wait for under the append lock.
			pl.requestNotifySealed()
		}
		if open, err = pl.ensureOpenLockedAppMu(ctx); err != nil {
			return 0, err
		}
	}
	start := time.Now()
	if err := open.append(blocks, opRoots); err != nil {
		return 0, err
	}
	pl.appendDuration.Record(ctx, time.Since(start).Seconds())
	if open.Size() >= pl.pc.SealBytes || open.Blocks() >= pl.pc.SealBlocks {
		pl.requestSeal()
	}
	return open.Seq(), nil
}

// ErrBatchTooLarge is returned by Append for a batch of more blocks than one
// segment's index can list.
var ErrBatchTooLarge = errors.New("logstore: batch holds more blocks than a segment's index can list")

// checkBatchFits refuses a batch of more than datamodel.MaxSlices distinct
// blocks. A batch goes whole into one segment, so that segment's index could
// not be built: it would never ship, and no later segment of the bucket
// ships past it.
func checkBatchFits(blocks []block.Block) error {
	if len(blocks) <= datamodel.MaxSlices {
		return nil
	}
	distinct := make(map[cid.Cid]struct{}, len(blocks))
	for _, b := range blocks {
		distinct[b.Cid()] = struct{}{}
	}
	if len(distinct) > datamodel.MaxSlices {
		return fmt.Errorf("%w: %d blocks, at most %d", ErrBatchTooLarge, len(distinct), datamodel.MaxSlices)
	}
	return nil
}

// Get returns the block from this plane's local segments (open first,
// then sealed newest-first) or blockstore.ErrNotFound. Its span times the
// read and says where the block was: the open segment, a sealed one, or in
// neither, which is how most reads of a block that has shipped end.
func (pl *PlaneLog) Get(ctx context.Context, c cid.Cid) (_ block.Block, err error) {
	ctx, span := tracing.Start(ctx, "log.get")
	found := "none"
	defer func() {
		span.SetAttributes(attribute.String("ingot.log.found", found))
		if errors.Is(err, blockstore.ErrNotFound) {
			span.End()
			return
		}
		tracing.End(span, err)
	}()
	blk, where, err := pl.get(ctx, c)
	if err != nil {
		return nil, err
	}
	found = where
	span.SetAttributes(attribute.Int("ingot.log.bytes", len(blk.RawData())))
	return blk, nil
}

// get is Get, and says which kind of segment held the block.
func (pl *PlaneLog) get(ctx context.Context, c cid.Cid) (block.Block, string, error) {
	pl.catMu.RLock()
	open := pl.open
	sealed := make([]*Segment, len(pl.sealed))
	copy(sealed, pl.sealed)
	pl.catMu.RUnlock()

	if open != nil {
		if blk, err := open.get(ctx, c); err == nil {
			return blk, "open", nil
		} else if !errors.Is(err, blockstore.ErrNotFound) {
			return nil, "", err
		}
	}
	for _, seg := range sealed {
		blk, err := seg.get(ctx, c)
		if err == nil {
			return blk, "sealed", nil
		}
		if !errors.Is(err, blockstore.ErrNotFound) {
			return nil, "", err
		}
	}
	return nil, "", blockstore.ErrNotFound
}

// Close seals the open segment and stops the seal ticker. A segment left
// unshipped ships when the log is next opened and its owner calls Ship.
// Safe to call once.
func (pl *PlaneLog) Close(ctx context.Context) error {
	pl.catMu.Lock()
	select {
	case <-pl.closing:
		pl.catMu.Unlock()
		return nil
	default:
		close(pl.closing)
	}
	pl.catMu.Unlock()

	// Force-seal the open segment so anything still buffered is durable
	// (the next open reports it to ship).
	pl.appMu.Lock()
	pl.catMu.Lock()
	open := pl.open
	pl.open = nil
	pl.catMu.Unlock()
	if open != nil {
		if err := open.seal(ctx, pl.meta); err != nil {
			pl.logger.Error("logstore: seal at close", zap.Stringer("plane", pl.plane), zap.Error(err))
		} else {
			pl.catMu.Lock()
			pl.sealed = append([]*Segment{open}, pl.sealed...)
			pl.catMu.Unlock()
		}
	}
	pl.appMu.Unlock()

	pl.wg.Wait()
	return nil
}

// requestSeal coalesces seal triggers.
func (pl *PlaneLog) requestSeal() {
	select {
	case pl.sealReq <- struct{}{}:
	default:
	}
}

// requestNotifySealed has the seal loop tell the owner of a seal, for a
// caller that must not wait on the owner. Coalesced: one report covers every
// sealed segment.
func (pl *PlaneLog) requestNotifySealed() {
	select {
	case pl.notifyReq <- struct{}{}:
	default:
	}
}

// notifySealed tells the owner there is a sealed segment to ship. No-op
// for a non-shipping plane.
func (pl *PlaneLog) notifySealed() {
	if pl.pc.Ship && pl.pc.OnSealed != nil {
		pl.pc.OnSealed()
	}
}

// ensureOpenLockedAppMu returns the current open segment, creating a
// fresh one if none exists. Caller must hold appMu.
func (pl *PlaneLog) ensureOpenLockedAppMu(ctx context.Context) (*Segment, error) {
	pl.catMu.RLock()
	open := pl.open
	pl.catMu.RUnlock()
	if open != nil {
		return open, nil
	}

	seq, err := pl.meta.NextSegmentSeq(ctx)
	if err != nil {
		return nil, err
	}
	seg, err := createOpenSegment(ctx, pl.dir, seq, pl.plane, pl.bucket, pl.meta, pl.logger)
	if err != nil {
		return nil, err
	}

	pl.catMu.Lock()
	if pl.open == nil {
		pl.open = seg
		pl.openedAt = time.Now()
		pl.catMu.Unlock()
		return seg, nil
	}
	pl.catMu.Unlock()
	if err := seg.retireOpen(); err != nil {
		pl.logger.Warn("logstore: retire raced new segment", zap.Error(err))
	}
	if err := pl.meta.DeleteSegment(ctx, pl.plane, seq); err != nil {
		pl.logger.Warn("logstore: delete raced new segment row", zap.Error(err))
	}
	pl.catMu.RLock()
	open = pl.open
	pl.catMu.RUnlock()
	return open, nil
}

// sealOpenIfDue seals the current open segment if one exists and is due
// (over SealAge, SealBytes or SealBlocks), or force is set, then reports it
// to ship. A segment that froze but whose seal didn't record is logged and
// reported too, and returns nil: it has moved on, and its ship or the next
// start records it.
func (pl *PlaneLog) sealOpenIfDue(ctx context.Context, force bool) error {
	pl.appMu.Lock()
	sealed, err := pl.sealOpenLockedAppMu(ctx, force)
	pl.appMu.Unlock()
	if sealed {
		pl.notifySealed()
	}
	return err
}

// sealOpenLockedAppMu is sealOpenIfDue for a caller that holds appMu, less
// the report: it returns whether a segment moved on, for the caller to
// report once it no longer holds appMu, since the report can wait on the
// owner's queue.
func (pl *PlaneLog) sealOpenLockedAppMu(ctx context.Context, force bool) (sealed bool, err error) {
	pl.catMu.RLock()
	open := pl.open
	openedAt := pl.openedAt
	pl.catMu.RUnlock()
	if open == nil {
		return false, nil
	}
	if !force {
		if open.Size() < pl.pc.SealBytes && open.Blocks() < pl.pc.SealBlocks && time.Since(openedAt) < pl.pc.SealAge {
			return false, nil
		}
	}

	sealCtx, span := tracing.Start(ctx, "log.seal",
		attribute.String("ingot.log.plane", pl.plane.String()),
		attribute.Int64("ingot.log.segment_bytes", open.Size()),
		attribute.Int("ingot.log.segment_blocks", open.Blocks()),
	)
	err = open.seal(sealCtx, pl.meta)
	tracing.End(span, err)
	if err != nil {
		if open.State() == StateOpen {
			return false, err // still open: the next tick tries again
		}
		// A segment that froze but whose seal wasn't recorded moves on too,
		// so writes go to a new segment. Its ship records the seal first.
		pl.logger.Warn("logstore: seal not recorded; its ship or the next start records it",
			zap.Stringer("plane", pl.plane), zap.Uint64("seq", open.Seq()), zap.Error(err))
	}

	pl.catMu.Lock()
	if pl.open == open {
		pl.open = nil
		pl.sealed = append([]*Segment{open}, pl.sealed...)
	}
	pl.catMu.Unlock()
	return true, nil
}

// Ship ships the plane's sealed segments that are still unshipped, oldest
// first, and stops at the first that fails, returning its error: whatever
// failed it (the upload service, the space's ship authority, the stamp in
// Meta) most likely fails the rest, and the caller's retry starts again from
// it. Segments sealed while it runs are shipped by the next call. Each
// segment's stamp is listed on w and checkpointed before the next ships.
func (pl *PlaneLog) Ship(ctx context.Context, w blockstore.Writes) error {
	if !pl.pc.Ship {
		return nil
	}
	pl.shipMu.Lock()
	defer pl.shipMu.Unlock()
	pl.catMu.RLock()
	var pending []*Segment
	for i := len(pl.sealed) - 1; i >= 0; i-- { // pl.sealed is newest first
		if seg := pl.sealed[i]; !seg.IsShipped() && !seg.IsRetired() {
			pending = append(pending, seg)
		}
	}
	pl.catMu.RUnlock()
	for _, seg := range pending {
		if err := pl.shipOne(ctx, w, seg); err != nil {
			return err
		}
	}
	return nil
}

// shipOne ships one sealed segment. On success it lists the ship's stamp
// on w, with the segment's dead-on-arrival bytes (the stamp also advances
// forge_root_cid for the catalog plane and drops the segment's journaled
// blocks), checkpoints it, then stamps the segment in memory and runs the
// retention sweep. The segment counts as shipped only once its stamp lands:
// retention retires shipped segments, and a retired segment whose stamp
// never landed would leave its journal rows behind for good. A failed stamp
// leaves the segment for the next Ship, which stamps it again without
// shipping it again; a failed Flush leaves it to be shipped again, whose
// blob/add dedups on the provider.
func (pl *PlaneLog) shipOne(ctx context.Context, w blockstore.Writes, seg *Segment) (err error) {
	if seg.IsShipped() || seg.IsRetired() {
		return nil
	}
	ctx, span := tracing.Start(ctx, "log.ship",
		attribute.String("ingot.log.plane", pl.plane.String()),
		attribute.Int64("ingot.log.segment_bytes", seg.Size()),
	)
	defer func() { tracing.End(span, err) }()

	// What the segment holds that is already dead is measured from its local
	// files before it ships, and recorded with the stamp; a failure only
	// leaves it unmeasured.
	deadBytes := seg.deadOnArrival()
	span.SetAttributes(attribute.Int64("ingot.log.dead_bytes", deadBytes))

	if !seg.flushed {
		// Record a seal that failed to record before shipping: a ship would
		// stamp a row still open, with no sha256 for a release to find. A
		// no-op once recorded.
		if err := seg.seal(ctx, pl.meta); err != nil {
			return fmt.Errorf("logstore: record %s segment %d seal: %w", pl.plane, seg.Seq(), err)
		}
		if err := pl.recordStripes(ctx, seg); err != nil {
			return err
		}
		indexDigest, err := pl.pc.Flush(ctx, seg)
		if err != nil {
			return fmt.Errorf("logstore: ship %s segment %d: %w", pl.plane, seg.Seq(), err)
		}
		seg.flushed, seg.flushedIndex, seg.flushedAt = true, indexDigest, time.Now().Unix()
	}
	shippedAt := seg.flushedAt
	if err := pl.meta.MarkSegmentShipped(ctx, w, pl.plane, seg.Seq(), shippedAt, seg.flushedIndex, deadBytes, seg.OpRoots()); err != nil {
		return fmt.Errorf("logstore: mark %s segment %d shipped: %w", pl.plane, seg.Seq(), err)
	}
	if err := w.Checkpoint(ctx); err != nil {
		// The segment is on Forge; only its stamp failed to commit.
		return fmt.Errorf("logstore: commit %s segment %d shipped: %w", pl.plane, seg.Seq(), err)
	}
	seg.markShipped(shippedAt)
	pl.runRetention(ctx)
	return nil
}

// recordStripes writes on seg's row the stripes its Flush is about to store,
// when the plane has a Stripes hook and the hook names any. It runs before
// every Flush: a Flush that is interrupted has stored only what the row
// names, so DeleteBucket can remove it.
func (pl *PlaneLog) recordStripes(ctx context.Context, seg *Segment) error {
	if pl.pc.Stripes == nil {
		return nil
	}
	car, index, err := pl.pc.Stripes(seg)
	if err != nil {
		return fmt.Errorf("logstore: stripes of %s segment %d: %w", pl.plane, seg.Seq(), err)
	}
	if len(car) == 0 {
		return nil
	}
	if err := pl.meta.MarkSegmentStripes(ctx, pl.plane, seg.Seq(), car, index); err != nil {
		return fmt.Errorf("logstore: record %s segment %d stripes: %w", pl.plane, seg.Seq(), err)
	}
	return nil
}

// runRetention retires shipped segments beyond the Retain window: unlinks
// their files, drops them off the read tier, and stamps their rows retired.
// The rows stay as the record of what each segment registered in the
// bucket's space. A non-shipping plane is never retired.
func (pl *PlaneLog) runRetention(ctx context.Context) {
	if !pl.pc.Ship {
		return
	}

	pl.catMu.RLock()
	sealed := make([]*Segment, len(pl.sealed))
	copy(sealed, pl.sealed)
	pl.catMu.RUnlock()

	var toRetire []*Segment
	shippedSeen := 0
	for _, seg := range sealed {
		if !seg.IsShipped() || seg.IsRetired() {
			continue
		}
		shippedSeen++
		if shippedSeen <= pl.pc.Retain {
			continue
		}
		toRetire = append(toRetire, seg)
	}

	for _, seg := range toRetire {
		if err := seg.retire(); err != nil {
			pl.logger.Warn("logstore: retire",
				zap.Stringer("plane", pl.plane), zap.Uint64("seq", seg.Seq()), zap.Error(err))
		}
	}

	pl.catMu.Lock()
	var keep, remove []*Segment
	for _, seg := range pl.sealed {
		if seg.IsRetired() {
			remove = append(remove, seg)
		} else {
			keep = append(keep, seg)
		}
	}
	pl.sealed = keep
	pl.catMu.Unlock()

	now := time.Now().Unix()
	for _, seg := range remove {
		if err := pl.meta.RetireSegment(ctx, pl.plane, seg.Seq(), now); err != nil {
			pl.logger.Warn("logstore: retire segment row",
				zap.Stringer("plane", pl.plane), zap.Uint64("seq", seg.Seq()), zap.Error(err))
		}
	}
}

// sealTickerLoop wakes periodically and seals the open segment when due,
// and services explicit seal requests.
func (pl *PlaneLog) sealTickerLoop() {
	defer pl.wg.Done()
	interval := pl.pc.SealAge / 4
	if interval < 100*time.Millisecond {
		interval = 100 * time.Millisecond
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-pl.closing:
			return
		case <-t.C:
			if err := pl.sealOpenIfDue(context.Background(), false); err != nil {
				pl.logger.Warn("logstore: tick seal", zap.Stringer("plane", pl.plane), zap.Error(err))
			}
		case <-pl.notifyReq:
			pl.notifySealed()
		case <-pl.sealReq:
			if err := pl.sealOpenIfDue(context.Background(), false); err != nil {
				pl.logger.Warn("logstore: req seal", zap.Stringer("plane", pl.plane), zap.Error(err))
			}
		}
	}
}
