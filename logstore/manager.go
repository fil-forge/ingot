package logstore

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	block "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
	"go.uber.org/zap"

	"github.com/fil-forge/ingot/blockstore"
)

// Manager is the per-bucket catalog log: one [Store] per bucket, each rooted
// under its own directory, so a sealed segment holds exactly one bucket's
// MST/manifest blocks and ships to that bucket's Forge space.
//
// Manager implements [blockstore.Log], so the write path (bucketop's
// OpStaging) and the layered read tier hold it exactly as they held the
// single global Store:
//
//   - AppendBatch routes to the bucket named by the op-root, lazily opening
//     that bucket's Store on first write.
//   - Get consults every open bucket store (their in-memory segment indexes)
//     and returns the first hit — reads carry no bucket context today, so
//     the lookup is linear in open buckets. Threading the bucket into the
//     read path is the follow-up that removes this scan.
//   - Close shuts every bucket store down.
type Manager struct {
	dir      string
	meta     Meta
	catalog  PlaneConfig
	flushFor func(bucket string) FlushFunc
	logger   *zap.Logger

	// sealMu guards onSealed and held.
	sealMu sync.Mutex
	// onSealed is told of each bucket with a sealed segment to ship; nil
	// until OnSealed sets it.
	onSealed func(bucket string)
	// held are the buckets whose seals came before onSealed was set.
	held []string

	mu     sync.Mutex
	stores map[string]*Store
	closed bool
}

// Compile-time assertion: the Manager stands where the single Store stood.
var _ blockstore.Log = (*Manager)(nil)

// ManagerConfig wires a Manager. Defaults follow Config's.
type ManagerConfig struct {
	// Dir is the on-disk root; bucket b's segments live under <Dir>/<b>/.
	// Created if missing.
	Dir string

	// Meta is the persistence backing for segment metadata, shared by every
	// bucket store (rows are stamped with their bucket). Required.
	Meta Meta

	// Catalog is the pipeline template applied to every bucket's store.
	// Its Flush field is ignored — the per-bucket flush comes from FlushFor.
	Catalog PlaneConfig

	// FlushFor returns the ship closure for one bucket's sealed segments
	// (resolving the bucket's Forge space at ship time). Required when
	// Catalog.Ship is true; ignored otherwise.
	FlushFor func(bucket string) FlushFunc

	// Logger is optional; defaults to zap.NewNop().
	Logger *zap.Logger
}

// OpenManager initializes the per-bucket log root and re-opens every bucket
// that left segments behind — the union of on-disk bucket directories,
// buckets with segment rows and buckets with journaled catalog blocks — so
// unshipped sealed segments are reported to ship (OnSealed), and segments
// whose files are gone are rebuilt from the journal, at startup instead of at
// the bucket's next write. Before any of that it moves the segment seq
// allocator past every seq on disk: Meta restored from a point behind the
// disk would otherwise hand out a seq a segment file already holds.
func OpenManager(ctx context.Context, cfg ManagerConfig) (*Manager, error) {
	if cfg.Dir == "" {
		return nil, errors.New("logstore: manager: Dir is required")
	}
	if cfg.Meta == nil {
		return nil, errors.New("logstore: manager: Meta is required")
	}
	if cfg.Catalog.Ship && cfg.FlushFor == nil {
		return nil, errors.New("logstore: manager: FlushFor is required when Catalog.Ship is true")
	}
	if cfg.Logger == nil {
		cfg.Logger = zap.NewNop()
	}
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, fmt.Errorf("logstore: manager: mkdir %s: %w", cfg.Dir, err)
	}

	m := &Manager{
		dir:      cfg.Dir,
		meta:     cfg.Meta,
		catalog:  cfg.Catalog,
		flushFor: cfg.FlushFor,
		logger:   cfg.Logger,
		stores:   map[string]*Store{},
	}

	buckets := map[string]struct{}{}
	entries, err := os.ReadDir(cfg.Dir)
	if err != nil {
		return nil, fmt.Errorf("logstore: manager: scan %s: %w", cfg.Dir, err)
	}
	var maxSeq uint64
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		buckets[e.Name()] = struct{}{}
		seq, err := maxSegmentSeq(filepath.Join(cfg.Dir, e.Name(), blockstore.PlaneCatalog.String()))
		if err != nil {
			return nil, err
		}
		maxSeq = max(maxSeq, seq)
	}
	if maxSeq > 0 {
		if err := cfg.Meta.EnsureSegmentSeqAbove(ctx, maxSeq); err != nil {
			return nil, fmt.Errorf("logstore: manager: move segment seq past %d: %w", maxSeq, err)
		}
	}
	fromMeta, err := cfg.Meta.ListSegmentBuckets(ctx, blockstore.PlaneCatalog)
	if err != nil {
		return nil, fmt.Errorf("logstore: manager: list segment buckets: %w", err)
	}
	fromJournal, err := cfg.Meta.JournalBuckets(ctx)
	if err != nil {
		return nil, fmt.Errorf("logstore: manager: list journal buckets: %w", err)
	}
	for _, b := range append(fromMeta, fromJournal...) {
		buckets[b] = struct{}{}
	}

	for b := range buckets {
		if _, err := m.logFor(ctx, b); err != nil {
			_ = m.Close(ctx)
			return nil, fmt.Errorf("logstore: manager: recover bucket %q: %w", b, err)
		}
	}
	return m, nil
}

// OnSealed sets fn to be told when a bucket's log has a sealed segment to
// ship (PlaneConfig.OnSealed); the owner then calls ShipBucket. The seals
// reported before, those of the buckets the open recovered among them, are
// held and told to fn now. Call it once. Seals are reported only when
// Catalog.Ship is set.
func (m *Manager) OnSealed(fn func(bucket string)) {
	m.sealMu.Lock()
	held := m.held
	m.onSealed, m.held = fn, nil
	m.sealMu.Unlock()
	for _, bucket := range held {
		fn(bucket)
	}
}

// sealed tells the owner of a seal in bucket's log, or holds it until there
// is one.
func (m *Manager) sealed(bucket string) {
	m.sealMu.Lock()
	fn := m.onSealed
	if fn == nil {
		m.held = append(m.held, bucket)
	}
	m.sealMu.Unlock()
	if fn != nil {
		fn(bucket)
	}
}

// logFor returns bucket's log, opening it (with recovery) on first use.
func (m *Manager) logFor(ctx context.Context, bucket string) (blockstore.Log, error) {
	if err := validBucketDir(bucket); err != nil {
		return nil, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, errors.New("logstore: manager: closed")
	}
	if s, ok := m.stores[bucket]; ok {
		return s, nil
	}

	pc := m.catalog
	pc.Flush, pc.OnSealed = nil, nil
	if pc.Ship {
		pc.Flush = m.flushFor(bucket)
		pc.OnSealed = func() { m.sealed(bucket) }
	}
	s, err := Open(ctx, Config{
		Dir:     filepath.Join(m.dir, bucket),
		Bucket:  bucket,
		Meta:    m.meta,
		Catalog: pc,
		Logger:  m.logger.With(zap.String("bucket", bucket)),
	})
	if err != nil {
		return nil, fmt.Errorf("logstore: manager: open log for %q: %w", bucket, err)
	}
	m.stores[bucket] = s
	return s, nil
}

// AppendBatch routes the batch to the log of the bucket named by the
// op-root (every batch belongs to exactly one bucket — OpStaging tags it),
// and returns the seq of the segment it went into.
func (m *Manager) AppendBatch(ctx context.Context, catalogBlocks []block.Block, opRoot blockstore.OpRoot) (uint64, error) {
	if opRoot.Bucket == "" {
		return 0, errors.New("logstore: manager: AppendBatch: opRoot.Bucket must be set")
	}
	log, err := m.logFor(ctx, opRoot.Bucket)
	if err != nil {
		return 0, err
	}
	return log.AppendBatch(ctx, catalogBlocks, opRoot)
}

// Get returns the catalog block holding c from whichever open bucket store
// has it, or blockstore.ErrNotFound. Reads carry no bucket context, so this
// is a linear scan over open stores' in-memory indexes.
func (m *Manager) Get(ctx context.Context, c cid.Cid) (block.Block, error) {
	m.mu.Lock()
	stores := make([]*Store, 0, len(m.stores))
	for _, s := range m.stores {
		stores = append(stores, s)
	}
	m.mu.Unlock()

	for _, s := range stores {
		b, err := s.Get(ctx, c)
		if err == nil {
			return b, nil
		}
		if !errors.Is(err, blockstore.ErrNotFound) {
			return nil, err
		}
	}
	return nil, blockstore.ErrNotFound
}

// ShipBucket ships bucket's sealed segments still unshipped, oldest first,
// stopping at the first that fails, recording each on w (PlaneLog.Ship).
func (m *Manager) ShipBucket(ctx context.Context, bucket string, w blockstore.Writes) error {
	log, err := m.logFor(ctx, bucket)
	if err != nil {
		return err
	}
	return log.(*Store).Ship(ctx, w)
}

// Close shuts down every bucket store (sealing open segments). The manager
// is unusable afterwards.
func (m *Manager) Close(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil
	}
	m.closed = true

	var errs []error
	for bucket, s := range m.stores {
		if err := s.Close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("close log for %q: %w", bucket, err))
		}
	}
	m.stores = nil
	if len(errs) > 0 {
		return fmt.Errorf("logstore: manager: %v", errs)
	}
	return nil
}

// QuiesceBucketLog seals bucket's open segment and closes its store, so no
// segment seals while ShippedSegmentBlobs reads the rows afterwards. A
// ship runs only when its owner calls ShipBucket, and DeleteBucket's owner
// runs none meanwhile, so the rows are final. The closed store reopens
// lazily on the bucket's next use, so a delete that fails downstream leaves
// the log writable.
func (m *Manager) QuiesceBucketLog(ctx context.Context, bucket string) error {
	if err := validBucketDir(bucket); err != nil {
		return err
	}
	m.mu.Lock()
	s, ok := m.stores[bucket]
	delete(m.stores, bucket)
	m.mu.Unlock()
	if !ok {
		return nil
	}
	if err := s.Close(ctx); err != nil {
		return fmt.Errorf("logstore: manager: quiesce log for %q: %w", bucket, err)
	}
	return nil
}

// ShippedSegmentBlobs returns every blob the bucket's unretired catalog
// segments may have registered in its space: each shipped segment's CAR and
// its sharded-dag-index blob, plus the CAR of any sealed-but-unshipped
// segment (a flush aborted between the CAR's blob/add and the shipped stamp
// leaves that registration behind; releasing an unregistered blob is a
// no-op, so over-listing is safe). A blob the segment's row records as a
// stripe is listed with that stripe, and so is the index stripe of a segment
// that has not shipped, which an aborted flush may have stored. DeleteBucket
// must release them all before the space itself can be deleted — the tenant
// service refuses to delete a space that still holds registrations. Retired
// segments registered blobs too; ReleaseRetiredSegments releases those. Call
// QuiesceBucketLog first so no ship is in flight while this reads.
func (m *Manager) ShippedSegmentBlobs(ctx context.Context, bucket string) ([]blockstore.SegmentBlob, error) {
	rows, err := m.meta.ListSegments(ctx, blockstore.PlaneCatalog, bucket)
	if err != nil {
		return nil, fmt.Errorf("logstore: manager: list segments for %q: %w", bucket, err)
	}
	var out []blockstore.SegmentBlob
	for _, r := range rows {
		blobs, err := registeredBlobs(r)
		if err != nil {
			return nil, err
		}
		out = append(out, blobs...)
	}
	return out, nil
}

// ReleaseRetiredSegments hands release every blob each of bucket's retired
// catalog segments may have registered in its space, by the
// rule ShippedSegmentBlobs follows, and deletes the segment's row once
// release has returned for all of them. Retired rows accumulate for as long as
// the bucket lives, so DeleteBucket releases them here, where its progress is
// kept: a delete that fails partway resumes at the first segment it had not
// finished, rather than releasing every earlier one again. The rows are
// nothing the bucket reads once its root is empty (a retired segment's blocks
// resolve through shard_inclusions, not its row). Call QuiesceBucketLog first.
func (m *Manager) ReleaseRetiredSegments(ctx context.Context, bucket string, release func(blockstore.SegmentBlob) error) error {
	rows, err := m.meta.ListRetiredSegments(ctx, blockstore.PlaneCatalog, bucket)
	if err != nil {
		return fmt.Errorf("logstore: manager: list retired segments for %q: %w", bucket, err)
	}
	for _, r := range rows {
		blobs, err := registeredBlobs(r)
		if err != nil {
			return err
		}
		for _, b := range blobs {
			if err := release(b); err != nil {
				return fmt.Errorf("logstore: manager: release retired segment %d for %q: %w", r.Seq, bucket, err)
			}
		}
		if err := m.meta.DeleteSegment(ctx, r.Plane, r.Seq); err != nil {
			return fmt.Errorf("logstore: manager: delete retired segment %d for %q: %w", r.Seq, bucket, err)
		}
	}
	return nil
}

// registeredBlobs returns the blobs segment r may have registered in its
// bucket's space: a sealed segment's CAR, and its index blob once shipped or
// once its row names the stripe a ship stores it as.
func registeredBlobs(r SegmentMeta) ([]blockstore.SegmentBlob, error) {
	if r.State != StateSealed || len(r.SHA256) == 0 {
		return nil, nil
	}
	carDigest, err := multihash.Encode(r.SHA256, multihash.SHA2_256)
	if err != nil {
		return nil, fmt.Errorf("logstore: manager: encode segment %d sha: %w", r.Seq, err)
	}
	out := []blockstore.SegmentBlob{{Digest: carDigest, Stripe: r.CARStripe}}
	if len(r.IndexStripe) > 0 || (r.ShippedAt != 0 && len(r.IndexDigest) > 0) {
		out = append(out, blockstore.SegmentBlob{Digest: r.IndexDigest, Stripe: r.IndexStripe})
	}
	return out, nil
}

// RemoveBucketLog deletes bucket's log entirely: closes its store (dropping
// queued-but-unshipped segments — a deleted bucket's history has nowhere to
// ship), unlinks its directory, and removes its segment rows, retired ones
// included. Used by DeleteBucket after the registry row is gone, and by a
// create, ahead of its row, to clear what a deleted bucket of the name left.
func (m *Manager) RemoveBucketLog(ctx context.Context, bucket string) error {
	if err := validBucketDir(bucket); err != nil {
		return err
	}

	m.mu.Lock()
	s, ok := m.stores[bucket]
	delete(m.stores, bucket)
	m.mu.Unlock()

	if ok {
		if err := s.Close(ctx); err != nil {
			return fmt.Errorf("logstore: manager: close log for %q: %w", bucket, err)
		}
	}
	if err := os.RemoveAll(filepath.Join(m.dir, bucket)); err != nil {
		return fmt.Errorf("logstore: manager: remove log dir for %q: %w", bucket, err)
	}
	rows, err := m.meta.ListSegments(ctx, blockstore.PlaneCatalog, bucket)
	if err != nil {
		return fmt.Errorf("logstore: manager: list segments for %q: %w", bucket, err)
	}
	retired, err := m.meta.ListRetiredSegments(ctx, blockstore.PlaneCatalog, bucket)
	if err != nil {
		return fmt.Errorf("logstore: manager: list retired segments for %q: %w", bucket, err)
	}
	for _, r := range append(rows, retired...) {
		if err := m.meta.DeleteSegment(ctx, r.Plane, r.Seq); err != nil {
			return fmt.Errorf("logstore: manager: delete segment %d for %q: %w", r.Seq, bucket, err)
		}
	}
	return nil
}

// maxSegmentSeq returns the highest segment seq any file in a plane's
// segment directory is named for, or 0 when it holds none or doesn't exist.
func maxSegmentSeq(dir string) (uint64, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("logstore: manager: scan %s: %w", dir, err)
	}
	var top uint64
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasPrefix(name, "seg-") {
			continue
		}
		stem, _, _ := strings.Cut(strings.TrimPrefix(name, "seg-"), ".")
		if seq, err := strconv.ParseUint(stem, 10, 64); err == nil {
			top = max(top, seq)
		}
	}
	return top, nil
}

// validBucketDir guards the bucket-name-as-directory mapping. S3 bucket
// names (validated at the protocol layer) never trip this; it exists so a
// crafted name can never escape the manager's root.
func validBucketDir(bucket string) error {
	if bucket == "" || bucket == "." || bucket == ".." ||
		strings.ContainsAny(bucket, `/\`) {
		return fmt.Errorf("logstore: manager: invalid bucket name %q", bucket)
	}
	return nil
}
