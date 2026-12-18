package blockstore

import (
	"context"
	"errors"
	"io"

	"github.com/fil-forge/ucantone/did"
	block "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	mh "github.com/multiformats/go-multihash"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/fil-forge/ingot/internal/tracing"
)

// Layered is the production ReadStore. It reads the two kinds of block through
// separate methods, so neither is looked up where it is never stored:
//
//   - GetBlock and Get read catalog blocks (manifests, MST nodes): the base's
//     in-memory cache when it has one (*Cached), then the local LSM log, then
//     the base blockstore (typically *Forge, which resolves locations through
//     its Locator and reads the bytes from piri). A block read from the log
//     is cached, and so is one a commit appends (CacheBlock), so the tree's
//     upper nodes, which every commit to a bucket reads, are read from disk
//     once. Get CBOR-decodes what GetBlock fetches.
//   - OpenBlob and OpenBlobRange read object-body blobs: the local blob copies
//     (the BlobCache, holding copies of blobs written here, kept until evicted
//     or released; network reads do not fill them), then the base.
//
// Layered has no Put: body blobs stream to their providers from the write path;
// catalog blocks flow through bucketop.Tx → OpStaging → Log.AppendBatch.
type Layered struct {
	local BlobReader // local blob copies; may be nil (then skipped)
	log   Log
	base  BlockReader
	// cache is base's in-memory block cache, nil when base has none.
	cache blockCache
	// blobReads counts body-blob reads by the tier that served them; nil
	// until CountBlobReads.
	blobReads metric.Int64Counter
}

// NewLayered wires the local blob copies and the log in front of a base
// blockstore. local may be nil.
func NewLayered(local BlobReader, log Log, base BlockReader) *Layered {
	l := &Layered{local: local, log: log, base: base}
	l.cache, _ = base.(blockCache)
	return l
}

// blockCache is the in-memory cache of a base reader that has one (*Cached).
type blockCache interface {
	GetCachedBlock(k cid.Cid) (block.Block, bool)
	CacheBlock(blk block.Block)
}

// CacheBlock caches a catalog block, as one a commit has appended to the
// log: the next commit to the bucket starts from the root among them.
func (l *Layered) CacheBlock(blk block.Block) {
	if l.cache != nil {
		l.cache.CacheBlock(blk)
	}
}

// CountBlobReads reports every body-blob read through meter as
// ingot.local_blobs.reads, with a tier attribute naming where it was served
// from (local or network), so the local hit ratio can be watched. Call it
// before the first read.
func (l *Layered) CountBlobReads(meter metric.Meter) error {
	c, err := meter.Int64Counter("ingot.local_blobs.reads", metric.WithUnit("{read}"),
		metric.WithDescription("Body-blob reads, by the tier that served them (local or network)"))
	if err != nil {
		return err
	}
	l.blobReads = c
	return nil
}

var (
	blobReadLocal   = metric.WithAttributes(attribute.String("tier", "local"))
	blobReadNetwork = metric.WithAttributes(attribute.String("tier", "network"))
)

// countBlobRead records one body-blob read on the request's span and, when
// enabled, on the reads counter.
func (l *Layered) countBlobRead(ctx context.Context, src tracing.ReadSource, tier metric.AddOption) {
	tracing.CountRead(ctx, src)
	if l.blobReads != nil {
		l.blobReads.Add(ctx, 1, tier)
	}
}

// Get fetches a CBOR-encoded value at c and decodes it into out.
// Same read order as GetBlock (log → base) — the decoder
// fetches via GetBlock under the hood, with the space bound into the
// adapter (cbor-gen's interface is space-less; see CborStore).
func (l *Layered) Get(ctx context.Context, space did.DID, c cid.Cid, out any) error {
	return CborStore(layeredAsBlockstore{l, space}).Get(ctx, c, out)
}

// GetBlock fetches a catalog block: log → base. Only the network base
// consults the space; the log is content-addressed.
//
// The local blob copies cannot be read here: they hold only body blobs, and a
// lookup there for any other CID is a failed open, which leaves a negative
// dentry in the kernel for every CID read.
func (l *Layered) GetBlock(ctx context.Context, space did.DID, c cid.Cid) (blk block.Block, retErr error) {
	// Blocks are content-addressed, so a cached one is the block wherever
	// it is stored.
	if l.cache != nil {
		if b, ok := l.cache.GetCachedBlock(c); ok {
			tracing.CountRead(ctx, tracing.BlockCache)
			return b, nil
		}
	}
	if l.log != nil {
		b, err := l.log.Get(ctx, c)
		if err == nil {
			tracing.CountRead(ctx, tracing.BlockLog)
			l.CacheBlock(b)
			return b, nil
		}
		if !errors.Is(err, ErrNotFound) {
			return nil, err
		}
	}
	return l.base.GetBlock(ctx, space, c)
}

// OpenBlob streams an object-body blob by digest: the local copy first (the
// read-after-write floor), then the network base (after eviction). The log is
// skipped — it only ever holds catalog blocks, never body blobs. A base that
// doesn't implement BlobReader is treated as a miss. Returns ErrNotFound if no
// tier has the blob.
func (l *Layered) OpenBlob(ctx context.Context, space did.DID, digest mh.Multihash) (io.ReadCloser, error) {
	if l.local != nil {
		rc, err := l.local.OpenBlob(ctx, space, digest)
		if err == nil {
			l.countBlobRead(ctx, tracing.BlobLocal, blobReadLocal)
			return rc, nil
		}
		if !errors.Is(err, ErrNotFound) {
			return nil, err
		}
	}
	if br, ok := l.base.(BlobReader); ok {
		rc, err := br.OpenBlob(ctx, space, digest)
		if err == nil {
			l.countBlobRead(ctx, tracing.BlobNetwork, blobReadNetwork)
		}
		return rc, err
	}
	return nil, ErrNotFound
}

// OpenBlobRange streams stored bytes [start, end] (inclusive) of a body blob with the
// same tiering as OpenBlob: the local copy first, then the network base. A tier that
// implements only BlobReader is served through OpenBlob with the prefix
// discarded (OpenBlobRangeOf).
func (l *Layered) OpenBlobRange(ctx context.Context, space did.DID, digest mh.Multihash, start, end int64) (io.ReadCloser, error) {
	if l.local != nil {
		rc, err := OpenBlobRangeOf(ctx, l.local, space, digest, start, end)
		if err == nil {
			l.countBlobRead(ctx, tracing.BlobLocal, blobReadLocal)
			return rc, nil
		}
		if !errors.Is(err, ErrNotFound) {
			return nil, err
		}
	}
	if br, ok := l.base.(BlobReader); ok {
		rc, err := OpenBlobRangeOf(ctx, br, space, digest, start, end)
		if err == nil {
			l.countBlobRead(ctx, tracing.BlobNetwork, blobReadNetwork)
		}
		return rc, err
	}
	return nil, ErrNotFound
}

// layeredAsBlockstore lifts Layered into a BaseStore for the
// CborStore wrapper, with the read's space bound in. Internal-only —
// exists so the CBOR decoder reuses Layered's fallthrough order (and
// reaches the network with the right space) rather than going around
// them.
type layeredAsBlockstore struct {
	inner *Layered
	space did.DID
}

func (a layeredAsBlockstore) Get(ctx context.Context, c cid.Cid) (block.Block, error) {
	return a.inner.GetBlock(ctx, a.space, c)
}

// Put is unused: Layered is read-only, but BaseStore (= cbor
// IpldBlockstore) requires it. The CBOR codec only ever invokes
// Get on this adapter, so this stays a no-op.
func (a layeredAsBlockstore) Put(_ context.Context, _ block.Block) error { return nil }

// Compile-time assertion: Layered is the production ReadStore.
var _ ReadStore = (*Layered)(nil)
