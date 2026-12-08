package blockstore

import (
	"context"

	block "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
)

// OpRoot ties a single batch of block writes to the bucket Root
// they collectively materialize. Every AppendBatch on a Log
// records exactly one OpRoot; the flush pipeline replays these
// to advance per-bucket forge_root_cid as segments ship.
type OpRoot struct {
	// Bucket is the bucket whose Root this batch advances.
	Bucket string
	// Root is the new MST root the batch produces.
	Root cid.Cid
}

// SegmentBlob is a blob a catalog segment's ship stores in its bucket's
// space, the segment's CAR or its sharded-dag-index blob. Stripe is the
// multihash of S when the segment's row records the blob as stored as a
// stripe, which S alone names: Digest can be empty then. Stripe is empty for
// a blob stored through /blob/add, which Digest names.
type SegmentBlob struct {
	Digest multihash.Multihash
	Stripe multihash.Multihash
}

// BlockLoc points at a block's payload bytes inside a CAR file —
// the byte offset of the frame and the frame length. Logs
// populate one entry per block at append time; consumers (most
// notably the flush path that builds a ShardedDagIndexView) read
// the entries to avoid rescanning the file.
// TODO(forrest): replace Offset and Length with Start and End to
// align with libforge semantics
type BlockLoc struct {
	Offset uint64
	Length uint64
}

// Plane identifies a segment's block plane. The log is now a single-plane
// pipeline: object bodies are streamed to their providers per-blob, so the
// only journaled plane is the catalog.
//
//   - PlaneCatalog: the dag-cbor MST nodes and ObjectManifests that describe a
//     bucket's namespace and how to reconstruct each object.
//
// The Plane type and its parameter on the Meta/uploader seams are retained so
// segment metadata stays self-describing and a second plane could be
// reintroduced without reshaping those interfaces.
type Plane int

const (
	// PlaneCatalog is the MST/manifest (dag-cbor) plane.
	PlaneCatalog Plane = iota
)

// Planes is the canonical iteration order over the planes.
var Planes = [...]Plane{PlaneCatalog}

// String renders a Plane for logs and filenames.
func (p Plane) String() string {
	switch p {
	case PlaneCatalog:
		return "catalog"
	default:
		return "unknown"
	}
}

// Writes lists statements for the commit of the task a log operation runs
// in, as a taskrunner.Exec does. A ship records each segment on it once the
// segment is on Forge, and checkpoints before it ships the next, so a
// shipped segment is never left unrecorded.
type Writes interface {
	// Write adds a statement to the task's write list.
	Write(ctx context.Context, sql string, args ...any) error
	// Checkpoint commits the writes listed so far.
	Checkpoint(ctx context.Context) error
}

// Log is the journaling tier — an append-only block store with
// three levels of durability:
//
//   - Hot:  the open segment. AppendBatch fsyncs the batch into
//     the segment's CAR + ops sidecar before returning, so a
//     successful AppendBatch is durable on local disk before any
//     acked write becomes visible to clients.
//   - Warm: sealed segments retained on local disk. Reads hit
//     them via Get newest-first; Append never touches them.
//   - Cold: segments flushed off-host (to Forge in production).
//     Out of scope for the Log interface — the implementation
//     manages the flush pipeline outside this contract.
//
// Get is the seam Layered uses to consult the journal before
// falling through to the network base — it returns ErrNotFound
// when no local segment holds the requested CID. Close drains
// the flush pipeline at process shutdown.
//
// AppendBatch fsyncs one S3 op's catalog blocks (dag-cbor MST nodes +
// ObjectManifest) plus the op-root record into the open segment before
// returning, so a successful append is locally durable before the bucket Root
// is allowed to advance. Object-body blobs do not flow through the log — they
// are streamed to their providers per-blob before the manifest commits.
// It returns the seq of the segment the batch went into, which the commit
// journals the blocks under until that segment ships.
//
// Implemented by *logstore.Store.
type Log interface {
	AppendBatch(ctx context.Context, catalogBlocks []block.Block, opRoot OpRoot) (segment uint64, err error)
	Get(ctx context.Context, c cid.Cid) (block.Block, error)
	Close(ctx context.Context) error
}

// Appended is one committed batch as the log took it: the catalog blocks and
// the segment they went into. The commit journals the blocks in Postgres
// under that segment until it ships (registry.RootCommit.Journal), so a copy
// of Postgres holds every block the host's disk alone would otherwise hold.
type Appended struct {
	// Segment is the seq of the log segment the batch was appended to.
	Segment uint64
	// Blocks are the batch's catalog blocks, in append order. Empty when the
	// new root reuses only blocks an earlier batch wrote.
	Blocks []block.Block
}
