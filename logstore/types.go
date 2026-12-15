package logstore

import (
	"context"

	block "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"

	"github.com/fil-forge/ingot/blockstore"
)

// State describes the lifecycle stage of a segment. A segment is open
// (its plane's current append target) or sealed (closed for writes).
// There is no "flushed" state: shipping is tracked via the ShippedAt
// timestamp, and a plane may be configured never to ship at all (its
// segments stay sealed-and-local forever).
type State int

const (
	// StateOpen means the segment is its plane's current append target.
	// Exactly one segment per plane is in this state at a time.
	StateOpen State = iota
	// StateSealed means the segment is closed for writes. It may ship and
	// retire; a sealed segment stays sealed until it retires off disk.
	StateSealed
)

// String renders State for logs.
func (s State) String() string {
	switch s {
	case StateOpen:
		return "open"
	case StateSealed:
		return "sealed"
	default:
		return "unknown"
	}
}

// ParseState is the inverse of State.String. Unknown strings yield
// StateOpen and ok=false, matching what we want at the SQL boundary.
func ParseState(s string) (State, bool) {
	switch s {
	case "open":
		return StateOpen, true
	case "sealed":
		return StateSealed, true
	default:
		return StateOpen, false
	}
}

// SegmentMeta is the persistence-layer view of a single-plane segment.
// Recovery uses it to enumerate a bucket's segments. Each segment belongs
// to exactly one plane and — since the log is segregated per bucket — to
// exactly one bucket, whose space its CAR ships to.
type SegmentMeta struct {
	Seq    uint64
	Plane  blockstore.Plane
	Bucket string
	State  State

	SealedAt int64

	// Size + seal-time sha256 of this segment's CAR.
	Size   int64
	SHA256 []byte

	// ShippedAt is the unix-seconds high-water mark: when this segment's
	// CAR shipped to Forge, or 0 if not (yet) shipped. A non-shipping
	// plane stays 0 forever.
	ShippedAt int64

	// IndexDigest is the multihash of the shipped sharded-dag-index blob.
	// Non-nil exactly when the ship registered blobs in the bucket's space
	// (the CAR + this index) — the registrations DeleteBucket must release.
	IndexDigest multihash.Multihash

	// CARStripe and IndexStripe are the multihashes of the stripes the
	// segment's CAR and its index blob are stored as, recorded before a ship
	// sends anything. Both are nil for a segment whose ship stores blobs.
	// They are what DeleteBucket removes, so a ship interrupted at any point
	// leaves nothing the row does not name.
	CARStripe, IndexStripe multihash.Multihash

	// DeadBytes is how much of this segment was dead on arrival, recorded
	// when it shipped: the bytes of its blocks that its last op-root no
	// longer reached. -1 when it wasn't measured. Meaningful only once
	// ShippedAt is set.
	DeadBytes int64

	// RetiredAt is when retention unlinked this segment's files (unix
	// seconds), or 0 while it is still on disk. A retired segment keeps its
	// row: its blobs stay registered in the bucket's space until
	// DeleteBucket releases them.
	RetiredAt int64

	// OpRoots are the per-batch (bucket, root) records. Populated only
	// for catalog-plane segments — op-roots are MST roots.
	OpRoots []blockstore.OpRoot
}

// Meta is the persistence backing for the catalog log's segment lifecycle.
// NextSegmentSeq draws from a single globally-unique allocator. The
// production implementation is *registry.Postgres; tests use an in-memory
// fake. Logstore never touches SQL directly.
type Meta interface {
	// NextSegmentSeq returns a fresh, globally-unique, monotonic segment
	// id, which InsertSegmentOpen then records.
	NextSegmentSeq(ctx context.Context) (uint64, error)

	// InsertSegmentOpen records that segment seq has just been opened for
	// plane by bucket's log. Idempotent: an existing row in any state is
	// left alone.
	InsertSegmentOpen(ctx context.Context, plane blockstore.Plane, seq uint64, bucket string) error

	// MarkSegmentSealed transitions a segment from open to sealed in one
	// transaction: records the CAR size+sha and inserts the per-segment
	// op-root rows. opRoots are applied in slice order (each gets
	// seq_within = i).
	MarkSegmentSealed(ctx context.Context, plane blockstore.Plane, seq uint64, sealedAt int64,
		size int64, sha []byte, opRoots []blockstore.OpRoot) error

	// MarkSegmentShipped lists on w the writes that record this segment's
	// CAR as shipped to Forge: shipped_at and the segment's dead-on-arrival
	// bytes (negative when they weren't measured), the advance of
	// forge_root_cid in ingot.buckets for every op-root recorded against
	// this segment (catalog roots are the MST roots durable on Forge), and
	// the drop of its journaled blocks. The caller checkpoints them.
	MarkSegmentShipped(ctx context.Context, w blockstore.Writes, plane blockstore.Plane, seq uint64, shippedAt int64, indexDigest multihash.Multihash, deadBytes int64, opRoots []blockstore.OpRoot) error

	// MarkSegmentStripes records the stripes a ship is about to store the
	// segment's CAR and its index blob as. A ship calls it on every attempt,
	// with the same values each time.
	MarkSegmentStripes(ctx context.Context, plane blockstore.Plane, seq uint64, car, index multihash.Multihash) error

	// DeleteSegment removes a segment row (cascades to op-root rows).
	DeleteSegment(ctx context.Context, plane blockstore.Plane, seq uint64) error

	// RetireSegment stamps retired_at on a segment row once its on-disk
	// files are unlinked, and drops its op-root rows. The row itself stays:
	// it is the record of the blobs the segment registered in the bucket's
	// space, which DeleteBucket must release. Idempotent.
	RetireSegment(ctx context.Context, plane blockstore.Plane, seq uint64, retiredAt int64) error

	// ListSegments returns every unretired segment row for plane belonging
	// to bucket (open + sealed) ordered by seq ascending, with op-roots
	// hydrated. Recovery uses it to rebuild the read tier and re-enqueue
	// unshipped segments.
	ListSegments(ctx context.Context, plane blockstore.Plane, bucket string) ([]SegmentMeta, error)

	// ListRetiredSegments returns every retired segment row for plane
	// belonging to bucket, ordered by seq ascending, without op-roots.
	ListRetiredSegments(ctx context.Context, plane blockstore.Plane, bucket string) ([]SegmentMeta, error)

	// ListSegmentBuckets returns the distinct buckets that have at least
	// one unretired segment row for plane. The log manager's startup sweep
	// uses it to re-open every bucket log with history, so unshipped
	// segments re-enqueue without waiting for the bucket's next write.
	ListSegmentBuckets(ctx context.Context, plane blockstore.Plane) ([]string, error)

	// RehydrateSegment writes a segment row + its op-root rows from the
	// on-disk `.idx` sidecar when the DB row is missing or torn.
	// Idempotent on (seq) — replaces any existing row for that segment.
	RehydrateSegment(ctx context.Context, m SegmentMeta) error

	// EnsureSegmentSeqAbove moves the NextSegmentSeq allocator past seq, so
	// it never hands out a seq a segment on disk already holds. A database
	// restored behind the disk would otherwise reissue them. Startup calls
	// it before allocating anything.
	EnsureSegmentSeqAbove(ctx context.Context, seq uint64) error

	// JournalBuckets returns the buckets that have catalog blocks in the
	// journal (CommitRoot's copy of every block not yet shipped).
	JournalBuckets(ctx context.Context) ([]string, error)

	// JournalSegments returns the seqs bucket's journaled blocks are filed
	// under, ascending.
	JournalSegments(ctx context.Context, bucket string) ([]uint64, error)

	// ReadJournal returns up to limit of the blocks journaled under seq, in
	// CID byte order, starting after `after` (cid.Undef for the first page).
	ReadJournal(ctx context.Context, seq uint64, after cid.Cid, limit int) ([]block.Block, error)

	// MoveJournal re-files bucket's blocks journaled under seq from whose
	// CIDs fall in [first, last] (byte order) under seq to, in one
	// transaction. Recovery moves a lost segment's blocks onto the segment
	// it rebuilt them into, once they are durable there.
	MoveJournal(ctx context.Context, bucket string, from, to uint64, first, last cid.Cid) error
}
