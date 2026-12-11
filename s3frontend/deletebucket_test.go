package s3frontend

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	cmds3 "github.com/fil-forge/libforge/commands/s3"
	"github.com/fil-forge/ucantone/did"
	"github.com/fil-forge/versitygw/s3err"
	block "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"

	"github.com/fil-forge/ingot/blockstore"
	msbucket "github.com/fil-forge/ingot/bucket"
	"github.com/fil-forge/ingot/bucketauthority"
	"github.com/fil-forge/ingot/internal/reqscope"
	"github.com/fil-forge/ingot/internal/testfakes"
	"github.com/fil-forge/ingot/queue/bucketqueue"
	"github.com/fil-forge/ingot/registry"
	"github.com/fil-forge/libforge/taskrunner"
)

// releasableLog stands in for the production catalog log as DeleteBucket sees
// it: it lists one shipped segment digest, and once that digest is released
// every catalog block it served is gone, as it is when the network copy is
// removed and the quiesced store no longer serves local reads. A retired
// segment's digest, if set, goes through ReleaseRetiredSegments. Each is
// listed as stored as its stripe, when that is set.
type releasableLog struct {
	blockstore.Log
	segment, segmentStripe multihash.Multihash
	retired, retiredStripe multihash.Multihash
	released               atomic.Bool
}

func (l *releasableLog) Get(ctx context.Context, c cid.Cid) (block.Block, error) {
	if l.released.Load() {
		return nil, blockstore.ErrNotFound
	}
	return l.Log.Get(ctx, c)
}

func (l *releasableLog) QuiesceBucketLog(context.Context, string) error { return nil }

func (l *releasableLog) ReleaseRetiredSegments(_ context.Context, _ string, release func(blockstore.SegmentBlob) error) error {
	if l.retired == nil {
		return nil
	}
	return release(blockstore.SegmentBlob{Digest: l.retired, Stripe: l.retiredStripe})
}

func (l *releasableLog) ShippedSegmentBlobs(context.Context, string) ([]blockstore.SegmentBlob, error) {
	return []blockstore.SegmentBlob{{Digest: l.segment, Stripe: l.segmentStripe}}, nil
}

// catalogRemover releases the log's segments when asked to, and records which
// it released and whether the bucket's root still named catalog blocks at that
// moment.
type catalogRemover struct {
	log *releasableLog
	reg registry.Registry

	mu                 sync.Mutex
	releasedUnderARoot bool
	releasedRetired    bool
	// removed is every digest it was asked to remove, in order.
	removed []multihash.Multihash
}

func (r *catalogRemover) removedBlobs() []multihash.Multihash {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]multihash.Multihash(nil), r.removed...)
}

func (r *catalogRemover) RemoveBlob(ctx context.Context, _ did.DID, d multihash.Multihash) error {
	r.mu.Lock()
	r.removed = append(r.removed, d)
	r.mu.Unlock()
	shipped, retired := string(d) == string(r.log.segment), string(d) == string(r.log.retired)
	if !shipped && !retired {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if st, err := r.reg.Get(ctx, "bk"); err == nil && st.Root.Defined() {
		r.releasedUnderARoot = true
	}
	if retired {
		r.releasedRetired = true
	}
	if shipped {
		r.log.released.Store(true)
	}
	return nil
}

// refusingAuthority refuses DeleteBucket the way hilt does while the space
// still lists a blob, until told to stop.
type refusingAuthority struct {
	bucketauthority.BucketAuthority
	refuse atomic.Bool
}

func (a *refusingAuthority) DeleteBucket(ctx context.Context, req cmds3.Request) error {
	if a.refuse.Load() {
		return bucketauthority.ErrNotEmpty
	}
	return a.BucketAuthority.DeleteBucket(ctx, req)
}

// TestDeleteBucket_RefusalLeavesBucketReadable: a DeleteBucket that hilt
// refuses after the bucket's catalog segments were released leaves the bucket
// listable, and a retry deletes it. The emptied bucket's root is committed
// empty before any segment is released, so nothing it reads goes with them.
func TestDeleteBucket_RefusalLeavesBucketReadable(t *testing.T) {
	var (
		log  *releasableLog
		auth *refusingAuthority
		rm   *catalogRemover
	)
	b, mem := newDeferredBackend(t, testfakes.NopUploader{}, func(d *Deps) {
		log = &releasableLog{
			Log:     d.Log,
			segment: digestOf(t, []byte("catalog segment")),
			retired: digestOf(t, []byte("retired catalog segment")),
		}
		d.Log = log
		d.Reads = blockstore.NewLayered(d.Cache, log, testfakes.NopBaseReader{})
		auth = &refusingAuthority{BucketAuthority: d.Authority}
		d.Authority = auth
		rm = &catalogRemover{log: log, reg: d.Registry}
		d.Remover = rm
	})
	ctx := context.WithValue(context.Background(), reqscope.RequestKey(), cmds3.Request{})
	bucket := "bk"

	// The bucket held an object and is empty again: its root names an empty
	// tree whose nodes live in the catalog log.
	putObj(t, b, "obj", []byte("written then deleted"))
	deleteObj(t, b, "obj")
	st, err := mem.Get(ctx, bucket)
	require.NoError(t, err, "bucket after the delete")
	require.True(t, st.Root.Defined(), "bucket root after the delete = %v, want a defined root", st)

	auth.refuse.Store(true)
	wantAPIErr(t, b.DeleteBucket(ctx, bucket), s3err.ErrBucketNotEmpty)
	require.True(t, log.released.Load(), "the refused delete never released the catalog segment; the test proves nothing")
	rm.mu.Lock()
	releasedRetired, releasedUnderARoot := rm.releasedRetired, rm.releasedUnderARoot
	rm.mu.Unlock()
	require.True(t, releasedRetired, "the refused delete never released the retired catalog segment")
	require.False(t, releasedUnderARoot, "a catalog segment was released while the bucket's root still named catalog blocks")

	res, err := b.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: &bucket})
	require.NoError(t, err, "ListObjectsV2 after the refused delete")
	require.Empty(t, res.Contents, "ListObjectsV2 after the refused delete")

	auth.refuse.Store(false)
	require.NoError(t, b.DeleteBucket(ctx, bucket), "retried DeleteBucket")
	_, err = mem.Get(ctx, bucket)
	require.Error(t, err, "bucket row survived the retried delete")
}

// TestDeleteBucket_RefusalDropsTheJournal: the write that empties the root
// also drops the bucket's journaled catalog blocks. A refused delete leaves
// the bucket's last segment unshipped until its next write, and the journal
// must not wait with it: nothing the emptied bucket reads needs those blocks.
func TestDeleteBucket_RefusalDropsTheJournal(t *testing.T) {
	var auth *refusingAuthority
	b, mem, _, _ := newJournalingBackend(t, func(d *Deps) {
		auth = &refusingAuthority{BucketAuthority: d.Authority}
		d.Authority = auth
	})
	auth.refuse.Store(true)
	ctx := context.WithValue(context.Background(), reqscope.RequestKey(), cmds3.Request{})

	// The ship waits on the test, so the PUT's and DELETE's blocks stay
	// journaled.
	putObj(t, b, "obj", []byte("written then deleted"))
	deleteObj(t, b, "obj")
	st, err := mem.CatalogJournalStats(ctx)
	require.NoError(t, err, "journal before the delete")
	require.NotZero(t, st.Blocks, "journal before the delete holds no rows; the test proves nothing")

	wantAPIErr(t, b.DeleteBucket(ctx, "bk"), s3err.ErrBucketNotEmpty)
	st, err = mem.CatalogJournalStats(ctx)
	require.NoError(t, err, "journal after the refused delete")
	require.Zero(t, st.Blocks, "journal after the refused delete")
}

// An abandoned delete, left queued by a DeleteBucket whose caller went away,
// never acts on another request's authority: run with a later PUT's context,
// which carries that PUT's signed request, as a drain of the bucket's tasks
// would, it finds no mark of its own DeleteBucket and fails without touching
// the bucket.
func TestAnAbandonedDeleteNeverActs(t *testing.T) {
	_, mem := newDeferredBackend(t, &parkingUploader{})
	ctx := context.Background()

	put := context.WithValue(ctx, reqscope.RequestKey(), cmds3.Request{})
	err := runBucketTaskRaw(put, mem, mem.bk(), bucketqueue.DeleteAction, &bucketqueue.BucketTask{Name: "bk"})
	require.Error(t, err, "delete run with another request's context")
	require.True(t, taskrunner.IsPermanent(err), "delete run with another request's context: %v, want a permanent refusal", err)
	_, err = mem.Get(ctx, "bk")
	require.NoError(t, err, "the bucket after the refused delete")
}

// answeringAuthority answers DeleteBucket with err.
type answeringAuthority struct {
	bucketauthority.BucketAuthority
	err error
}

func (a *answeringAuthority) DeleteBucket(context.Context, cmds3.Request) error { return a.err }

// TestDeleteBucket_OnlyARefusalReopens: Hilt not finding the space means an
// earlier delete removed it, so the delete finishes; a refusal reopens the
// bucket; a call that failed on its way may have deleted the space, so the
// bucket stays closing.
func TestDeleteBucket_OnlyARefusalReopens(t *testing.T) {
	for name, tc := range map[string]struct {
		err     error
		gone    bool
		closing bool
	}{
		"not found":   {err: bucketauthority.ErrNotFound, gone: true},
		"refused":     {err: fmt.Errorf("%w: access denied", bucketauthority.ErrRefused)},
		"not empty":   {err: bucketauthority.ErrNotEmpty},
		"unreachable": {err: errors.New("connection reset"), closing: true},
	} {
		t.Run(name, func(t *testing.T) {
			b, mem := newDeferredBackend(t, testfakes.NopUploader{}, func(d *Deps) {
				d.Authority = &answeringAuthority{BucketAuthority: d.Authority, err: tc.err}
			})
			ctx := context.WithValue(context.Background(), reqscope.RequestKey(), cmds3.Request{})
			err := b.DeleteBucket(ctx, "bk")
			require.Equal(t, err == nil, tc.gone, "DeleteBucket: %v", err)
			st, gerr := mem.Get(ctx, "bk")
			if tc.gone {
				require.ErrorIs(t, gerr, registry.ErrNotFound, "the bucket after the delete")
				return
			}
			require.NoError(t, gerr)
			require.Equal(t, tc.closing, st.Closing, "closing")
		})
	}
}

// takingSessions is a multipart store whose session listing, the last read a
// delete makes before it empties the root, hands the delete's lease to another
// consumer.
type takingSessions struct {
	registry.MultipartStore
	once sync.Once
	take func()
}

func (s *takingSessions) ListSessions(ctx context.Context, bucket string, space did.DID) ([]registry.MultipartSession, error) {
	s.once.Do(s.take)
	return s.MultipartStore.ListSessions(ctx, bucket, space)
}

// TestADeleteWhoseLeaseGoesBeforeTheRootCheckpointChangesNothing: a delete
// that loses its lease before the checkpoint that empties the root lands
// nothing: the root and the bucket's journaled blocks stay, and no segment is
// released, since the release waits on that checkpoint.
func TestADeleteWhoseLeaseGoesBeforeTheRootCheckpointChangesNothing(t *testing.T) {
	var (
		b   *Backend
		mem *testStore
		log *releasableLog
	)
	b, mem, _, _ = newJournalingBackend(t, func(d *Deps) {
		log = &releasableLog{Log: d.Log, segment: digestOf(t, []byte("catalog segment"))}
		d.Log = log
		d.Remover = &catalogRemover{log: log, reg: d.Registry}
		d.Multipart = &takingSessions{MultipartStore: d.Multipart, take: func() { takeBucketLease(t, mem, mem.bk()) }}
	})
	ctx := context.WithValue(context.Background(), reqscope.RequestKey(), cmds3.Request{})

	// The bucket held an object and is empty again: its root names an empty
	// tree, and the ship waits on the test, so the PUT's and DELETE's
	// blocks stay journaled.
	putObj(t, b, "obj", []byte("written then deleted"))
	deleteObj(t, b, "obj")
	before, err := mem.Get(ctx, "bk")
	require.NoError(t, err, "bucket before the delete")
	require.True(t, before.Root.Defined(), "bucket root before the delete = %v, want a defined root", before)
	js, err := mem.CatalogJournalStats(ctx)
	require.NoError(t, err, "journal before the delete")
	require.NotZero(t, js.Blocks, "journal before the delete holds no rows; the test proves nothing")

	// The caller keeps waiting for the lease to run the task again; the
	// deadline ends that.
	wait, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	err = b.buckets.Delete(wait, before.Space, "bk")
	requireWaitEnded(t, err, "a delete whose lease was taken over")

	after, err := mem.Get(ctx, "bk")
	require.NoError(t, err, "the bucket after a delete whose checkpoint never landed")
	require.Equal(t, before.Root, after.Root, "root after a delete whose checkpoint never landed")
	js, err = mem.CatalogJournalStats(ctx)
	require.NoError(t, err, "journal after the delete")
	require.NotZero(t, js.Blocks, "journal after a delete whose checkpoint never landed")
	require.False(t, log.released.Load(), "a catalog segment was released by a delete whose root checkpoint never landed")
}

// TestADeleteWhoseLeaseGoesDuringTheLogRemovalKeepsTheRow: a delete that
// loses its lease while it removes the bucket's log, with the space gone from
// Hilt, never commits the write that drops the row. The row stays for the run
// again to finish.
func TestADeleteWhoseLeaseGoesDuringTheLogRemovalKeepsTheRow(t *testing.T) {
	var (
		b   *Backend
		mem *testStore
	)
	log := &takingLog{take: func() { takeBucketLease(t, mem, mem.bk()) }}
	b, mem = newDeferredBackend(t, testfakes.NopUploader{}, func(d *Deps) {
		log.Log = d.Log
		d.Log = log
	})
	ctx := context.WithValue(context.Background(), reqscope.RequestKey(), cmds3.Request{})
	wait, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	err := b.buckets.Delete(wait, mem.bk(), "bk")
	requireWaitEnded(t, err, "a delete whose lease was taken over")
	_, err = mem.Get(ctx, "bk")
	require.NoError(t, err, "the bucket row after a delete whose commit never landed")
}

// nameHeldLog is a catalog log that records, for each bucket log it removes,
// whether the bucket's row still held the name.
type nameHeldLog struct {
	blockstore.Log
	reg registry.Registry

	mu   sync.Mutex
	held map[string]bool
}

func (l *nameHeldLog) RemoveBucketLog(ctx context.Context, bucket string) error {
	_, err := l.reg.Get(ctx, bucket)
	l.mu.Lock()
	defer l.mu.Unlock()
	l.held[bucket] = err == nil
	return nil
}

// TestDeleteBucketRemovesItsLogWhileHoldingTheName: the log is the name's,
// and a bucket created under the name once the row goes runs apart from the
// delete, so the delete removes the log before it gives the name up.
func TestDeleteBucketRemovesItsLogWhileHoldingTheName(t *testing.T) {
	log := &nameHeldLog{held: map[string]bool{}}
	b, mem := newDeferredBackend(t, testfakes.NopUploader{}, func(d *Deps) {
		log.Log, log.reg = d.Log, d.Registry
		d.Log = log
	})
	ctx := context.WithValue(context.Background(), reqscope.RequestKey(), cmds3.Request{})
	require.NoError(t, b.DeleteBucket(ctx, "bk"), "DeleteBucket")
	_, err := mem.Get(ctx, "bk")
	require.Error(t, err, "the bucket row survived the delete")
	log.mu.Lock()
	held, removed := log.held["bk"]
	log.mu.Unlock()
	require.True(t, removed, "the delete never removed the bucket's log")
	require.True(t, held, "the delete removed the bucket's log after giving its name up")
}

// catalogRemovals is what a DeleteBucket asked the upload service to remove
// of a bucket's catalog, in order: stripes by S and blobs by digest.
type catalogRemovals struct {
	stripes []cid.Cid
	blobs   []multihash.Multihash
}

// anyCatalogLog lists a retired and a shipped segment's CAR, each stored as
// a stripe when striped is set and as a blob otherwise.
func anyCatalogLog(t *testing.T, striped bool) *releasableLog {
	t.Helper()
	log := &releasableLog{
		segment: digestOf(t, []byte("any segment")),
		retired: digestOf(t, []byte("any retired segment")),
	}
	if striped {
		log.segmentStripe = digestOf(t, []byte("any segment stripe"))
		log.retiredStripe = digestOf(t, []byte("any retired segment stripe"))
	}
	return log
}

// deleteBucketWithCatalog deletes the bucket of a backend whose region codes
// and whose catalog log is log, and returns what the delete removed. mods
// change the backend's deps.
func deleteBucketWithCatalog(t *testing.T, log *releasableLog, mods ...func(*Deps)) (catalogRemovals, error) {
	t.Helper()
	var rm *catalogRemover
	b, _, nodes := newStripeBackend(t, append([]func(*Deps){func(d *Deps) {
		log.Log = d.Log
		d.Log = log
		rm = &catalogRemover{log: log, reg: d.Registry}
		d.Remover = rm
	}}, mods...)...)
	ctx := context.WithValue(context.Background(), reqscope.RequestKey(), cmds3.Request{})

	err := b.DeleteBucket(ctx, "bk")

	return catalogRemovals{stripes: nodes.removedStripes(), blobs: rm.removedBlobs()}, err
}

// notCoding turns a stripe backend into one whose region does not code, with
// its stripe uploader still wired.
func notCoding(d *Deps) { d.StripeK, d.StripeM = 0, 0 }

func TestDeleteBucketSendsOnlyStripeRemoveForACatalogBlobStoredAsAStripe(t *testing.T) {
	log := anyCatalogLog(t, true)

	removed, err := deleteBucketWithCatalog(t, log)

	require.NoError(t, err)
	require.Equal(t, catalogRemovals{
		stripes: []cid.Cid{msbucket.StripeLink(log.retiredStripe), msbucket.StripeLink(log.segmentStripe)},
	}, removed)
}

func TestDeleteBucketSendsOnlyBlobRemoveForACatalogBlobStoredAsABlob(t *testing.T) {
	log := anyCatalogLog(t, false)

	removed, err := deleteBucketWithCatalog(t, log)

	require.NoError(t, err)
	require.Equal(t, catalogRemovals{blobs: []multihash.Multihash{log.retired, log.segment}}, removed)
}

func TestDeleteBucketInARegionThatDoesNotCodeRemovesTheStripesItsCatalogIsStoredAs(t *testing.T) {
	log := anyCatalogLog(t, true)

	removed, err := deleteBucketWithCatalog(t, log, notCoding)

	require.NoError(t, err)
	require.Equal(t, catalogRemovals{
		stripes: []cid.Cid{msbucket.StripeLink(log.retiredStripe), msbucket.StripeLink(log.segmentStripe)},
	}, removed)
}

func TestDeleteBucketFailsOnACatalogBlobStoredAsAStripeWithNoStripeRemoverWired(t *testing.T) {
	log := anyCatalogLog(t, true)

	removed, err := deleteBucketWithCatalog(t, log, notCoding, func(d *Deps) { d.Stripes = nil })

	require.ErrorContains(t, err, "no stripe remover")
	require.Equal(t, catalogRemovals{}, removed)
}

// pieceDeletes records the stripes whose piece rows a delete forgets.
type pieceDeletes struct {
	registry.StripeStore
	stripes []multihash.Multihash
}

func (p *pieceDeletes) DeleteStripePieces(ctx context.Context, space did.DID, stripe multihash.Multihash) error {
	p.stripes = append(p.stripes, stripe)
	return p.StripeStore.DeleteStripePieces(ctx, space, stripe)
}

func TestDeleteBucketForgetsThePiecesOfEachCatalogStripeItRemoves(t *testing.T) {
	log := anyCatalogLog(t, true)
	deletes := &pieceDeletes{}

	_, err := deleteBucketWithCatalog(t, log, func(d *Deps) {
		deletes.StripeStore = d.Pieces
		d.Pieces = deletes
	})

	require.NoError(t, err)
	require.Equal(t, []multihash.Multihash{log.retiredStripe, log.segmentStripe}, deletes.stripes)
}
