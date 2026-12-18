package s3frontend

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/fil-forge/ucantone/did"
	"github.com/fil-forge/versitygw/s3err"
	"github.com/fil-forge/versitygw/s3response"
	block "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"github.com/stretchr/testify/require"

	"github.com/fil-forge/ingot/blockstore"
	"github.com/fil-forge/ingot/internal/reqscope"
	"github.com/fil-forge/ingot/queue/bucketqueue"
	"github.com/fil-forge/ingot/queue/spacequeuelib"
	"github.com/fil-forge/ingot/queue/spaceshardqueue"
	"github.com/fil-forge/ingot/tokenstore"
	"github.com/fil-forge/libforge/taskrunner"
	ucanlib "github.com/fil-forge/libforge/ucan"
)

// pendingCommits counts the bucket's commits queued and not yet run.
func pendingCommits(t *testing.T, mem *testStore) int {
	t.Helper()
	tasks, err := mem.queued(context.Background(), bucketqueue.Name)
	require.NoError(t, err, "queued")
	n := 0
	for _, task := range tasks {
		if task.Action == bucketqueue.CommitBatchAction && task.State == "pending" {
			n++
		}
	}
	return n
}

// awaitPendingCommits waits until n of the bucket's commits are queued.
func awaitPendingCommits(t *testing.T, mem *testStore, n int) {
	t.Helper()
	require.Eventually(t, func() bool { return pendingCommits(t, mem) == n }, 10*time.Second, 5*time.Millisecond,
		"%d commits queued, want %d", pendingCommits(t, mem), n)
}

// commitLandings counts the transactions the bucket's finished commits landed
// in: a batch's tasks finish in one statement, at one time.
func commitLandings(t *testing.T, mem *testStore) int {
	t.Helper()
	var n int
	err := mem.pool.QueryRow(context.Background(),
		`SELECT count(DISTINCT finished) FROM ingot.queue_bucket_tasks WHERE action = $1 AND state = 'succeeded'`,
		bucketqueue.CommitBatchAction).Scan(&n)
	require.NoError(t, err, "count landings")
	return n
}

// holdBusyBucket holds the bucket and starts one PutObject behind the hold, so
// that the commits a test queues next find the bucket busy and batch: a
// commit that finds no other on its bucket runs alone, in its request. The
// leading put writes key "lead", and release lets go and waits for it.
func holdBusyBucket(t *testing.T, b *Backend, mem *testStore) (release func()) {
	t.Helper()
	return holdBusyBucketAs(t, context.Background(), b, mem)
}

// holdBusyBucketAs is holdBusyBucket whose leading put is ctx's request.
func holdBusyBucketAs(t *testing.T, ctx context.Context, b *Backend, mem *testStore) (release func()) {
	t.Helper()
	letGo := mem.holdBucket(t, mem.bk())
	bucket, key := "bk", "lead"
	data := []byte("lead")
	lead := make(chan error, 1)
	go func() {
		_, err := b.PutObject(ctx, s3response.PutObjectInput{Bucket: &bucket, Key: &key, Body: bytes.NewReader(data), ContentLength: byteLen(data)})
		lead <- err
	}()
	require.Eventually(t, func() bool { return commitsWaiting(t, mem, bucketqueue.CommitAction) == 1 }, 10*time.Second, 5*time.Millisecond,
		"the leading put's commit never waited behind the hold")
	return func() {
		t.Helper()
		letGo()
		select {
		case err := <-lead:
			require.NoError(t, err, "leading PutObject")
		case <-time.After(10 * time.Second):
			require.FailNow(t, "the leading put never finished")
		}
	}
}

// commitsWaiting counts the bucket's tasks of action that have not run.
func commitsWaiting(t *testing.T, mem *testStore, action string) int {
	t.Helper()
	tasks, err := mem.queued(context.Background(), bucketqueue.Name)
	require.NoError(t, err, "queued")
	n := 0
	for _, task := range tasks {
		if task.Action == action && task.State == "pending" {
			n++
		}
	}
	return n
}

// putBehind starts a PutObject of key and returns once its commit is queued,
// the n-th behind a held bucket. The put's error arrives on the channel.
func putBehind(t *testing.T, b *Backend, mem *testStore, n int, in s3response.PutObjectInput, data []byte) <-chan error {
	t.Helper()
	bucket := "bk"
	in.Bucket, in.Body, in.ContentLength = &bucket, bytes.NewReader(data), byteLen(data)
	done := make(chan error, 1)
	go func() {
		_, err := b.PutObject(context.Background(), in)
		done <- err
	}()
	awaitPendingCommits(t, mem, n)
	return done
}

// getBody returns the body of key's current version.
func getBody(t *testing.T, b *Backend, key string) []byte {
	t.Helper()
	bucket := "bk"
	out, err := b.GetObject(context.Background(), &s3.GetObjectInput{Bucket: &bucket, Key: &key})
	require.NoError(t, err, "GetObject %s", key)
	defer out.Body.Close()
	body, err := io.ReadAll(out.Body)
	require.NoError(t, err, "read %s", key)
	return body
}

// TestQueuedCommitsLandTogether: the commits queued on a bucket while it is
// busy land in one transaction, and each request gets its own answer.
func TestQueuedCommitsLandTogether(t *testing.T) {
	b, mem, _ := newRefTestBackend(t)
	release := holdBusyBucket(t, b, mem)
	before := commitLandings(t, mem)

	keys := []string{"a", "b", "c", "d", "e"}
	puts := make([]<-chan error, len(keys))
	for i, k := range keys {
		puts[i] = putBehind(t, b, mem, i+1, s3response.PutObjectInput{Key: &k}, []byte("body of "+k))
	}
	release()
	for i, k := range keys {
		require.NoError(t, <-puts[i], "PutObject %s", k)
	}

	require.Equal(t, 1, commitLandings(t, mem)-before, "transactions the %d commits landed in", len(keys))
	for _, k := range keys {
		require.Equal(t, "body of "+k, string(getBody(t, b, k)), "body of %s", k)
	}
}

// TestBatchedCommitsApplyInTheOrderQueued: each commit of a batch sees what
// the ones queued before it did. The later of two writes to a key is the
// key's object, and a write conditional on the key's absence fails alone once
// a batchmate has written it.
func TestBatchedCommitsApplyInTheOrderQueued(t *testing.T) {
	b, mem, _ := newRefTestBackend(t)
	release := holdBusyBucket(t, b, mem)

	key, other, none := "k", "other", "*"
	first := putBehind(t, b, mem, 1, s3response.PutObjectInput{Key: &key}, []byte("first"))
	second := putBehind(t, b, mem, 2, s3response.PutObjectInput{Key: &key}, []byte("second"))
	absent := putBehind(t, b, mem, 3, s3response.PutObjectInput{Key: &key, IfNoneMatch: &none}, []byte("third"))
	beside := putBehind(t, b, mem, 4, s3response.PutObjectInput{Key: &other}, []byte("beside"))
	release()

	require.NoError(t, <-first, "first put")
	require.NoError(t, <-second, "second put")
	err := <-absent
	var failed s3err.PreconditionFailedError
	require.ErrorAs(t, err, &failed, "put if absent = %v, want PreconditionFailed", err)
	require.NoError(t, <-beside, "put beside the failed one")

	require.Equal(t, "second", string(getBody(t, b, key)), "the key's object after two writes in one batch")
	require.Equal(t, "beside", string(getBody(t, b, other)), "the object written after the failed commit")
}

// TestACommitThatFailsLeavesItsBatchmatesToLand: a commit the handler cannot
// run fails alone, and the commits queued around it land.
func TestACommitThatFailsLeavesItsBatchmatesToLand(t *testing.T) {
	b, mem, _ := newRefTestBackend(t)
	ctx := context.Background()
	release := holdBusyBucket(t, b, mem)

	before, after := "before", "after"
	node := testNode
	first := putBehind(t, b, mem, 1, s3response.PutObjectInput{Key: &before}, []byte("one"))
	bad, err := mem.tasks.Submit(ctx, taskrunner.Spec{
		Queue: bucketqueue.Name, Subject: bucketqueue.Subject(mem.bk()), Action: bucketqueue.CommitBatchAction,
		Args: []byte("not a commit"), Node: &node,
	})
	require.NoError(t, err, "queue the bad commit")
	second := putBehind(t, b, mem, 3, s3response.PutObjectInput{Key: &after}, []byte("two"))
	release()

	require.NoError(t, <-first, "put before the bad commit")
	require.NoError(t, <-second, "put after the bad commit")
	_, err = mem.tasks.Wait(ctx, bucketqueue.Name, bad)
	var failed *taskrunner.HandlerError
	require.ErrorAs(t, err, &failed, "the bad commit = %v, want it failed", err)
	require.Equal(t, "one", string(getBody(t, b, before)), "the object written before the bad commit")
	require.Equal(t, "two", string(getBody(t, b, after)), "the object written after the bad commit")
}

// TestEachBatchedCommitsReleasesRunWithItsOwnAuthority: a blob a commit leaves
// unclaimed is released with the authority of the request that queued that
// commit, whichever commits it landed with.
func TestEachBatchedCommitsReleasesRunWithItsOwnAuthority(t *testing.T) {
	b, mem, _ := newRefTestBackend(t)
	ctx := context.Background()
	putObj(t, b, "a", []byte("body of a"))
	putObj(t, b, "b", []byte("body of b"))
	st, err := mem.Get(ctx, "bk")
	require.NoError(t, err, "bucket")
	release := holdBusyBucket(t, b, mem)

	deletes := map[string]chan error{"a": make(chan error, 1), "b": make(chan error, 1)}
	for n, key := range []string{"a", "b"} {
		go func() {
			auth := bucketqueue.Authority{Release: spacequeuelib.Authority{RemoveProofs: []byte("proofs of " + key)}}
			_, err := b.buckets.Commit(ctx, st, auth, bucketqueue.KeyChange{Key: key, Delete: &bucketqueue.DeleteChange{}})
			deletes[key] <- err
		}()
		awaitPendingCommits(t, mem, n+1)
	}
	before := commitLandings(t, mem)
	release()
	for key, done := range deletes {
		require.NoError(t, <-done, "delete %s", key)
	}
	require.Equal(t, 1, commitLandings(t, mem)-before, "transactions the two deletes landed in")

	tasks, err := mem.queued(ctx, spaceshardqueue.Name)
	require.NoError(t, err, "queued releases")
	var proofs []string
	for _, task := range tasks {
		if task.Action != spacequeuelib.ReleaseAction || task.State != "pending" {
			continue
		}
		var args spaceshardqueue.ReleaseTask
		require.NoError(t, args.UnmarshalCBOR(bytes.NewReader(task.Args)), "decode release")
		proofs = append(proofs, string(args.RemoveProofs))
	}
	require.ElementsMatch(t, []string{"proofs of a", "proofs of b"}, proofs, "the authority each blob's release was queued with")
}

// storeSeenReads records the proof store each catalog read's ctx carried.
type storeSeenReads struct {
	blockstore.ReadStore
	mu     sync.Mutex
	stores []ucanlib.ProofStore
}

func (r *storeSeenReads) saw(ctx context.Context) {
	store, _ := reqscope.ProofStore(ctx)
	r.mu.Lock()
	r.stores = append(r.stores, store)
	r.mu.Unlock()
}

func (r *storeSeenReads) Get(ctx context.Context, space did.DID, c cid.Cid, out any) error {
	r.saw(ctx)
	return r.ReadStore.Get(ctx, space, c, out)
}

func (r *storeSeenReads) GetBlock(ctx context.Context, space did.DID, c cid.Cid) (block.Block, error) {
	r.saw(ctx)
	return r.ReadStore.GetBlock(ctx, space, c)
}

// TestACommitReadsTheCatalogWithItsRequestsAuthority: a commit runs on a
// worker, whose ctx carries no request, and a catalog block that is only on
// the network is read with a request's authority. The worker reads with the
// store of the request waiting on the commit.
func TestACommitReadsTheCatalogWithItsRequestsAuthority(t *testing.T) {
	mem := newTestStore(t)
	reads := &storeSeenReads{}
	dir := t.TempDir()
	b, _, _ := newRefTestBackendOver(t, mem, newRetainedLog(t, mem), 0, func(d *Deps) {
		// The streaming seam builds the read store, so it goes in first.
		withStreaming(t, d, dir)
		reads.ReadStore = d.Reads
		d.Reads = reads
	})
	// The bucket's tree has a root for the next commit to read.
	putObj(t, b, "first", []byte("one"))
	reads.mu.Lock()
	reads.stores = nil
	reads.mu.Unlock()

	// A commit that finds its bucket idle runs in its own request, with its
	// own ctx. The delete has to find the bucket busy to be queued for a
	// worker, so a put leads it, reading with a store of its own.
	leadStore := ucanlib.ProofStore(tokenstore.NewMemStore())
	release := holdBusyBucketAs(t, context.WithValue(context.Background(), reqscope.ProofStoreKey(), leadStore), b, mem)

	store := ucanlib.ProofStore(tokenstore.NewMemStore())
	ctx := context.WithValue(context.Background(), reqscope.ProofStoreKey(), store)
	ctx = context.WithValue(ctx, reqscope.BorrowableKey(), true)
	bucket, key := "bk", "first"
	deleted := make(chan error, 1)
	go func() {
		_, err := b.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &bucket, Key: &key})
		deleted <- err
	}()
	awaitPendingCommits(t, mem, 1)
	release()
	require.NoError(t, <-deleted, "DeleteObject")

	reads.mu.Lock()
	defer reads.mu.Unlock()
	var mine int
	for i, got := range reads.stores {
		if got == leadStore {
			continue
		}
		mine++
		require.Same(t, store, got, "catalog read %d, of the delete: its ctx's proof store", i)
	}
	require.NotZero(t, mine, "catalog reads of the delete")
}

// releasesQueued counts the blob releases queued, run or not: the fixture's
// releases are due at once, so a worker may have run one already.
func releasesQueued(t *testing.T, mem *testStore) int {
	t.Helper()
	tasks, err := mem.queued(context.Background(), spaceshardqueue.Name)
	require.NoError(t, err, "queued releases")
	n := 0
	for _, task := range tasks {
		if task.Action == spacequeuelib.ReleaseAction {
			n++
		}
	}
	return n
}

// TestAWriteSupersededInItsOwnBatchHasItsBlobReleased: of two writes to a key
// that land together, the first's body is claimed and dropped in the one
// commit. Its blob is released, as it is when the writes land apart.
func TestAWriteSupersededInItsOwnBatchHasItsBlobReleased(t *testing.T) {
	b, mem, _ := newRefTestBackend(t)
	release := holdBusyBucket(t, b, mem)
	before := commitLandings(t, mem)

	key := "k"
	first := putBehind(t, b, mem, 1, s3response.PutObjectInput{Key: &key}, []byte("first"))
	second := putBehind(t, b, mem, 2, s3response.PutObjectInput{Key: &key}, []byte("second"))
	release()
	require.NoError(t, <-first, "first put")
	require.NoError(t, <-second, "second put")

	require.Equal(t, 1, commitLandings(t, mem)-before, "transactions the two writes landed in")
	require.Equal(t, "second", string(getBody(t, b, key)), "the key's object")
	require.Equal(t, 1, releasesQueued(t, mem), "releases queued: want the superseded write's blob")
}

// TestAPutAndItsDeleteInOneBatchAreBothRecorded: a put of a new key and its
// delete, landed together, leave the bucket's tree where it began. The commit
// still records the object gained and lost, and releases the put's blob.
func TestAPutAndItsDeleteInOneBatchAreBothRecorded(t *testing.T) {
	b, mem, _ := newRefTestBackend(t)
	ctx := context.Background()
	putObj(t, b, "other", []byte("stays"))
	addedBefore, removedBefore := mem.objectTotals(t, "bk")
	release := holdBusyBucket(t, b, mem)

	bucket, key := "bk", "k"
	put := putBehind(t, b, mem, 1, s3response.PutObjectInput{Key: &key}, []byte("gone at once"))
	del := make(chan error, 1)
	go func() {
		_, err := b.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &bucket, Key: &key})
		del <- err
	}()
	awaitPendingCommits(t, mem, 2)
	release()
	require.NoError(t, <-put, "put")
	require.NoError(t, <-del, "delete")

	added, removed := mem.objectTotals(t, "bk")
	// The leading put that kept the bucket busy gained one more.
	require.Equal(t, [2]int64{2, 1}, [2]int64{added - addedBefore, removed - removedBefore}, "objects gained and lost by the leading put, the put and its delete")
	require.Equal(t, 1, releasesQueued(t, mem), "releases queued: want the deleted put's blob")
}

// TestACommitWhoseRequestGaveUpIsCancelled: a request that stops waiting for
// its queued commit takes back the authority it lent, and nobody is left to
// answer. The commit is cancelled, and does not land later.
func TestACommitWhoseRequestGaveUpIsCancelled(t *testing.T) {
	b, mem, _ := newRefTestBackend(t)
	putObj(t, b, "kept", []byte("stays"))
	release := holdBusyBucket(t, b, mem)

	ctx, cancel := context.WithCancel(context.Background())
	bucket, key := "bk", "kept"
	gone := make(chan error, 1)
	go func() {
		_, err := b.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &bucket, Key: &key})
		gone <- err
	}()
	awaitPendingCommits(t, mem, 1)
	cancel()
	require.Error(t, <-gone, "the delete whose request gave up")
	release()

	// A commit queued after it has landed, so the cancelled one had its turn.
	putObj(t, b, "after", []byte("later"))
	require.Equal(t, "stays", string(getBody(t, b, key)), "the object the abandoned delete named")
}

// commitsByPath counts the bucket's finished commits by how they ran: alone in
// their requests, and queued for a worker.
func commitsByPath(t *testing.T, mem *testStore) (alone, queued int) {
	t.Helper()
	err := mem.pool.QueryRow(context.Background(),
		`SELECT count(*) FILTER (WHERE action = $1), count(*) FILTER (WHERE action = $2)
		   FROM ingot.queue_bucket_tasks WHERE state = 'succeeded'`,
		bucketqueue.CommitAction, bucketqueue.CommitBatchAction).Scan(&alone, &queued)
	require.NoError(t, err, "count commits")
	return alone, queued
}

// TestACommitOnAnIdleBucketRunsInItsRequest: a commit with no other on its
// bucket has nothing to share a transaction with, so it is not queued for a
// worker.
func TestACommitOnAnIdleBucketRunsInItsRequest(t *testing.T) {
	b, mem, _ := newRefTestBackend(t)
	aloneBefore, queuedBefore := commitsByPath(t, mem)
	for _, k := range []string{"a", "b", "c"} {
		putObj(t, b, k, []byte("body of "+k))
	}
	alone, queued := commitsByPath(t, mem)
	require.Equal(t, 3, alone-aloneBefore, "commits run in their requests")
	require.Equal(t, 0, queued-queuedBefore, "commits queued for a worker")
}

// TestCommitsAloneAndQueuedOnOneBucketAllLand: writers that start on an idle
// bucket and keep it busy mix both kinds of commit on it, and every write is
// there afterwards.
func TestCommitsAloneAndQueuedOnOneBucketAllLand(t *testing.T) {
	b, mem, _ := newRefTestBackend(t)
	aloneBefore, queuedBefore := commitsByPath(t, mem)
	const writers, each = 8, 6
	var wg sync.WaitGroup
	errs := make(chan error, writers*each)
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			bucket := "bk"
			for i := range each {
				key := fmt.Sprintf("w%d-%d", w, i)
				data := []byte("body of " + key)
				_, err := b.PutObject(context.Background(), s3response.PutObjectInput{Bucket: &bucket, Key: &key, Body: bytes.NewReader(data), ContentLength: byteLen(data)})
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err, "PutObject")
	}
	for w := range writers {
		for i := range each {
			key := fmt.Sprintf("w%d-%d", w, i)
			require.Equal(t, "body of "+key, string(getBody(t, b, key)), "body of %s", key)
		}
	}
	alone, queued := commitsByPath(t, mem)
	require.Equal(t, writers*each, alone-aloneBefore+queued-queuedBefore, "commits landed")
	require.Positive(t, alone-aloneBefore, "commits run in their requests")
	require.Positive(t, queued-queuedBefore, "commits queued for a worker")
}
