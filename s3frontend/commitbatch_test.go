package s3frontend

import (
	"bytes"
	"context"
	"io"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/fil-forge/versitygw/s3err"
	"github.com/fil-forge/versitygw/s3response"
	"github.com/stretchr/testify/require"

	"github.com/fil-forge/ingot/queue/bucketqueue"
	"github.com/fil-forge/ingot/queue/spacequeuelib"
	"github.com/fil-forge/ingot/queue/spaceshardqueue"
	"github.com/fil-forge/libforge/taskrunner"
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
	release := mem.holdBucket(t, mem.bk())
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
	release := mem.holdBucket(t, mem.bk())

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
	release := mem.holdBucket(t, mem.bk())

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
	release := mem.holdBucket(t, mem.bk())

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
