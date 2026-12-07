package s3frontend

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	cmds3 "github.com/fil-forge/libforge/commands/s3"
	"github.com/fil-forge/libforge/testutil"
	"github.com/fil-forge/ucantone/did"
	"github.com/fil-forge/versitygw/s3err"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/fil-forge/ingot/blockstore"
	"github.com/fil-forge/ingot/internal/reqscope"
	"github.com/fil-forge/ingot/queue/bucketqueue"
	"github.com/fil-forge/ingot/registry"
	"github.com/fil-forge/libforge/taskrunner"
)

// A bucket task queued for a bucket's old space, run once the name belongs to
// a bucket in another space, answers NoSuchBucket and leaves the bucket that
// has the name now alone.
func TestABucketTaskForAnotherSpaceIsNoSuchBucket(t *testing.T) {
	b, mem := newDeferredBackend(t, &parkingUploader{})
	ctx := context.Background()
	old := testutil.RandomDID(t)

	err := runBucketTask(ctx, mem, old, bucketqueue.SetVersioningAction, &bucketqueue.BucketSetVersioningTask{Name: "bk", State: string(registry.VersioningEnabled)})
	wantNoSuchBucket(t, "set-versioning", err)
	st, _ := mem.Get(ctx, "bk")
	require.NotEqual(t, registry.VersioningEnabled, st.Versioning, "a task for another space set the bucket's versioning")

	for _, action := range []string{bucketqueue.CloseAction, bucketqueue.AdmitUploadAction} {
		wantNoSuchBucket(t, action, runBucketTask(ctx, mem, old, action, &bucketqueue.BucketTask{Name: "bk"}))
	}
	st, _ = mem.Get(ctx, "bk")
	require.False(t, st.Closing, "a close for another space closed the bucket")

	del := context.WithValue(ctx, reqscope.RequestKey(), cmds3.Request{})
	wantNoSuchBucket(t, "delete", mapBucketError(b.buckets.Delete(del, old, "bk"), "delete"))
	_, err = mem.Get(ctx, "bk")
	require.NoError(t, err, "the bucket after a delete for another space")

	wantNoSuchBucket(t, "commit", runBucketTask(ctx, mem, old, bucketqueue.CommitAction, &bucketqueue.BucketCommitTask{Bucket: "bk"}))
}

// A ship queued for an earlier bucket of the name, or for a bucket since
// deleted, ships nothing.
func TestAShipForAnotherBucketShipsNothing(t *testing.T) {
	log := &shipFails{}
	_, mem := newDeferredBackend(t, &parkingUploader{}, func(d *Deps) {
		log.Log = d.Log
		d.Log = log
	})
	ctx := context.Background()
	require.NoError(t, runBucketTask(ctx, mem, testutil.RandomDID(t), bucketqueue.ShipAction, &bucketqueue.BucketTask{Name: "bk"}), "ship for another space")
	require.NoError(t, runBucketTask(ctx, mem, mem.bk(), bucketqueue.ShipAction, &bucketqueue.BucketTask{Name: "gone"}), "ship of a deleted bucket")
	n := log.ships.Load()
	require.Zero(t, n, "shipped %d times", n)
}

// A create run again after it recorded the bucket succeeds; one for a name
// another space's bucket holds is BucketAlreadyExists.
func TestACreateRunAgainSucceeds(t *testing.T) {
	_, mem := newDeferredBackend(t, &parkingUploader{})
	ctx := context.Background()
	st, err := mem.Get(ctx, "bk")
	require.NoError(t, err)
	create := &bucketqueue.BucketCreateTask{Name: "bk", Tenant: st.Tenant.String()}
	require.NoError(t, runBucketTask(ctx, mem, st.Space, bucketqueue.CreateAction, create), "create run again")
	err = runBucketTask(ctx, mem, testutil.RandomDID(t), bucketqueue.CreateAction, create)
	var apiErr s3err.APIError
	require.ErrorAs(t, err, &apiErr, "create for another space: %v, want BucketAlreadyExists", err)
	require.Equal(t, "BucketAlreadyExists", apiErr.Code, "create for another space")
}

func wantNoSuchBucket(t *testing.T, what string, err error) {
	t.Helper()
	var apiErr s3err.APIError
	require.ErrorAs(t, err, &apiErr, "%s for another space: %v, want NoSuchBucket", what, err)
	require.Equal(t, "NoSuchBucket", apiErr.Code, "%s for another space", what)
}

// The registry deletes a bucket only in the space given, so a delete for a
// bucket's old space leaves the bucket recreated under its name.
func TestARegistryDeleteForAnotherSpaceLeavesTheBucket(t *testing.T) {
	_, mem := newDeferredBackend(t, &parkingUploader{})
	ctx := context.Background()
	err := mem.Delete(ctx, "bk", testutil.RandomDID(t))
	require.ErrorIs(t, err, registry.ErrNotFound, "delete for another space")
	_, err = mem.Get(ctx, "bk")
	require.NoError(t, err, "the bucket after a delete for another space")
}

// logRemovals is a catalog log that records the bucket logs it removes.
type logRemovals struct {
	blockstore.Log
	removed []string
}

func (l *logRemovals) RemoveBucketLog(_ context.Context, bucket string) error {
	l.removed = append(l.removed, bucket)
	return nil
}

// A create recording a new bucket first removes any log a deleted bucket of
// the name left behind; one run again after recording it leaves the log alone.
func TestACreateRemovesALeftoverLogOnce(t *testing.T) {
	log := &logRemovals{}
	_, mem := newDeferredBackend(t, &parkingUploader{}, func(d *Deps) {
		log.Log = d.Log
		d.Log = log
	})
	ctx := context.Background()
	st, err := mem.Get(ctx, "bk")
	require.NoError(t, err)
	space := testutil.RandomDID(t)
	create := &bucketqueue.BucketCreateTask{Name: "again", Tenant: st.Tenant.String()}
	for range 2 {
		require.NoError(t, runBucketTask(ctx, mem, space, bucketqueue.CreateAction, create), "create")
	}
	require.True(t, slices.Equal(log.removed, []string{"again"}), "removed logs = %v, want the name's once", log.removed)
}

// takingLog is a catalog log whose bucket-log removal, which a create runs
// after its read and before its write, hands the create's lease to another
// consumer.
type takingLog struct {
	blockstore.Log
	once sync.Once
	take func()
}

func (l *takingLog) RemoveBucketLog(context.Context, string) error {
	l.once.Do(l.take)
	return nil
}

// takeBucketLease hands the bucket queue's lease on space to another consumer
// for a minute: the task holding it commits nothing more. Run from the task's
// own goroutine, so it reports rather than fails.
func takeBucketLease(t *testing.T, mem *testStore, space did.DID) {
	t.Helper()
	leases := "ingot." + strings.ReplaceAll(bucketqueue.Name, "-", "_") + "_leases"
	tag, err := mem.pool.Exec(context.Background(), `UPDATE `+leases+`
		SET owner = $2, expires = now() + interval '1 minute' WHERE subject = $1`,
		bucketqueue.Subject(space), uuid.New())
	assert.NoError(t, err, "take the lease")
	assert.Equal(t, int64(1), tag.RowsAffected(), "take the lease: rows")
}

// requireWaitEnded requires that err is how a caller's wait for a task that
// can no longer commit ends: its own deadline, or the task's expiry, which
// the runner sets from that deadline and may report first.
func requireWaitEnded(t *testing.T, err error, msg string) {
	t.Helper()
	if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, taskrunner.ErrExpired) {
		require.FailNowf(t, msg, "got %v, want the deadline or the task's expiry", err)
	}
}

// A create whose task loses its lease before the commit records no bucket:
// the row goes with the task's commit, which never lands.
func TestACreateWhoseCommitFailsRecordsNoBucket(t *testing.T) {
	var mem *testStore
	space := testutil.RandomDID(t)
	log := &takingLog{take: func() { takeBucketLease(t, mem, space) }}
	_, mem = newDeferredBackend(t, &parkingUploader{}, func(d *Deps) {
		log.Log = d.Log
		d.Log = log
	})
	ctx := context.Background()
	st, err := mem.Get(ctx, "bk")
	require.NoError(t, err)

	// The caller keeps waiting for the lease to run the task again; the
	// deadline ends that.
	wait, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	create := &bucketqueue.BucketCreateTask{Name: "orphan", Tenant: st.Tenant.String()}
	err = runBucketTaskRaw(wait, mem, space, bucketqueue.CreateAction, create)
	requireWaitEnded(t, err, "a create whose lease was taken over")
	_, err = mem.Get(ctx, "orphan")
	require.ErrorIs(t, err, registry.ErrNotFound, "the bucket after a create whose commit never landed")
}

// TestBucketSettingsChangeOnlyTheirOwnBucket: a tagging, CORS or encryption
// change queued for a bucket deleted and recreated under its name since, in
// another space, is NoSuchBucket, and leaves the new bucket's settings as
// they were.
func TestBucketSettingsChangeOnlyTheirOwnBucket(t *testing.T) {
	_, mem := newDeferredBackend(t, &parkingUploader{})
	ctx := context.Background()
	st, err := mem.Get(ctx, "bk")
	require.NoError(t, err)
	require.NoError(t, mem.Delete(ctx, "bk", st.Space))
	require.NoError(t, mem.Create(ctx, "bk", testutil.RandomDID(t), registry.CreateState{Tenant: st.Tenant}))
	for action, value := range map[string]string{
		bucketqueue.SetTaggingAction:    `{"k":"v"}`,
		bucketqueue.SetCORSAction:       "<CORSConfiguration></CORSConfiguration>",
		bucketqueue.SetEncryptionAction: string(registry.BucketEncryptionNone),
	} {
		err := runBucketTask(ctx, mem, st.Space, action, &bucketqueue.BucketSetConfigTask{Name: "bk", Value: []byte(value)})
		wantAPIErr(t, err, s3err.ErrNoSuchBucket)
	}
	now, err := mem.Get(ctx, "bk")
	require.NoError(t, err)
	require.Nil(t, now.BucketTagging, "the new bucket's settings changed: tagging %q, cors %q, encryption %q", now.BucketTagging, now.CORSConfig, now.Encryption)
	require.Nil(t, now.CORSConfig, "the new bucket's settings changed: tagging %q, cors %q, encryption %q", now.BucketTagging, now.CORSConfig, now.Encryption)
	require.Empty(t, now.Encryption, "the new bucket's settings changed: tagging %q, cors %q, encryption %q", now.BucketTagging, now.CORSConfig, now.Encryption)
}

// runBucketTask runs a queue-bucket action on space's bucket through mem's
// runner, answering as a request would.
func runBucketTask(ctx context.Context, mem *testStore, space did.DID, action string, args interface{ MarshalCBOR(io.Writer) error }) error {
	return mapBucketError(runBucketTaskRaw(ctx, mem, space, action, args), action)
}

// runBucketTaskRaw is runBucketTask answering with the task's own error.
func runBucketTaskRaw(ctx context.Context, mem *testStore, space did.DID, action string, args interface{ MarshalCBOR(io.Writer) error }) error {
	var buf bytes.Buffer
	if err := args.MarshalCBOR(&buf); err != nil {
		return err
	}
	_, err := mem.tasks.Run(ctx, taskrunner.Spec{Queue: bucketqueue.Name, Subject: bucketqueue.Subject(space), Action: action, Args: buf.Bytes()})
	return err
}
