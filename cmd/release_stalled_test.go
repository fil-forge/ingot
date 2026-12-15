package cmd

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	"github.com/fil-forge/ingot/internal/pgtest"
	"github.com/fil-forge/ingot/queue/spacequeuelib"
	"github.com/fil-forge/ingot/queue/spaceshardqueue"
	"github.com/fil-forge/ingot/queue/spacestripequeue"
	"github.com/fil-forge/ingot/registry"
	"github.com/fil-forge/libforge/taskrunner"
	"github.com/fil-forge/libforge/testutil"
)

// TestReleaseStalled: the command queues a release for each upload stalled
// past the cutoff that has none pending, leaves fresh uploads and those
// with a release pending alone, waits for the releases, and reports how
// each ended.
func TestReleaseStalled(t *testing.T) {
	ctx := context.Background()
	pool := pgtest.New(t)
	reg := registry.NewPostgres(pool)
	space := testutil.RandomDID(t)

	var out bytes.Buffer
	sum, err := releaseStalled(ctx, pool, time.Now().Add(-time.Hour), 100, time.Second, &out)
	require.NoError(t, err)
	require.Equal(t, stalledSummary{}, sum, "summary with nothing stalled")
	require.Contains(t, out.String(), "no uploads stalled")

	digests := map[string]multihash.Multihash{}
	kinds := map[string]string{}
	var stalled [][]byte
	for _, name := range []string{"released", "broken", "slow", "pending", "fresh"} {
		d, err := multihash.Sum([]byte(name), multihash.SHA2_256, -1)
		require.NoError(t, err)
		digests[name] = d
		kinds[spacequeuelib.Subject(space, d)] = name
		require.NoError(t, reg.PutIntent(ctx, registry.UploadIntent{Space: space, Digest: d, Size: 7, State: registry.IntentUploading}))
		if name != "fresh" {
			stalled = append(stalled, d)
		}
	}
	_, err = pool.Exec(ctx, `UPDATE ingot.upload_intents SET updated_at = now() - interval '2 hours' WHERE digest = ANY($1)`, stalled)
	require.NoError(t, err)

	// The daemon's runner, which runs the releases.
	worker, err := taskrunner.New(pool, taskrunner.Options{
		Schema:       ingotSchema,
		Queues:       []taskrunner.QueueOptions{{Name: spaceshardqueue.Name, Workers: 2}, {Name: spacestripequeue.Name}},
		PollInterval: 10 * time.Millisecond,
		Logger:       zaptest.NewLogger(t),
	})
	require.NoError(t, err)
	require.NoError(t, worker.Migrate(ctx))
	// The releases record the authority they were queued with.
	var mu sync.Mutex
	proofs := map[string]string{}
	err = worker.Handle(spaceshardqueue.Name, spacequeuelib.ReleaseAction,
		func(ctx context.Context, ex *taskrunner.Exec, task taskrunner.Task) ([]byte, error) {
			var args spaceshardqueue.ReleaseTask
			if len(task.Args) > 0 {
				require.NoError(t, args.UnmarshalCBOR(bytes.NewReader(task.Args)))
			}
			mu.Lock()
			proofs[kinds[task.Subject]] = string(args.RemoveProofs)
			mu.Unlock()
			switch kinds[task.Subject] {
			case "broken":
				return nil, taskrunner.Permanent(errors.New("no authority"))
			case "slow":
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return []byte(spacequeuelib.ReleasedResult), nil
		})
	require.NoError(t, err)
	// The add that stranded one upload failed with the write's authority in
	// its arguments, as a failed add keeps.
	err = worker.Handle(spaceshardqueue.Name, spacequeuelib.AddAction,
		func(context.Context, *taskrunner.Exec, taskrunner.Task) ([]byte, error) {
			return nil, taskrunner.Permanent(errors.New("no stream"))
		})
	require.NoError(t, err)
	var addArgs bytes.Buffer
	add := spaceshardqueue.AddTask{Mode: spaceshardqueue.Streamed, Size: 7, Release: spaceshardqueue.ReleaseTask{RemoveProofs: []byte("the write's proofs")}}
	require.NoError(t, add.MarshalCBOR(&addArgs))
	require.NoError(t, worker.Start(ctx))
	t.Cleanup(func() { _ = worker.Stop(context.Background()) })
	failedAdd, err := worker.Submit(ctx, taskrunner.Spec{Queue: spaceshardqueue.Name, Subject: spacequeuelib.Subject(space, digests["released"]), Action: spacequeuelib.AddAction, Args: addArgs.Bytes()})
	require.NoError(t, err)
	_, err = worker.Wait(ctx, spaceshardqueue.Name, failedAdd)
	var failed *taskrunner.HandlerError
	require.ErrorAs(t, err, &failed, "the add fails")

	// One stalled upload has a release pending already, due in an hour.
	later := time.Now().Add(time.Hour)
	spec, err := spaceshardqueue.ReleaseSpec(space, digests["pending"], later, spaceshardqueue.ReleaseTask{})
	require.NoError(t, err)
	_, err = worker.Submit(ctx, spec)
	require.NoError(t, err)

	out.Reset()
	sum, err = releaseStalled(ctx, pool, time.Now().Add(-time.Hour), 100, 2*time.Second, &out)
	require.NoError(t, err)
	want := stalledSummary{Queued: 3, WithAuthority: 1, Pending: 1, Released: 1, Failed: 1, Unfinished: 2}
	assert.Equal(t, want, sum, "summary")
	mu.Lock()
	assert.Equal(t, map[string]string{"released": "the write's proofs", "broken": "", "slow": ""}, proofs, "authority each release ran with")
	mu.Unlock()
	assert.Error(t, sum.err(), "a failed and a pending release exit non-zero")

	report := out.String()
	for name, word := range map[string]string{"released": "released", "broken": "failed", "slow": "pending", "pending": "pending"} {
		assert.Contains(t, report, word+"   "[:9-len(word)]+"  "+space.String()+"  "+hex.EncodeToString(digests[name]), "line for %s", name)
	}
	assert.Contains(t, report, "no authority", "the failure's reason")
	assert.NotContains(t, report, hex.EncodeToString(digests["fresh"]), "the fresh upload")

	// The fresh upload got no release, and the one with a release pending
	// got no second one.
	subjects := []string{spacequeuelib.Subject(space, digests["fresh"]), spacequeuelib.Subject(space, digests["pending"])}
	pending, err := worker.Pending(ctx, spaceshardqueue.Name, subjects, taskrunner.WithActions(spacequeuelib.ReleaseAction))
	require.NoError(t, err)
	assert.Empty(t, pending[subjects[0]], "releases of the fresh upload")
	assert.Len(t, pending[subjects[1]], 1, "releases of the upload with one pending")
}

func TestReleaseStalledReleasesAStripeOnTheStripeQueueWithItsWritesAuthority(t *testing.T) {
	ctx := context.Background()
	pool := pgtest.New(t)
	space := testutil.RandomDID(t)
	stripe, err := multihash.Sum([]byte("any stripe"), multihash.SHA2_256, -1)
	require.NoError(t, err)
	piece, err := multihash.Sum([]byte("any piece"), multihash.SHA2_256, -1)
	require.NoError(t, err)
	// What a stripe's add leaves when it fails after its checkpoint: the
	// intent, still uploading, and the piece rows that mark it as a stripe's.
	for _, st := range registry.StripeStarted(registry.UploadIntent{Space: space, Digest: stripe, Size: 7}, []multihash.Multihash{piece}) {
		_, err := pool.Exec(ctx, st.SQL, st.Args...)
		require.NoError(t, err)
	}
	_, err = pool.Exec(ctx, `UPDATE ingot.upload_intents SET updated_at = now() - interval '2 hours' WHERE digest = $1`, []byte(stripe))
	require.NoError(t, err)

	// The daemon's runner. Only its stripe queue runs a release, and records
	// the authority the release was queued with.
	worker, err := taskrunner.New(pool, taskrunner.Options{
		Schema:       ingotSchema,
		Queues:       []taskrunner.QueueOptions{{Name: spaceshardqueue.Name}, {Name: spacestripequeue.Name, Workers: 1}},
		PollInterval: 10 * time.Millisecond,
		Logger:       zaptest.NewLogger(t),
	})
	require.NoError(t, err)
	require.NoError(t, worker.Migrate(ctx))
	ran := make(chan spacestripequeue.ReleaseTask, 1)
	err = worker.Handle(spacestripequeue.Name, spacequeuelib.ReleaseAction,
		func(_ context.Context, _ *taskrunner.Exec, task taskrunner.Task) ([]byte, error) {
			var args spacestripequeue.ReleaseTask
			if err := args.UnmarshalCBOR(bytes.NewReader(task.Args)); err != nil {
				return nil, taskrunner.Permanent(err)
			}
			ran <- args
			return []byte(spacequeuelib.ReleasedResult), nil
		})
	require.NoError(t, err)
	// The add that stranded the stripe failed with the write's authority in
	// its arguments, as a failed add keeps.
	err = worker.Handle(spacestripequeue.Name, spacequeuelib.AddAction,
		func(context.Context, *taskrunner.Exec, taskrunner.Task) ([]byte, error) {
			return nil, taskrunner.Permanent(errors.New("no pieces"))
		})
	require.NoError(t, err)
	var addArgs bytes.Buffer
	add := spacestripequeue.AddTask{Size: 7, Release: spacestripequeue.ReleaseTask{Proofs: []byte("the write's stripe chain")}}
	require.NoError(t, add.MarshalCBOR(&addArgs))
	require.NoError(t, worker.Start(ctx))
	t.Cleanup(func() { _ = worker.Stop(context.Background()) })
	failedAdd, err := worker.Submit(ctx, taskrunner.Spec{Queue: spacestripequeue.Name, Subject: spacequeuelib.Subject(space, stripe), Action: spacequeuelib.AddAction, Args: addArgs.Bytes()})
	require.NoError(t, err)
	_, err = worker.Wait(ctx, spacestripequeue.Name, failedAdd)
	var failed *taskrunner.HandlerError
	require.ErrorAs(t, err, &failed, "the add fails")

	var out bytes.Buffer
	sum, err := releaseStalled(ctx, pool, time.Now().Add(-time.Hour), 100, 2*time.Second, &out)

	require.NoError(t, err)
	require.Equal(t, stalledSummary{Queued: 1, WithAuthority: 1, Released: 1}, sum)
	require.Equal(t, spacestripequeue.ReleaseTask{Proofs: []byte("the write's stripe chain")}, <-ran)
}
