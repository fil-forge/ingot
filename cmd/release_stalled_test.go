package cmd

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"testing"
	"time"

	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	"github.com/fil-forge/ingot/internal/pgtest"
	"github.com/fil-forge/ingot/queue/spaceshardqueue"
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
		kinds[spaceshardqueue.Subject(space, d)] = name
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
		Queues:       []taskrunner.QueueOptions{{Name: spaceshardqueue.Name, Workers: 2}},
		PollInterval: 10 * time.Millisecond,
		Logger:       zaptest.NewLogger(t),
	})
	require.NoError(t, err)
	require.NoError(t, worker.Migrate(ctx))
	err = worker.Handle(spaceshardqueue.Name, spaceshardqueue.ReleaseAction,
		func(ctx context.Context, ex *taskrunner.Exec, task taskrunner.Task) ([]byte, error) {
			switch kinds[task.Subject] {
			case "broken":
				return nil, taskrunner.Permanent(errors.New("no authority"))
			case "slow":
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return []byte(spaceshardqueue.ReleasedResult), nil
		})
	require.NoError(t, err)
	// One stalled upload has a release pending already, due in an hour.
	later := time.Now().Add(time.Hour)
	spec, err := spaceshardqueue.ReleaseTask{}.Spec(space, digests["pending"], later)
	require.NoError(t, err)
	_, err = worker.Submit(ctx, spec)
	require.NoError(t, err)
	require.NoError(t, worker.Start(ctx))
	t.Cleanup(func() { _ = worker.Stop(context.Background()) })

	out.Reset()
	sum, err = releaseStalled(ctx, pool, time.Now().Add(-time.Hour), 100, 2*time.Second, &out)
	require.NoError(t, err)
	want := stalledSummary{Queued: 3, Pending: 1, Released: 1, Failed: 1, Unfinished: 2}
	assert.Equal(t, want, sum, "summary")
	assert.Error(t, sum.err(), "a failed and a pending release exit non-zero")

	report := out.String()
	for name, word := range map[string]string{"released": "released", "broken": "failed", "slow": "pending", "pending": "pending"} {
		assert.Contains(t, report, word+"   "[:9-len(word)]+"  "+space.String()+"  "+hex.EncodeToString(digests[name]), "line for %s", name)
	}
	assert.Contains(t, report, "no authority", "the failure's reason")
	assert.NotContains(t, report, hex.EncodeToString(digests["fresh"]), "the fresh upload")

	// The fresh upload got no release, and the one with a release pending
	// got no second one.
	subjects := []string{spaceshardqueue.Subject(space, digests["fresh"]), spaceshardqueue.Subject(space, digests["pending"])}
	pending, err := worker.Pending(ctx, spaceshardqueue.Name, subjects, taskrunner.WithActions(spaceshardqueue.ReleaseAction))
	require.NoError(t, err)
	assert.Empty(t, pending[subjects[0]], "releases of the fresh upload")
	assert.Len(t, pending[subjects[1]], 1, "releases of the upload with one pending")
}
