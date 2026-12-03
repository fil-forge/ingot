package registry_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/fil-forge/ingot/internal/pgtest"
	"github.com/fil-forge/ingot/queue/spaceshardqueue"
	"github.com/fil-forge/ingot/registry"
	"github.com/fil-forge/libforge/taskrunner"
	"github.com/fil-forge/libforge/taskrunner/taskrunnertest"
	"github.com/fil-forge/libforge/testutil"
)

// An add takes its pending reference once: a second take for the same add,
// as a handler run again after a failed commit makes, returns the expiry
// recorded the first time and submits no second one.
func TestTakePendingRefOnce(t *testing.T) {
	pool := pgtest.New(t)
	r := registry.NewPostgres(pool)
	tasks := liveUploadTasks(t, pool)
	ctx := context.Background()
	space := testutil.RandomDID(t)
	d := intentDigest(t, "taken once")
	add := uuid.Must(uuid.NewV7())
	deadline := time.Now().Add(time.Hour)
	spec := taskrunner.Spec{Queue: spaceshardqueue.Name, Subject: spaceshardqueue.Subject(space, d), Action: spaceshardqueue.ExpireAction, NotBefore: &deadline}

	first, err := r.TakePendingRef(ctx, tasks, add, space, d, deadline, spec)
	require.NoError(t, err, "TakePendingRef")
	again, err := r.TakePendingRef(ctx, tasks, add, space, d, deadline, spec)
	require.NoError(t, err, "TakePendingRef again")

	require.Equal(t, first, again, "the expiry of the second take")
	refs, err := r.CountReferences(ctx, space, d, uuid.Nil)
	require.NoError(t, err, "CountReferences")
	require.Equal(t, 1, refs, "references held")
	expiries, err := r.ExpiriesOf(ctx, []taskrunner.TaskID{add})
	require.NoError(t, err, "ExpiriesOf")
	require.Equal(t, []taskrunner.TaskID{first}, expiries, "the add's expiry")
	queued, err := taskrunnertest.Tasks(ctx, pool, "ingot", spaceshardqueue.Name)
	require.NoError(t, err, "queued tasks")
	require.Len(t, queued, 1, "expiries queued")
	require.Equal(t, first, queued[0].ID, "the queued expiry")
}
