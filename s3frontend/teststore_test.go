package s3frontend

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/fil-forge/ucantone/did"
	"github.com/fil-forge/ucantone/multikey/ed25519"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	msbucket "github.com/fil-forge/ingot/bucket"
	"github.com/fil-forge/ingot/internal/pgtest"
	"github.com/fil-forge/ingot/internal/testfakes"
	"github.com/fil-forge/ingot/queue/bucketqueue"
	"github.com/fil-forge/ingot/queue/multipartqueue"
	"github.com/fil-forge/ingot/queue/shardqueue"
	"github.com/fil-forge/ingot/queue/spacequeuelib"
	"github.com/fil-forge/ingot/queue/spaceshardqueue"
	"github.com/fil-forge/ingot/queue/spacestripequeue"
	"github.com/fil-forge/ingot/registry"
	"github.com/fil-forge/libforge/taskrunner"
	"github.com/fil-forge/libforge/taskrunner/taskrunnertest"
)

// testStore is what a test backend runs on: the Postgres registry in a
// database of the test's own, the task queues the backend's handlers run on,
// and a bucket authority standing in for hilt. It also answers the few
// questions tests ask that the registry does not, such as which space holds
// a digest.
type testStore struct {
	*registry.Postgres
	testfakes.Authority
	pool *pgxpool.Pool
	// tasks runs one backend's tasks (newBackend).
	tasks *taskrunner.Runner
	// limits are the backend's multipart limits, which a test may change
	// while it runs.
	limits *multipartqueue.Limits
	// blobList is the sizes of the blob lists the backend's commits write,
	// which a test sets before it builds the backend.
	blobList msbucket.BlobListSizes
	// holds are the bucket subjects tests hold (holdBucket), by subject.
	holds sync.Map
}

// stores maps each test backend to the store it runs on, for helpers that
// have only the backend, whose Deps a test may have wrapped.
var stores sync.Map

// storeFor returns the store b runs on.
func storeFor(b *Backend) *testStore {
	s, _ := stores.Load(b)
	return s.(*testStore)
}

// testNode is the node test runners place their tasks on.
const testNode = "did:web:ingot.test"

func newTestStore(t testing.TB) *testStore {
	t.Helper()
	return newTestStoreWithLease(t, time.Second)
}

// newTestStoreWithLease is newTestStore with the task runner's leases lasting
// ttl. Renewal runs every third of the TTL, and a lease it finds expired is
// lost, so a test that holds one through minutes of work under the race
// detector needs longer than the default to survive a late renewal. Tests
// that wait out a lease left to expire need it short.
func newTestStoreWithLease(t testing.TB, ttl time.Duration) *testStore {
	t.Helper()
	pool := pgtest.New(t)
	r, err := taskrunner.New(pool, taskrunner.Options{
		Schema: "ingot",
		// In production's order: a task may run sync children only on the
		// queues after its own.
		Queues: []taskrunner.QueueOptions{
			// Uploads' changes run sync, in their requests; the workers run
			// the auto-aborts and reaps, and the accepts UploadPart queues,
			// which tests delay (Limits.AcceptDelay) so that only they run
			// one (runAccepts) or Complete does. The blobs' accepts an
			// upload's accept queues run on queue-space-shard's workers.
			{Name: multipartqueue.Name, Workers: 2},
			// The workers run the requests' commits and the ships.
			{Name: bucketqueue.Name, Workers: 2},
			{Name: spaceshardqueue.Name, Workers: 2},
			{Name: spacestripequeue.Name, Workers: 2},
			{Name: shardqueue.Name, Workers: 2},
		},
		LeaseTTL:     ttl,
		PollInterval: 10 * time.Millisecond,
		Node:         testNode,
		Logger:       zaptest.NewLogger(t),
	})
	require.NoError(t, err, "task runner")
	require.NoError(t, r.Migrate(context.Background()), "migrate task queues")
	return &testStore{Postgres: registry.NewPostgres(pool), pool: pool, tasks: r}
}

// newBackend builds a backend over deps that runs its tasks on the store's
// runner, and runs the queues until t ends.
func (s *testStore) newBackend(t testing.TB, deps Deps) *Backend {
	t.Helper()
	deps.Tasks = s.tasks
	// A failed release waits for the next sweep (SweepPendingReleases), not
	// a delay, and holds its subject meanwhile, as in production.
	tune := deps.tuneBlobs
	deps.tuneBlobs = func(d *spaceshardqueue.Deps) {
		d.ReleaseRetry = taskrunner.RetryPolicy{First: time.Hour, Max: time.Hour, HoldsSubject: true}
		if tune != nil {
			tune(d)
		}
	}
	tuneBuckets := deps.tuneBuckets
	deps.tuneBuckets = func(d *bucketqueue.Deps) {
		d.BlobList = s.blobList
		if tuneBuckets != nil {
			tuneBuckets(d)
		}
	}
	s.limits = &multipartqueue.Limits{AcceptDelay: time.Hour}
	tuneUploads := deps.tuneUploads
	deps.tuneUploads = func(d *multipartqueue.Deps) {
		s.limits.RehashBudget = d.Limits.RehashBudget
		s.limits.MaxBodyBlobs = d.Limits.MaxBodyBlobs
		d.Limits = s.limits
		if tuneUploads != nil {
			tuneUploads(d)
		}
	}
	b, err := New(deps)
	require.NoError(t, err, "backend")
	require.NoError(t, s.tasks.Handle(shardqueue.Name, shardFlush, func(context.Context, *taskrunner.Exec, taskrunner.Task) ([]byte, error) {
		return nil, nil
	}), "register shard flush")
	require.NoError(t, s.tasks.Handle(bucketqueue.Name, bucketHold, s.runBucketHold), "register bucket hold")
	require.NoError(t, s.tasks.Start(context.Background()), "start task queues")
	stores.Store(b, s)
	t.Cleanup(func() { _ = s.tasks.Stop(context.Background()) })
	return b
}

// bucketHold is a queue-bucket action that occupies its bucket's subject until
// the test lets go (holdBucket), so that what the test queues meanwhile is
// all due when a worker next takes the subject.
const bucketHold = "hold"

// A bucketHolding is one holdBucket's task: held is closed once it runs, and
// it runs until release is closed.
type bucketHolding struct{ held, release chan struct{} }

func (s *testStore) runBucketHold(ctx context.Context, _ *taskrunner.Exec, t taskrunner.Task) ([]byte, error) {
	v, ok := s.holds.Load(t.Subject)
	if !ok {
		return nil, nil
	}
	h := v.(*bucketHolding)
	close(h.held)
	select {
	case <-h.release:
	case <-ctx.Done():
	}
	return nil, nil
}

// holdBucket occupies space's bucket's subject and returns once it does. The
// bucket's tasks queue behind it until the returned function is called.
func (s *testStore) holdBucket(t *testing.T, space did.DID) (release func()) {
	t.Helper()
	h := &bucketHolding{held: make(chan struct{}), release: make(chan struct{})}
	subject := bucketqueue.Subject(space)
	s.holds.Store(subject, h)
	done := make(chan error, 1)
	go func() {
		_, err := s.tasks.Run(context.Background(), taskrunner.Spec{Queue: bucketqueue.Name, Subject: subject, Action: bucketHold})
		done <- err
	}()
	select {
	case <-h.held:
	case err := <-done:
		require.FailNow(t, "the hold ended before it ran", "%v", err)
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the hold never ran")
	}
	var once sync.Once
	release = func() {
		once.Do(func() {
			close(h.release)
			require.NoError(t, <-done, "hold")
		})
	}
	t.Cleanup(release)
	return release
}

// shardFlush is a queue-shard action that does nothing, which settleCache
// runs to wait for the tasks queued on a digest before it.
const shardFlush = "flush"

// settleCache returns once each digest's due queue-shard tasks, such as its
// move into the cache, have run: a sync task on a subject runs after the due
// tasks queued there before it. A delayed eviction is not due, and stays
// queued.
func settleCache(t testing.TB, b *Backend, digests ...multihash.Multihash) {
	t.Helper()
	for _, d := range digests {
		_, err := storeFor(b).tasks.Run(t.Context(), taskrunner.Spec{Queue: shardqueue.Name, Subject: hex.EncodeToString(d), Action: shardFlush})
		require.NoError(t, err, "settle the cache tasks of %x", d)
	}
}

// Create creates the bucket as the registry does, giving it a space and a
// tenant of its own when the test names neither.
func (s *testStore) Create(ctx context.Context, name string, space did.DID, init registry.CreateState) error {
	if !space.Defined() {
		space = randomDID()
	}
	if !init.Tenant.Defined() {
		init.Tenant = randomDID()
	}
	return s.Postgres.Create(ctx, name, space, init)
}

// bk returns the space of the bucket the test backends create, "bk".
func (s *testStore) bk() did.DID {
	st, err := s.Get(context.Background(), "bk")
	if err != nil {
		panic(fmt.Sprintf("bucket bk: %v", err))
	}
	return st.Space
}

// randomDID mints a DID for a bucket's space or tenant.
func randomDID() did.DID {
	id, err := ed25519.Generate()
	if err != nil {
		panic(err)
	}
	return id.KeyDID()
}

// objectTotals returns the objects the bucket has gained and lost over its
// life, as its commits counted them.
func (s *testStore) objectTotals(t testing.TB, bucket string) (added, removed int64) {
	t.Helper()
	require.NoError(t, s.pool.QueryRow(context.Background(),
		`SELECT objects_added, objects_removed FROM ingot.buckets WHERE name = $1`, bucket,
	).Scan(&added, &removed), "read object totals")
	return added, removed
}

// byteTotals returns the bytes the bucket has gained and lost over its life,
// as its commits and its uploads' parts counted them.
func (s *testStore) byteTotals(t testing.TB, bucket string) (added, removed int64) {
	t.Helper()
	require.NoError(t, s.pool.QueryRow(context.Background(),
		`SELECT bytes_added, bytes_removed FROM ingot.buckets WHERE name = $1`, bucket,
	).Scan(&added, &removed), "read byte totals")
	return added, removed
}

// spaceOf returns the one space whose row in table names digest.
func (s *testStore) spaceOf(ctx context.Context, table string, digest multihash.Multihash) (did.DID, error) {
	rows, err := s.pool.Query(ctx, `SELECT space FROM ingot.`+table+` WHERE digest = $1`, []byte(digest))
	if err != nil {
		return did.Undef, err
	}
	defer rows.Close()
	var spaces []string
	for rows.Next() {
		var sp string
		if err := rows.Scan(&sp); err != nil {
			return did.Undef, err
		}
		spaces = append(spaces, sp)
	}
	if err := rows.Err(); err != nil {
		return did.Undef, err
	}
	switch len(spaces) {
	case 0:
		return did.Undef, registry.ErrNotFound
	case 1:
		return did.Parse(spaces[0])
	}
	return did.Undef, fmt.Errorf("digest %x has %s rows in %d spaces", digest, table, len(spaces))
}

// CountClaimRows returns how many object versions in space claim digest.
func (s *testStore) CountClaimRows(ctx context.Context, space did.DID, digest multihash.Multihash) (int, error) {
	var n int
	err := s.pool.QueryRow(ctx, `SELECT count(*) FROM ingot.blob_refs WHERE space = $1 AND digest = $2`, space, []byte(digest)).Scan(&n)
	return n, err
}

// IntentByDigest returns the one intent for digest, in whichever space holds
// it, or ErrNotFound. Intents are keyed by (space, digest); a test that wrote
// the digest to one space need not look the space up.
func (s *testStore) IntentByDigest(ctx context.Context, digest multihash.Multihash) (*registry.UploadIntent, error) {
	space, err := s.spaceOf(ctx, "upload_intents", digest)
	if err != nil {
		return nil, err
	}
	return s.GetIntent(ctx, space, digest)
}

// ParkByDigest is IntentByDigest for parks.
func (s *testStore) ParkByDigest(ctx context.Context, digest multihash.Multihash) (*registry.BlobPark, error) {
	space, err := s.spaceOf(ctx, "blob_parks", digest)
	if err != nil {
		return nil, err
	}
	return s.GetPark(ctx, space, digest)
}

// AgeIntent moves the last state change of every intent for digest back by d,
// as if it had happened that much earlier.
func (s *testStore) AgeIntent(digest multihash.Multihash, d time.Duration) {
	if _, err := s.pool.Exec(context.Background(),
		`UPDATE ingot.upload_intents SET updated_at = updated_at - $2 * interval '1 microsecond' WHERE digest = $1`,
		[]byte(digest), d.Microseconds()); err != nil {
		panic(err)
	}
}

// AgePart moves the part's creation back by d, as if it had been recorded
// that much earlier.
func (s *testStore) AgePart(uploadID string, part int32, d time.Duration) {
	if _, err := s.pool.Exec(context.Background(),
		`UPDATE ingot.multipart_parts SET created_at = created_at - $3 * interval '1 microsecond' WHERE upload_id = $1 AND part_number = $2`,
		uploadID, part, d.Microseconds()); err != nil {
		panic(err)
	}
}

// AgeSession moves the session's creation and last state change back by d.
func (s *testStore) AgeSession(uploadID string, d time.Duration) {
	if _, err := s.pool.Exec(context.Background(),
		`UPDATE ingot.multipart_sessions
		    SET created_at = created_at - $2 * interval '1 microsecond',
		        state_changed_at = state_changed_at - $2 * interval '1 microsecond'
		  WHERE upload_id = $1`,
		uploadID, d.Microseconds()); err != nil {
		panic(err)
	}
}

// JournaledBlocks returns the catalog blocks journaled under segment, by CID
// string.
func (s *testStore) JournaledBlocks(segment uint64) map[string][]byte {
	rows, err := s.pool.Query(context.Background(), `SELECT cid, data FROM ingot.catalog_journal WHERE seq = $1`, int64(segment))
	if err != nil {
		panic(err)
	}
	defer rows.Close()
	out := map[string][]byte{}
	for rows.Next() {
		var c, data []byte
		if err := rows.Scan(&c, &data); err != nil {
			panic(err)
		}
		out[string(c)] = data
	}
	return out
}

// pendingRelease is a release still to run, as a test reads it.
type pendingRelease struct {
	Space     did.DID
	Digest    multihash.Multihash
	NotBefore time.Time
}

// queued lists the store's tasks on queue, read through the runner's test
// package.
func (s *testStore) queued(ctx context.Context, queue string) ([]taskrunnertest.QueuedTask, error) {
	return taskrunnertest.Tasks(ctx, s.pool, "ingot", queue)
}

// spaceQueues are the queues of a space's blobs and of its stripes.
var spaceQueues = []string{spaceshardqueue.Name, spacestripequeue.Name}

// spaceTask is a task on one of spaceQueues, with the queue it is on.
type spaceTask struct {
	Queue string
	taskrunnertest.QueuedTask
}

// queuedSpace lists the store's tasks on spaceQueues.
func (s *testStore) queuedSpace(ctx context.Context) ([]spaceTask, error) {
	var out []spaceTask
	for _, queue := range spaceQueues {
		tasks, err := s.queued(ctx, queue)
		if err != nil {
			return nil, err
		}
		for _, t := range tasks {
			out = append(out, spaceTask{Queue: queue, QueuedTask: t})
		}
	}
	return out, nil
}

// flushSpace runs the no-op of each of spaceQueues on subject, which runs
// what is due there. A release that failed waits to retry holding its
// subject, so the no-op behind it cannot start: its flush expires, which is
// not the caller's failure.
func flushSpace(ctx context.Context, b *Backend, subject string) error {
	for _, flush := range []func(context.Context, string, time.Time) error{b.blobs.Flush, b.stripes.Flush} {
		err := flush(ctx, subject, time.Now().Add(2*time.Second))
		if err != nil && !errors.Is(err, taskrunner.ErrExpired) && !errors.Is(err, context.DeadlineExceeded) {
			return err
		}
	}
	return nil
}

// pendingOnSpace returns the tasks of action pending on each of subjects,
// on spaceQueues.
func (s *testStore) pendingOnSpace(ctx context.Context, subjects []string, action string) (map[string][]taskrunner.TaskID, error) {
	out := map[string][]taskrunner.TaskID{}
	for _, queue := range spaceQueues {
		pending, err := s.tasks.Pending(ctx, queue, subjects, taskrunner.WithActions(action))
		if err != nil {
			return nil, err
		}
		for subject, ids := range pending {
			out[subject] = append(out[subject], ids...)
		}
	}
	return out, nil
}

// ListReleasesBySpace returns the space's pending releases, due or not,
// oldest first.
func (s *testStore) ListReleasesBySpace(ctx context.Context, space did.DID) ([]pendingRelease, error) {
	tasks, err := s.queuedSpace(ctx)
	if err != nil {
		return nil, err
	}
	var out []pendingRelease
	for _, t := range tasks {
		if t.Action != spacequeuelib.ReleaseAction || t.State != "pending" {
			continue
		}
		sp, d, err := spacequeuelib.ParseSubject(t.Subject)
		if err != nil {
			return nil, err
		}
		if sp != space {
			continue
		}
		at := t.Created
		if t.NotBefore != nil {
			at = *t.NotBefore
		}
		out = append(out, pendingRelease{Space: sp, Digest: d, NotBefore: at})
	}
	return out, nil
}

// EnqueueRelease queues the release of digest in space at notBefore, as a
// commit dropping its last claim would, with no authority of its own.
func (s *testStore) EnqueueRelease(ctx context.Context, space did.DID, digest multihash.Multihash, notBefore time.Time) error {
	spec, err := spaceshardqueue.ReleaseSpec(space, digest, notBefore, spaceshardqueue.ReleaseTask{})
	if err != nil {
		return err
	}
	_, err = s.tasks.Submit(ctx, spec)
	return err
}

// ReleasingDigests reports which of digests have a release pending or running
// in space.
func (s *testStore) ReleasingDigests(ctx context.Context, space did.DID, digests []multihash.Multihash) (map[string]bool, error) {
	subjects := make([]string, len(digests))
	for i, d := range digests {
		subjects[i] = spacequeuelib.Subject(space, d)
	}
	pending, err := s.pendingOnSpace(ctx, subjects, spacequeuelib.ReleaseAction)
	if err != nil {
		return nil, err
	}
	out := map[string]bool{}
	for i, d := range digests {
		if len(pending[subjects[i]]) > 0 {
			out[string(d)] = true
		}
	}
	return out, nil
}

// SweepPendingReleases runs every release that is due, in this goroutine, as
// a sweep of due releases did, and returns how many removed their blob: a
// stale release or a deferred one does not count. It runs the queue's no-op
// on each subject with a release pending, which runs what is due there and
// leaves what is not. A release waiting to retry is brought forward first, as
// the sweeper retried a failed release at its next pass; one that fails again
// is left waiting to retry.
func (b *Backend) SweepPendingReleases(ctx context.Context) (int, error) {
	s := storeFor(b)
	// A failed add's expiry, brought forward, runs first: it queues the
	// release the sweep then runs, as the runner's workers would have.
	if err := s.runDueExpiries(ctx, b); err != nil {
		return 0, err
	}
	tasks, err := s.queuedSpace(ctx)
	if err != nil {
		return 0, err
	}
	var subjects []string
	before := map[taskrunner.TaskID]bool{}
	seen := map[string]bool{}
	for _, t := range tasks {
		if t.Action != spacequeuelib.ReleaseAction || t.State != "pending" {
			continue
		}
		before[t.ID] = true
		if !seen[t.Subject] {
			seen[t.Subject] = true
			subjects = append(subjects, t.Subject)
		}
		if t.Attempts > 0 {
			if _, err := storeFor(b).tasks.Expedite(ctx, t.Queue, t.Subject, spacequeuelib.ReleaseAction); err != nil {
				return 0, err
			}
		}
	}
	for _, subject := range subjects {
		if err := flushSpace(ctx, b, subject); err != nil {
			return 0, err
		}
	}
	if tasks, err = s.queuedSpace(ctx); err != nil {
		return 0, err
	}
	n := 0
	for _, t := range tasks {
		if before[t.ID] && t.State == "succeeded" && string(t.Result) == "released" {
			n++
		}
	}
	return n, nil
}

// runDueExpiries runs, in this goroutine, every expire on spaceQueues that
// is due: the queues' no-op on each subject with one pending runs it.
func (s *testStore) runDueExpiries(ctx context.Context, b *Backend) error {
	tasks, err := s.queuedSpace(ctx)
	if err != nil {
		return err
	}
	now := time.Now()
	seen := map[string]bool{}
	for _, t := range tasks {
		if t.Action != spacequeuelib.ExpireAction || t.State != "pending" || seen[t.Subject] {
			continue
		}
		if t.NotBefore != nil && t.NotBefore.After(now) {
			continue
		}
		seen[t.Subject] = true
		if err := flushSpace(ctx, b, t.Subject); err != nil {
			return err
		}
	}
	return nil
}

// PendingExpiries returns the expire tasks pending on digest in space, a
// blob's or a stripe's: the expiries of the pending references writes hold
// on it.
func (s *testStore) PendingExpiries(ctx context.Context, space did.DID, digest multihash.Multihash) ([]taskrunner.TaskID, error) {
	subject := spacequeuelib.Subject(space, digest)
	pending, err := s.pendingOnSpace(ctx, []string{subject}, spacequeuelib.ExpireAction)
	if err != nil {
		return nil, err
	}
	return pending[subject], nil
}

// commitPut commits mf as key's new version, with blobs and the write's
// refs, as a put through the bucket queue: for tests that write a manifest
// no S3 verb would.
func commitPut(ctx context.Context, b *Backend, st *registry.State, key string, mf *msbucket.ObjectManifest, blobs msbucket.BlobRefs, refs map[string]taskrunner.TaskID) error {
	_, _, err := b.commitOne(ctx, st, bucketqueue.KeyChange{Key: key, Put: &bucketqueue.PutChange{Manifest: mf, HasBlobs: blobs != nil, Blobs: blobs, Refs: blobRefTasks(refs)}}, "commit version")
	return err
}

// PutPart records p as an add-part's commit does, outside any task, for
// tests that set up a part directly.
func (s *testStore) PutPart(ctx context.Context, p registry.MultipartPart, tree *registry.PartTree) ([]multihash.Multihash, error) {
	w, err := s.PartWrites(ctx, p, tree)
	if err != nil {
		return nil, err
	}
	// The writes list what they owe by kind, and each kind's releases go on
	// its own queue.
	specs := slices.Clone(w.Spawns)
	for _, r := range w.Releases {
		spec, err := spaceshardqueue.ReleaseSpec(r.Space, r.Digest, r.At, spaceshardqueue.ReleaseTask{})
		if err != nil {
			return nil, err
		}
		specs = append(specs, spec)
	}
	for _, r := range w.StripeReleases {
		spec, err := spacestripequeue.ReleaseSpec(r.Space, r.Digest, r.At, spacestripequeue.ReleaseTask{})
		if err != nil {
			return nil, err
		}
		specs = append(specs, spec)
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	for _, st := range append(w.Guards, w.Statements...) {
		if _, err := tx.Exec(ctx, st.SQL, st.Args...); err != nil {
			return nil, err
		}
	}
	if _, err := s.tasks.SubmitAllTx(ctx, tx, specs); err != nil {
		return nil, err
	}
	if err := s.tasks.CancelTx(ctx, tx, spaceshardqueue.Name, w.Expiries...); err != nil {
		return nil, err
	}
	if err := s.tasks.CancelTx(ctx, tx, spacestripequeue.Name, w.StripeExpiries...); err != nil {
		return nil, err
	}
	var released []multihash.Multihash
	for _, r := range w.Releases {
		released = append(released, r.Digest)
	}
	return released, tx.Commit(ctx)
}

// setSessionState sets uploadID's session state directly, for tests of
// what a change does to an upload in that state.
func (s *testStore) setSessionState(t testing.TB, uploadID, state string) {
	t.Helper()
	_, err := s.pool.Exec(context.Background(),
		`UPDATE ingot.multipart_sessions SET state = $2 WHERE upload_id = $1`, uploadID, state)
	require.NoError(t, err, "set session state")
}

// sweepUploads runs, at once, what each upload's scheduled tasks do once its
// TTL is up: the auto-abort of every open upload, and its releases, and the
// reap of every completed one. It returns how many uploads it removed.
func sweepUploads(ctx context.Context, b *Backend) (int, error) {
	s := storeFor(b)
	rows, err := s.pool.Query(ctx, `SELECT upload_id, state, space FROM ingot.multipart_sessions ORDER BY upload_id`)
	if err != nil {
		return 0, err
	}
	type upload struct{ id, state, space string }
	var uploads []upload
	for rows.Next() {
		var u upload
		if err := rows.Scan(&u.id, &u.state, &u.space); err != nil {
			rows.Close()
			return 0, err
		}
		uploads = append(uploads, u)
	}
	rows.Close()
	n := 0
	for _, u := range uploads {
		if u.state != registry.SessionOpen {
			if err := b.uploads.Reap(ctx, u.id); err != nil {
				return n, err
			}
			n++
			continue
		}
		space, err := did.Parse(u.space)
		if err != nil {
			return n, err
		}
		blobs, stripes, err := b.uploads.Abort(ctx, registry.MultipartSession{UploadID: u.id, Space: space})
		if err != nil {
			return n, err
		}
		b.blobs.ReleaseNow(ctx, space, blobs)
		b.stripes.ReleaseNow(ctx, space, stripes)
		n++
	}
	return n, nil
}

// releaseSpaces returns the spaces of every release queued so far, run or
// not, each once.
func releaseSpaces(t *testing.T, mem *testStore) []did.DID {
	t.Helper()
	tasks, err := mem.queued(context.Background(), spaceshardqueue.Name)
	require.NoError(t, err, "queued releases")
	var out []did.DID
	for _, task := range tasks {
		if task.Action != spacequeuelib.ReleaseAction {
			continue
		}
		space, _, err := spacequeuelib.ParseSubject(task.Subject)
		require.NoError(t, err, "space-shard subject")
		if !slices.Contains(out, space) {
			out = append(out, space)
		}
	}
	return out
}
