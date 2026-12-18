package spacestripequeue_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	stripecmds "github.com/fil-forge/libforge/commands/stripe"
	"github.com/fil-forge/libforge/taskrunner"
	"github.com/fil-forge/libforge/taskrunner/taskrunnertest"
	"github.com/fil-forge/libforge/testutil"
	"github.com/fil-forge/ucantone/did"
	"github.com/google/uuid"
	"github.com/ipfs/go-cid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	"github.com/fil-forge/ingot/blockstore"
	"github.com/fil-forge/ingot/internal/authority"
	"github.com/fil-forge/ingot/internal/pgtest"
	"github.com/fil-forge/ingot/internal/testfakes"
	"github.com/fil-forge/ingot/queue/shardqueue"
	"github.com/fil-forge/ingot/queue/spacequeuelib"
	"github.com/fil-forge/ingot/queue/spaceshardqueue"
	"github.com/fil-forge/ingot/queue/spacestripequeue"
	"github.com/fil-forge/ingot/registry"
	"github.com/fil-forge/ingot/uploader"
)

// stripeService stands in for the upload service's side of a stripe: it
// answers a conclude as answer says, by default with the S the pieces'
// digests give and a location for each piece on a node named after its slot.
type stripeService struct {
	uploader.StripeUploader // StartStripe is the body writer's, unused here

	mu        sync.Mutex
	concluded [][]uploader.UploadedBlob
	removed   []cid.Cid
	// answer, when set, replaces the default answer to a conclude.
	answer func(pieces []uploader.UploadedBlob) (cid.Cid, []uploader.BlobLocation, error)
	// onConclude, when set, runs as a conclude arrives.
	onConclude func()
	// removeErr, when set, fails every remove.
	removeErr error
}

func (s *stripeService) ConcludeStripe(_ context.Context, pieces []uploader.UploadedBlob) (cid.Cid, []uploader.BlobLocation, error) {
	s.mu.Lock()
	s.concluded = append(s.concluded, pieces)
	answer, onConclude := s.answer, s.onConclude
	s.mu.Unlock()
	if onConclude != nil {
		onConclude()
	}
	if answer != nil {
		return answer(pieces)
	}
	return stripeOf(pieces), locationsOn("node", pieces), nil
}

func (s *stripeService) RemoveStripe(_ context.Context, _ did.DID, stripe cid.Cid) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.removeErr != nil {
		return s.removeErr
	}
	s.removed = append(s.removed, stripe)
	return nil
}

func (s *stripeService) removedStripes() []cid.Cid {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]cid.Cid(nil), s.removed...)
}

// anyScheme and anySize are the scheme and stored length of the fixture's
// stripes: two data pieces and one parity piece of 1,000 bytes each.
var anyScheme = stripecmds.ReedSolomon(2, 1, 1000)

const anySize = 2000

// stripeOf is S for pieces: the link of the record their digests give.
func stripeOf(pieces []uploader.UploadedBlob) cid.Cid {
	digests := make([]multihash.Multihash, len(pieces))
	for i, p := range pieces {
		digests[i] = p.Digest
	}
	rec, err := stripecmds.RecordFor(anyScheme, anySize, digests)
	if err != nil {
		panic(err)
	}
	s, err := rec.Link()
	if err != nil {
		panic(err)
	}
	return s
}

// locationsOn locates each piece on a node of its own: prefix and its slot.
func locationsOn(prefix string, pieces []uploader.UploadedBlob) []uploader.BlobLocation {
	out := make([]uploader.BlobLocation, len(pieces))
	for slot, p := range pieces {
		node := fmt.Sprintf("%s-%d", prefix, slot)
		out[slot] = uploader.BlobLocation{Provider: "did:web:" + node, URL: "http://" + node + "/piece", Size: p.Size}
	}
	return out
}

// storedPieces is what the registry holds of a stripe's pieces with pieces
// located as locationsOn(prefix, pieces) locates them.
func storedPieces(prefix string, pieces []uploader.UploadedBlob) []registry.StripePiece {
	out := make([]registry.StripePiece, len(pieces))
	for slot, loc := range locationsOn(prefix, pieces) {
		out[slot] = registry.StripePiece{Slot: slot, Digest: pieces[slot].Digest, Provider: loc.Provider, URL: loc.URL}
	}
	return out
}

// commitQueue stands in for a queue whose tasks apply a commit's writes, as
// queue-bucket's do. Its one action applies the writes the test hands it and
// has each queue queue what they owe on it (QueueWrites).
const (
	commitQueue = "queue-any-commit"
	applyAction = "apply"
)

type stripeFixture struct {
	q *spacestripequeue.Queue
	// blobs is the blob queue, beside which the stripe queue runs.
	blobs   *spaceshardqueue.Queue
	reg     *registry.Postgres
	pool    *pgxpool.Pool
	tasks   *taskrunner.Runner
	service *stripeService
	space   did.DID
	// writes carries a commit's writes to the task that applies them, and
	// auth is the authority that task queues their releases with.
	writes chan registry.CommitWrites
	auth   spacequeuelib.Authority
}

// newStripeFixture builds the fixture; each of with changes the stripe
// queue's dependencies before the queue is built.
func newStripeFixture(t *testing.T, with ...func(*spacestripequeue.Deps)) *stripeFixture {
	t.Helper()
	pool := pgtest.New(t)
	tasks, err := taskrunner.New(pool, taskrunner.Options{
		Schema: "ingot",
		Queues: []taskrunner.QueueOptions{
			{Name: commitQueue, Workers: 1},
			{Name: spaceshardqueue.Name, Workers: 2},
			{Name: spacestripequeue.Name, Workers: 2},
			{Name: shardqueue.Name, Workers: 1},
		},
		LeaseTTL:     time.Second,
		PollInterval: 10 * time.Millisecond,
		Node:         "did:web:ingot.test",
		Logger:       zaptest.NewLogger(t),
	})
	require.NoError(t, err)
	reg := registry.NewPostgres(pool)
	cache, err := blockstore.NewBlobCache(filepath.Join(t.TempDir(), "cache"))
	require.NoError(t, err)
	shards, err := shardqueue.New(tasks, shardqueue.Deps{Cache: cache, Intents: reg})
	require.NoError(t, err)
	f := &stripeFixture{reg: reg, pool: pool, tasks: tasks, service: &stripeService{}, space: testutil.RandomDID(t), writes: make(chan registry.CommitWrites, 1)}
	proofs := authority.New(testfakes.NopUploader{})
	f.blobs, err = spaceshardqueue.New(tasks, spaceshardqueue.Deps{
		Intents:   reg,
		Parks:     reg,
		Claims:    reg,
		Locations: reg,
		Remover:   testfakes.NopUploader{},
		Deferred:  testfakes.NopUploader{},
		Streaming: testfakes.NopUploader{},
		Shards:    shards,
		Authority: proofs,
		Logger:    zaptest.NewLogger(t),
	})
	require.NoError(t, err)
	deps := spacestripequeue.Deps{
		Intents:   reg,
		Claims:    reg,
		Stripes:   f.service,
		Pieces:    reg,
		Authority: proofs,
		Logger:    zaptest.NewLogger(t),
	}
	for _, change := range with {
		change(&deps)
	}
	f.q, err = spacestripequeue.New(tasks, deps)
	require.NoError(t, err)
	require.NoError(t, tasks.Handle(commitQueue, applyAction, func(ctx context.Context, ex *taskrunner.Exec, _ taskrunner.Task) ([]byte, error) {
		w := <-f.writes
		if err := w.Apply(ctx, ex); err != nil {
			return nil, err
		}
		if err := spaceshardqueue.QueueWrites(ctx, ex, w, f.auth); err != nil {
			return nil, err
		}
		return nil, spacestripequeue.QueueWrites(ctx, ex, w, f.auth)
	}))
	require.NoError(t, tasks.Migrate(context.Background()))
	require.NoError(t, tasks.Start(context.Background()))
	t.Cleanup(func() { _ = tasks.Stop(context.Background()) })
	return f
}

// apply commits w as a task that applies a commit's writes does.
func (f *stripeFixture) apply(t *testing.T, w registry.CommitWrites) {
	t.Helper()
	f.writes <- w
	_, err := f.tasks.Run(t.Context(), taskrunner.Spec{Queue: commitQueue, Subject: "any-subject", Action: applyAction})
	require.NoError(t, err)
}

// ended is how a task stands: its state, and its result once it has one.
type ended struct{ State, Result string }

// ended returns how each task of action on queue stands, oldest first.
func (f *stripeFixture) ended(t *testing.T, queue, action string) []ended {
	t.Helper()
	tasks, err := taskrunnertest.Tasks(t.Context(), f.pool, "ingot", queue)
	require.NoError(t, err)
	var out []ended
	for _, task := range tasks {
		if task.Action == action {
			out = append(out, ended{task.State, string(task.Result)})
		}
	}
	return out
}

// sentPieces are a stripe's three pieces as they stand once their bytes have
// gone to their nodes: parked under the digests hashed on the way, each with
// the stripe's add and accept tasks and a put invocation of its own. seed
// tells one stripe's pieces from another's.
func sentPieces(t *testing.T, seed string) []uploader.UploadedBlob {
	t.Helper()
	sum := func(of string) multihash.Multihash {
		d, err := multihash.Sum([]byte(of), multihash.SHA2_256, -1)
		require.NoError(t, err)
		return d
	}
	addTask, acceptTask := cid.NewCidV1(cid.Raw, sum(seed+" add")), cid.NewCidV1(cid.Raw, sum(seed+" accept"))
	pieces := make([]uploader.UploadedBlob, 3)
	for slot := range pieces {
		pieces[slot] = uploader.UploadedBlob{
			Digest:        sum(fmt.Sprintf("%s piece %d", seed, slot)),
			Size:          1000,
			AddTask:       addTask,
			AcceptTask:    acceptTask,
			PutInvocation: fmt.Appendf(nil, "%s put %d", seed, slot),
		}
	}
	return pieces
}

// add runs the add of the stripe pieces make, as a write does.
func (f *stripeFixture) add(t *testing.T, pieces []uploader.UploadedBlob) (taskrunner.TaskID, error) {
	t.Helper()
	return f.q.Add(t.Context(), f.space, "any-bucket", stripeOf(pieces), anySize, pieces, spacestripequeue.ReleaseTask{})
}

func (f *stripeFixture) pieces(t *testing.T, s cid.Cid) []registry.StripePiece {
	t.Helper()
	got, err := f.reg.StripePieces(t.Context(), f.space, s.Hash())
	require.NoError(t, err)
	return got
}

func (f *stripeFixture) references(t *testing.T, s cid.Cid) int {
	t.Helper()
	n, err := f.reg.CountReferences(t.Context(), f.space, s.Hash(), uuid.Nil)
	require.NoError(t, err)
	return n
}

func TestAddStripeConcludesThePutsAndRecordsEachPieceWhereTheReceiptLocatesIt(t *testing.T) {
	f := newStripeFixture(t)
	pieces := sentPieces(t, "any")

	_, err := f.add(t, pieces)
	require.NoError(t, err)

	require.Equal(t, [][]uploader.UploadedBlob{pieces}, f.service.concluded)
	require.Equal(t, storedPieces("node", pieces), f.pieces(t, stripeOf(pieces)))
}

func TestAddStripeHoldsAReferenceToTheStripeWhenItConcludesThePuts(t *testing.T) {
	f := newStripeFixture(t)
	pieces := sentPieces(t, "any")
	s := stripeOf(pieces)
	var references int
	var marked []registry.StripePiece
	f.service.onConclude = func() {
		references = f.references(t, s)
		marked = f.pieces(t, s)
	}

	_, err := f.add(t, pieces)
	require.NoError(t, err)

	require.Equal(t, 1, references, "references to the stripe as the conclude arrived")
	require.Len(t, marked, len(pieces), "piece rows that mark the digest as a stripe's as the conclude arrived")
}

func TestAddStripeOfAStripeTheSpaceHoldsRecordsThePiecesWhereTheNewReceiptLocatesThem(t *testing.T) {
	f := newStripeFixture(t)
	pieces := sentPieces(t, "any")
	_, err := f.add(t, pieces)
	require.NoError(t, err)
	// The upload service accepts none of the second write's pieces, and
	// locates the ones the space holds, which a repair has moved since.
	f.service.answer = func(pieces []uploader.UploadedBlob) (cid.Cid, []uploader.BlobLocation, error) {
		return stripeOf(pieces), locationsOn("repaired", pieces), nil
	}

	_, err = f.add(t, pieces)
	require.NoError(t, err)

	require.Equal(t, storedPieces("repaired", pieces), f.pieces(t, stripeOf(pieces)))
	require.Equal(t, 2, f.references(t, stripeOf(pieces)))
}

// A failed add leaves nothing of its stripe: its reference is dropped at
// once, and the release that follows has the upload service remove the
// stripe and forgets its rows.
func TestAddStripeThatFailsRemovesTheStripe(t *testing.T) {
	type answer = func([]uploader.UploadedBlob) (cid.Cid, []uploader.BlobLocation, error)
	for _, tc := range []struct {
		name    string
		answer  answer
		wantErr string
	}{
		{"the accept task failed", func([]uploader.UploadedBlob) (cid.Cid, []uploader.BlobLocation, error) {
			return cid.Undef, nil, fmt.Errorf("%w: PutFailed", uploader.ErrStripeNotAccepted)
		}, "did not accept the stripe"},
		{"the receipt names another stripe", func(pieces []uploader.UploadedBlob) (cid.Cid, []uploader.BlobLocation, error) {
			return stripeOf(sentPieces(t, "another")), locationsOn("node", pieces), nil
		}, "the receipt names stripe"},
		{"the receipt locates too few pieces", func(pieces []uploader.UploadedBlob) (cid.Cid, []uploader.BlobLocation, error) {
			return stripeOf(pieces), locationsOn("node", pieces[1:]), nil
		}, "the receipt locates 2 of 3 pieces"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newStripeFixture(t)
			f.service.answer = tc.answer
			pieces := sentPieces(t, "any")
			s := stripeOf(pieces)

			_, err := f.add(t, pieces)

			require.ErrorContains(t, err, tc.wantErr)
			require.Equal(t, []cid.Cid{s}, f.service.removedStripes())
			require.Empty(t, f.pieces(t, s))
			require.Zero(t, f.references(t, s))
			_, err = f.reg.GetIntent(t.Context(), f.space, s.Hash())
			require.ErrorIs(t, err, registry.ErrNotFound)
		})
	}
}

func TestAddStripeReportsAStripeTheUploadServiceDidNotAccept(t *testing.T) {
	f := newStripeFixture(t)
	f.service.answer = func([]uploader.UploadedBlob) (cid.Cid, []uploader.BlobLocation, error) {
		return cid.Undef, nil, fmt.Errorf("%w: PutFailed", uploader.ErrStripeNotAccepted)
	}

	_, err := f.add(t, sentPieces(t, "any"))

	require.ErrorIs(t, err, uploader.ErrStripeNotAccepted)
}

// release queues the stripe's release due now and waits for it to run.
func (f *stripeFixture) release(t *testing.T, s cid.Cid) {
	t.Helper()
	spec, err := spacestripequeue.ReleaseSpec(f.space, s.Hash(), registry.DueNow(), spacestripequeue.ReleaseTask{})
	require.NoError(t, err)
	f.run(t, spec)
}

// run queues spec, waits for its task to run and returns the task's result.
func (f *stripeFixture) run(t *testing.T, spec taskrunner.Spec) string {
	t.Helper()
	id, err := f.tasks.Submit(t.Context(), spec)
	require.NoError(t, err)
	out, err := f.tasks.Wait(t.Context(), spec.Queue, id)
	require.NoError(t, err)
	return string(out)
}

// drop drops the pending reference an add took, as the commit that claims
// the stripe and the delete that drops the claim do between them.
func (f *stripeFixture) drop(t *testing.T, ref taskrunner.TaskID) {
	t.Helper()
	expiries, err := f.reg.ExpiriesOf(t.Context(), []taskrunner.TaskID{ref})
	require.NoError(t, err)
	require.NoError(t, f.tasks.ExpediteTasks(t.Context(), spacestripequeue.Name, expiries...))
	for _, id := range expiries {
		_, err := f.tasks.Wait(t.Context(), spacestripequeue.Name, id)
		require.NoError(t, err)
	}
}

func TestReleaseOfAStripeNothingReferencesRemovesItAndItsEncryptionParameters(t *testing.T) {
	f := newStripeFixture(t)
	pieces := sentPieces(t, "any")
	s := stripeOf(pieces)
	ref, err := f.add(t, pieces)
	require.NoError(t, err)
	require.NoError(t, f.reg.PutEncryptionParams(t.Context(), registry.BlobEncryptionParams{
		Space: f.space, Digest: s.Hash(), RegionWrappedCEK: []byte("wrapped"), RegionKeyVersion: "v1", HeaderLen: 1, AAD: []byte("aad"),
	}))

	f.drop(t, ref) // the expiry queues the release
	f.q.ReleaseNow(t.Context(), f.space, []multihash.Multihash{s.Hash()})

	require.Equal(t, []cid.Cid{s}, f.service.removedStripes())
	require.Empty(t, f.pieces(t, s))
	_, err = f.reg.GetEncryptionParams(t.Context(), f.space, s.Hash())
	require.ErrorIs(t, err, registry.ErrNotFound)
	_, err = f.reg.GetIntent(t.Context(), f.space, s.Hash())
	require.ErrorIs(t, err, registry.ErrNotFound)
}

func TestReleaseOfAStripeRunsOnTheStripeQueueAndQueuesNoCacheEviction(t *testing.T) {
	f := newStripeFixture(t)
	pieces := sentPieces(t, "any")
	s := stripeOf(pieces)
	ref, err := f.add(t, pieces)
	require.NoError(t, err)

	f.drop(t, ref) // the expiry queues the release
	f.q.ReleaseNow(t.Context(), f.space, []multihash.Multihash{s.Hash()})

	require.Equal(t, []ended{{"succeeded", spacequeuelib.ReleasedResult}}, f.ended(t, spacestripequeue.Name, spacequeuelib.ReleaseAction))
	require.Empty(t, f.ended(t, spaceshardqueue.Name, spacequeuelib.ReleaseAction), "releases on the blob queue")
	require.Equal(t, []cid.Cid{s}, f.service.removedStripes())
	evictions, err := taskrunnertest.Tasks(t.Context(), f.pool, "ingot", shardqueue.Name)
	require.NoError(t, err)
	require.Empty(t, evictions, "tasks on the cache's queue")
}

// unreferenced writes the rows a stripe's add writes before it concludes,
// which nothing references: the intent, and a row for each of pieces.
func (f *stripeFixture) unreferenced(t *testing.T, s cid.Cid, pieces []uploader.UploadedBlob) {
	t.Helper()
	digests := make([]multihash.Multihash, len(pieces))
	for slot, p := range pieces {
		digests[slot] = p.Digest
	}
	for _, st := range registry.StripeStarted(registry.UploadIntent{Space: f.space, Digest: s.Hash(), Size: anySize}, digests) {
		_, err := f.pool.Exec(t.Context(), st.SQL, st.Args...)
		require.NoError(t, err)
	}
}

func TestReleaseOfABlobSendsNoStripeRemoveForADigestThatHasPieceRows(t *testing.T) {
	f := newStripeFixture(t)
	pieces := sentPieces(t, "any")
	s := stripeOf(pieces)
	f.unreferenced(t, s, pieces)
	spec, err := spaceshardqueue.ReleaseSpec(f.space, s.Hash(), registry.DueNow(), spaceshardqueue.ReleaseTask{})
	require.NoError(t, err)

	result := f.run(t, spec)

	require.Equal(t, spacequeuelib.ReleasedResult, result)
	require.Empty(t, f.service.removedStripes())
}

func TestExpiryOfAStripesPendingReferenceRunsOnTheStripeQueueAndRemovesTheStripe(t *testing.T) {
	f := newStripeFixture(t)
	pieces := sentPieces(t, "any")
	s := stripeOf(pieces)
	_, err := f.add(t, pieces)
	require.NoError(t, err)

	// Nothing takes the reference over, and its deadline comes.
	_, err = f.tasks.Expedite(t.Context(), spacestripequeue.Name, spacequeuelib.Subject(f.space, s.Hash()), spacequeuelib.ExpireAction)
	require.NoError(t, err)
	// The first pass waits for the expiry, the second for the release it
	// queues.
	f.q.ReleaseNow(t.Context(), f.space, []multihash.Multihash{s.Hash()})
	f.q.ReleaseNow(t.Context(), f.space, []multihash.Multihash{s.Hash()})

	require.Equal(t, []ended{{"succeeded", ""}}, f.ended(t, spacestripequeue.Name, spacequeuelib.ExpireAction))
	require.Empty(t, f.ended(t, spaceshardqueue.Name, spacequeuelib.ExpireAction), "expiries on the blob queue")
	require.Equal(t, []cid.Cid{s}, f.service.removedStripes())
	require.Zero(t, f.references(t, s))
}

// queued is a task as a commit left it: what it does, to what, and how it
// stands.
type queued struct{ Action, Subject, State string }

// queuedOn returns the tasks on queue, oldest first.
func (f *stripeFixture) queuedOn(t *testing.T, queue string) []queued {
	t.Helper()
	tasks, err := taskrunnertest.Tasks(t.Context(), f.pool, "ingot", queue)
	require.NoError(t, err)
	var out []queued
	for _, task := range tasks {
		out = append(out, queued{task.Action, task.Subject, task.State})
	}
	return out
}

// releaseArgs returns the arguments of the one release on queue.
func (f *stripeFixture) releaseArgs(t *testing.T, queue string) []byte {
	t.Helper()
	tasks, err := taskrunnertest.Tasks(t.Context(), f.pool, "ingot", queue)
	require.NoError(t, err)
	var args [][]byte
	for _, task := range tasks {
		if task.Action == spacequeuelib.ReleaseAction {
			args = append(args, task.Args)
		}
	}
	require.Len(t, args, 1, "releases on %s", queue)
	return args[0]
}

func TestQueueWritesOfACommitHoldingBothKindsQueueEachReleaseAndCancelEachExpiryOnItsOwnQueue(t *testing.T) {
	f := newStripeFixture(t)
	blob, stripe := sentPieces(t, "any")[0].Digest, stripeOf(sentPieces(t, "any")).Hash()
	// The expiry of a pending reference to each, which the commit's claims
	// take over.
	later := time.Now().Add(time.Hour)
	blobExpiry, err := f.tasks.Submit(t.Context(), taskrunner.Spec{Queue: spaceshardqueue.Name, Subject: spacequeuelib.Subject(f.space, blob), Action: spacequeuelib.ExpireAction, NotBefore: &later})
	require.NoError(t, err)
	stripeExpiry, err := f.tasks.Submit(t.Context(), taskrunner.Spec{Queue: spacestripequeue.Name, Subject: spacequeuelib.Subject(f.space, stripe), Action: spacequeuelib.ExpireAction, NotBefore: &later})
	require.NoError(t, err)
	// Another blob and another stripe lose their last claims.
	droppedBlob, droppedStripe := sentPieces(t, "dropped")[0].Digest, stripeOf(sentPieces(t, "dropped")).Hash()
	f.auth = spacequeuelib.Authority{RemoveProofs: []byte("remove chain"), AbortProofs: []byte("abort chain"), StripeProofs: []byte("stripe chain")}

	f.apply(t, registry.CommitWrites{
		Releases:       []registry.BlobRelease{{Space: f.space, Digest: droppedBlob, At: later}},
		StripeReleases: []registry.BlobRelease{{Space: f.space, Digest: droppedStripe, At: later}},
		Expiries:       []taskrunner.TaskID{blobExpiry},
		StripeExpiries: []taskrunner.TaskID{stripeExpiry},
	})

	require.Equal(t, []queued{
		{spacequeuelib.ExpireAction, spacequeuelib.Subject(f.space, blob), "cancelled"},
		{spacequeuelib.ReleaseAction, spacequeuelib.Subject(f.space, droppedBlob), "pending"},
	}, f.queuedOn(t, spaceshardqueue.Name), "tasks on the blob queue")
	require.Equal(t, []queued{
		{spacequeuelib.ExpireAction, spacequeuelib.Subject(f.space, stripe), "cancelled"},
		{spacequeuelib.ReleaseAction, spacequeuelib.Subject(f.space, droppedStripe), "pending"},
	}, f.queuedOn(t, spacestripequeue.Name), "tasks on the stripe queue")
	// Each release carries the chains of its own kind alone.
	var blobRelease spaceshardqueue.ReleaseTask
	require.NoError(t, blobRelease.UnmarshalCBOR(bytes.NewReader(f.releaseArgs(t, spaceshardqueue.Name))))
	require.Equal(t, spaceshardqueue.ReleaseTask{RemoveProofs: []byte("remove chain"), AbortProofs: []byte("abort chain")}, blobRelease)
	var stripeRelease spacestripequeue.ReleaseTask
	require.NoError(t, stripeRelease.UnmarshalCBOR(bytes.NewReader(f.releaseArgs(t, spacestripequeue.Name))))
	require.Equal(t, spacestripequeue.ReleaseTask{Proofs: []byte("stripe chain")}, stripeRelease)
}

func TestABucketCommitThatDropsTheLastClaimsQueuesAStripedVersionsReleaseOnTheStripeQueueAndABlobVersionsOnTheBlobQueue(t *testing.T) {
	f := newStripeFixture(t)
	require.NoError(t, f.reg.Create(t.Context(), "any-bucket", f.space, registry.CreateState{Tenant: testutil.RandomDID(t)}))
	blob, stripe := sentPieces(t, "any")[0].Digest, stripeOf(sentPieces(t, "any")).Hash()
	drop := registry.ClaimDrop{Bucket: "any-bucket", ObjectKey: "any-key", VersionID: "any-version", Space: f.space}
	blobDrop, stripeDrop := drop, drop
	blobDrop.Digest = blob
	// The discarded version's manifest says its body is striped.
	stripeDrop.Digest, stripeDrop.Stripe = stripe, true
	next := cid.NewCidV1(cid.Raw, blob)
	w, err := f.reg.RootCommitWrites(t.Context(), "any-bucket", cid.Undef, next, registry.RootCommit{Drops: []registry.ClaimDrop{blobDrop, stripeDrop}}, nil)
	require.NoError(t, err)

	f.apply(t, w)

	require.Equal(t, []queued{{spacequeuelib.ReleaseAction, spacequeuelib.Subject(f.space, blob), "pending"}}, f.queuedOn(t, spaceshardqueue.Name), "tasks on the blob queue")
	require.Equal(t, []queued{{spacequeuelib.ReleaseAction, spacequeuelib.Subject(f.space, stripe), "pending"}}, f.queuedOn(t, spacestripequeue.Name), "tasks on the stripe queue")
}

func TestFlushOnOneQueueRunsNoTaskOnTheOtherQueue(t *testing.T) {
	flushed := []queued{{spacequeuelib.FlushAction, "any-subject", "succeeded"}}
	t.Run("the stripe queue's", func(t *testing.T) {
		f := newStripeFixture(t)

		require.NoError(t, f.q.Flush(t.Context(), "any-subject", time.Now().Add(5*time.Second)))

		require.Equal(t, flushed, f.queuedOn(t, spacestripequeue.Name), "tasks on the stripe queue")
		require.Empty(t, f.queuedOn(t, spaceshardqueue.Name), "tasks on the blob queue")
	})
	t.Run("the blob queue's", func(t *testing.T) {
		f := newStripeFixture(t)

		require.NoError(t, f.blobs.Flush(t.Context(), "any-subject", time.Now().Add(5*time.Second)))

		require.Equal(t, flushed, f.queuedOn(t, spaceshardqueue.Name), "tasks on the blob queue")
		require.Empty(t, f.queuedOn(t, spacestripequeue.Name), "tasks on the stripe queue")
	})
}

func TestReleaseOfAStripeDoesNothingWhileAReferenceToItRemains(t *testing.T) {
	f := newStripeFixture(t)
	pieces := sentPieces(t, "any")
	s := stripeOf(pieces)
	_, err := f.add(t, pieces) // the add's reference stands
	require.NoError(t, err)

	f.release(t, s)

	require.Empty(t, f.service.removedStripes())
	require.Equal(t, storedPieces("node", pieces), f.pieces(t, s))
}

func TestAddStripeThatFailsLeavesAStripeTheSpaceHoldsAsItWas(t *testing.T) {
	f := newStripeFixture(t)
	pieces := sentPieces(t, "any")
	s := stripeOf(pieces)
	_, err := f.add(t, pieces)
	require.NoError(t, err)
	f.service.answer = func([]uploader.UploadedBlob) (cid.Cid, []uploader.BlobLocation, error) {
		return cid.Undef, nil, fmt.Errorf("%w: StripeExpired", uploader.ErrStripeNotAccepted)
	}

	_, err = f.add(t, pieces)

	require.Error(t, err)
	require.Empty(t, f.service.removedStripes())
	require.Equal(t, storedPieces("node", pieces), f.pieces(t, s))
	intent, err := f.reg.GetIntent(t.Context(), f.space, s.Hash())
	require.NoError(t, err)
	require.Equal(t, registry.IntentAccepted, intent.State)
}

// park runs the add of the stripe pieces make, as the write of a multipart
// part does: the pieces stay parked.
func (f *stripeFixture) park(t *testing.T, pieces []uploader.UploadedBlob) (taskrunner.TaskID, error) {
	t.Helper()
	return f.q.Park(t.Context(), f.space, "any-bucket", stripeOf(pieces), anySize, pieces, spacestripequeue.ReleaseTask{})
}

// parksOf is the put state the registry holds of pieces while their stripe
// is parked.
func parksOf(pieces []uploader.UploadedBlob) []registry.StripePark {
	out := make([]registry.StripePark, len(pieces))
	for slot, p := range pieces {
		out[slot] = registry.StripePark{
			Slot:          slot,
			Digest:        p.Digest,
			Size:          p.Size,
			AddTask:       p.AddTask.Bytes(),
			AcceptTask:    p.AcceptTask.Bytes(),
			PutInvocation: p.PutInvocation,
		}
	}
	return out
}

func (f *stripeFixture) parked(t *testing.T, s cid.Cid) []registry.StripePark {
	t.Helper()
	got, err := f.reg.ParkedStripe(t.Context(), f.space, s.Hash())
	require.NoError(t, err)
	return got
}

func (f *stripeFixture) intentState(t *testing.T, s cid.Cid) string {
	t.Helper()
	intent, err := f.reg.GetIntent(t.Context(), f.space, s.Hash())
	require.NoError(t, err)
	return intent.State
}

// unlocated is what the registry holds of pieces no receipt has located.
func unlocated(pieces []uploader.UploadedBlob) []registry.StripePiece {
	out := make([]registry.StripePiece, len(pieces))
	for slot, p := range pieces {
		out[slot] = registry.StripePiece{Slot: slot, Digest: p.Digest}
	}
	return out
}

func TestParkStripeConcludesNothingAndStoresThePutStateOfEachSlot(t *testing.T) {
	f := newStripeFixture(t)
	pieces := sentPieces(t, "any")
	// Two pieces of one stripe can hold the same bytes.
	pieces[1].Digest = pieces[0].Digest
	s := stripeOf(pieces)

	_, err := f.park(t, pieces)
	require.NoError(t, err)

	require.Empty(t, f.service.concluded)
	require.Equal(t, parksOf(pieces), f.parked(t, s))
	require.Equal(t, unlocated(pieces), f.pieces(t, s))
	require.Equal(t, registry.IntentParked, f.intentState(t, s))
	require.Equal(t, 1, f.references(t, s))
}

func TestParkStripeOfAStripeTheSpaceHasParkedKeepsTheFirstPark(t *testing.T) {
	f := newStripeFixture(t)
	first := sentPieces(t, "any")
	s := stripeOf(first)
	_, err := f.park(t, first)
	require.NoError(t, err)
	// The same bytes sent again: the same digests, on allocations of their
	// own.
	second := sentPieces(t, "any")
	for slot := range second {
		second[slot].PutInvocation = fmt.Appendf(nil, "second put %d", slot)
	}

	_, err = f.park(t, second)
	require.NoError(t, err)

	require.Equal(t, parksOf(first), f.parked(t, s))
	require.Equal(t, 2, f.references(t, s))
}

func TestParkStripeOfAStripeTheSpaceHoldsKeepsItAcceptedAndStoresNoPutState(t *testing.T) {
	f := newStripeFixture(t)
	pieces := sentPieces(t, "any")
	s := stripeOf(pieces)
	_, err := f.add(t, pieces)
	require.NoError(t, err)

	_, err = f.park(t, pieces)
	require.NoError(t, err)

	require.Empty(t, f.parked(t, s))
	require.Equal(t, storedPieces("node", pieces), f.pieces(t, s))
	require.Equal(t, registry.IntentAccepted, f.intentState(t, s))
	require.Equal(t, 2, f.references(t, s))
}

// parkedPart records part 1 of an open upload in the space, parked and
// naming the stripe s, as the commit of the part's write does, and returns a
// read of the part's state.
func (f *stripeFixture) parkedPart(t *testing.T, s cid.Cid) (state func() string) {
	t.Helper()
	require.NoError(t, f.reg.CreateSession(t.Context(), registry.MultipartSession{UploadID: "any-upload", Bucket: "any-bucket", ObjectKey: "any-key", Space: f.space}))
	w, err := f.reg.PartWrites(t.Context(), registry.MultipartPart{
		UploadID: "any-upload", PartNumber: 1, ETagMD5: []byte{1}, Size: anySize, BlobDigests: []multihash.Multihash{s.Hash()},
	}, nil)
	require.NoError(t, err)
	f.apply(t, w)
	return func() string {
		t.Helper()
		parts, err := f.reg.ListParts(t.Context(), "any-upload")
		require.NoError(t, err)
		require.Len(t, parts, 1)
		return parts[0].State
	}
}

// accept queues the stripe's accept and waits for it to end, returning the
// error it failed with for good, if it did. An accept that fails and waits
// to retry has not ended, and the wait gives up on it after a few seconds.
func (f *stripeFixture) accept(t *testing.T, s cid.Cid) error {
	t.Helper()
	spec := spacestripequeue.AcceptSpec(f.space, s.Hash())
	id, err := f.tasks.Submit(t.Context(), spec)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err = f.tasks.Wait(ctx, spec.Queue, id)
	return err
}

func TestAcceptOfAParkedStripeConcludesItsPiecesInSlotOrderAndMarksAcceptedThePartItCompletes(t *testing.T) {
	f := newStripeFixture(t)
	pieces := sentPieces(t, "any")
	s := stripeOf(pieces)
	_, err := f.park(t, pieces)
	require.NoError(t, err)
	partState := f.parkedPart(t, s)

	require.NoError(t, f.accept(t, s))

	require.Equal(t, [][]uploader.UploadedBlob{pieces}, f.service.concluded)
	require.Equal(t, storedPieces("node", pieces), f.pieces(t, s))
	require.Empty(t, f.parked(t, s), "put state left once the stripe is accepted")
	require.Equal(t, registry.IntentAccepted, f.intentState(t, s))
	require.Equal(t, registry.PartAccepted, partState())
}

func TestAcceptOfAStripeTheUploadServiceDoesNotAcceptFailsForGoodClearsThePutStateAndLeavesItsPartParked(t *testing.T) {
	f := newStripeFixture(t)
	pieces := sentPieces(t, "any")
	s := stripeOf(pieces)
	_, err := f.park(t, pieces)
	require.NoError(t, err)
	partState := f.parkedPart(t, s)
	f.service.answer = func([]uploader.UploadedBlob) (cid.Cid, []uploader.BlobLocation, error) {
		return cid.Undef, nil, fmt.Errorf("%w: PutFailed", uploader.ErrStripeNotAccepted)
	}

	err = f.accept(t, s)

	require.ErrorContains(t, err, "did not accept the stripe")
	require.Equal(t, []ended{{"failed", ""}}, f.ended(t, spacestripequeue.Name, spacequeuelib.AcceptAction))
	require.Empty(t, f.parked(t, s), "put state left once the accept has failed for good")
	require.Equal(t, unlocated(pieces), f.pieces(t, s))
	require.Equal(t, registry.PartParked, partState())
	require.Equal(t, registry.IntentParked, f.intentState(t, s))
}

func TestAcceptOfAStripeWaitsToRetryAfterAnyOtherFailureAndKeepsThePark(t *testing.T) {
	f := newStripeFixture(t)
	pieces := sentPieces(t, "any")
	s := stripeOf(pieces)
	_, err := f.park(t, pieces)
	require.NoError(t, err)
	f.service.answer = func([]uploader.UploadedBlob) (cid.Cid, []uploader.BlobLocation, error) {
		return cid.Undef, nil, errors.New("the upload service is unreachable")
	}

	_, err = f.tasks.Submit(t.Context(), spacestripequeue.AcceptSpec(f.space, s.Hash()))
	require.NoError(t, err)
	// The first attempt is over once the task counts a failure, or has
	// ended.
	require.Eventually(t, func() bool {
		tasks, err := taskrunnertest.Tasks(t.Context(), f.pool, "ingot", spacestripequeue.Name)
		require.NoError(t, err)
		for _, task := range tasks {
			if task.Action == spacequeuelib.AcceptAction {
				return task.Attempts > 0 || task.State != "pending"
			}
		}
		return false
	}, 5*time.Second, 10*time.Millisecond, "the accept's first attempt did not end")

	require.Equal(t, []ended{{"pending", ""}}, f.ended(t, spacestripequeue.Name, spacequeuelib.AcceptAction))
	require.Equal(t, parksOf(pieces), f.parked(t, s))
}

func TestAcceptOfAParkedStripeNothingReferencesConcludesNothing(t *testing.T) {
	f := newStripeFixture(t)
	pieces := sentPieces(t, "any")
	s := stripeOf(pieces)
	ref, err := f.park(t, pieces)
	require.NoError(t, err)
	// The reference goes, as its expiry drops it, and the release the
	// expiry queues has yet to run.
	expiries, err := f.reg.ExpiriesOf(t.Context(), []taskrunner.TaskID{ref})
	require.NoError(t, err)
	for _, expiry := range expiries {
		st := registry.DroppedPendingRef(expiry)
		_, err := f.pool.Exec(t.Context(), st.SQL, st.Args...)
		require.NoError(t, err)
	}

	require.NoError(t, f.accept(t, s))

	require.Empty(t, f.service.concluded)
	require.Equal(t, parksOf(pieces), f.parked(t, s))
}

func TestAcceptOfAStripeWithNoParkConcludesNothingAndLeavesItsPartParked(t *testing.T) {
	f := newStripeFixture(t)
	s := stripeOf(sentPieces(t, "any"))
	// A part still names the stripe, whose park an earlier accept dropped.
	partState := f.parkedPart(t, s)

	require.NoError(t, f.accept(t, s))

	require.Empty(t, f.service.concluded)
	require.Equal(t, registry.PartParked, partState())
}

func TestAcceptOfAStripeTheSpaceHoldsConcludesNothingAndMarksAcceptedThePartItCompletes(t *testing.T) {
	f := newStripeFixture(t)
	pieces := sentPieces(t, "any")
	s := stripeOf(pieces)
	_, err := f.add(t, pieces) // an object's write, which concludes the stripe
	require.NoError(t, err)
	_, err = f.park(t, pieces) // a part of the same bytes
	require.NoError(t, err)
	partState := f.parkedPart(t, s)

	require.NoError(t, f.accept(t, s))

	require.Equal(t, [][]uploader.UploadedBlob{pieces}, f.service.concluded, "concludes: the object write's alone")
	require.Equal(t, registry.PartAccepted, partState())
}

func TestReleaseOfAParkedStripeRemovesItAndDeletesItsRows(t *testing.T) {
	f := newStripeFixture(t)
	pieces := sentPieces(t, "any")
	s := stripeOf(pieces)
	ref, err := f.park(t, pieces)
	require.NoError(t, err)

	f.drop(t, ref) // the expiry queues the release
	f.q.ReleaseNow(t.Context(), f.space, []multihash.Multihash{s.Hash()})

	require.Equal(t, []cid.Cid{s}, f.service.removedStripes())
	require.Empty(t, f.pieces(t, s))
	require.Empty(t, f.parked(t, s))
	_, err = f.reg.GetIntent(t.Context(), f.space, s.Hash())
	require.ErrorIs(t, err, registry.ErrNotFound)
}

// acceptsOf are the queues and subjects of specs, each of which must be an
// accept.
func acceptsOf(t *testing.T, specs []taskrunner.Spec) [][2]string {
	t.Helper()
	var out [][2]string
	for _, spec := range specs {
		require.Equal(t, spacequeuelib.AcceptAction, spec.Action)
		out = append(out, [2]string{spec.Queue, spec.Subject})
	}
	return out
}

func TestAcceptSpecsReturnsTheAcceptOfEachDigestWithNonePendingOnItsOwnQueue(t *testing.T) {
	f := newStripeFixture(t)
	onStripeQueue, onBlobQueue := stripeOf(sentPieces(t, "any")).Hash(), stripeOf(sentPieces(t, "another")).Hash()
	// An accept of one digest waits on the stripe queue, and one of the
	// other on the blob queue.
	later := time.Now().Add(time.Hour)
	for _, spec := range []taskrunner.Spec{spacestripequeue.AcceptSpec(f.space, onStripeQueue), spaceshardqueue.AcceptSpec(f.space, onBlobQueue)} {
		spec.NotBefore = &later
		_, err := f.tasks.Submit(t.Context(), spec)
		require.NoError(t, err)
	}

	stripes, err := f.q.AcceptSpecs(t.Context(), f.space, []multihash.Multihash{onStripeQueue, onBlobQueue})
	require.NoError(t, err)
	blobs, err := f.blobs.AcceptSpecs(t.Context(), f.space, []multihash.Multihash{onStripeQueue, onBlobQueue})
	require.NoError(t, err)

	require.Equal(t, [][2]string{{spacestripequeue.Name, spacequeuelib.Subject(f.space, onBlobQueue)}}, acceptsOf(t, stripes), "the stripe queue's")
	require.Equal(t, [][2]string{{spaceshardqueue.Name, spacequeuelib.Subject(f.space, onStripeQueue)}}, acceptsOf(t, blobs), "the blob queue's")
}

func TestExpediteAcceptsBringsForwardTheAcceptsOfItsOwnQueueAndAwaitAcceptsWaitsForThemThere(t *testing.T) {
	f := newStripeFixture(t)
	pieces := sentPieces(t, "any")
	s := stripeOf(pieces)
	_, err := f.park(t, pieces)
	require.NoError(t, err)
	later := time.Now().Add(time.Hour)
	spec := spacestripequeue.AcceptSpec(f.space, s.Hash())
	spec.NotBefore = &later
	id, err := f.tasks.Submit(t.Context(), spec)
	require.NoError(t, err)

	onBlobQueue, err := f.blobs.ExpediteAccepts(t.Context(), f.space)
	require.NoError(t, err)
	due, err := f.q.ExpediteAccepts(t.Context(), f.space)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, f.q.AwaitAccepts(ctx, due[spec.Subject]))

	require.Empty(t, onBlobQueue, "accepts brought forward on the blob queue")
	require.Equal(t, map[string][]taskrunner.TaskID{spec.Subject: {id}}, due)
	require.Equal(t, storedPieces("node", pieces), f.pieces(t, s), "the stripe's pieces once the wait is over")
}

func TestParkStripeAfterAnAcceptThatFailedForGoodParksTheNewPiecesOverItsRows(t *testing.T) {
	f := newStripeFixture(t)
	first := sentPieces(t, "any")
	s := stripeOf(first)
	_, err := f.park(t, first)
	require.NoError(t, err)
	f.service.answer = func([]uploader.UploadedBlob) (cid.Cid, []uploader.BlobLocation, error) {
		return cid.Undef, nil, fmt.Errorf("%w: PutFailed", uploader.ErrStripeNotAccepted)
	}
	require.Error(t, f.accept(t, s))
	// The same bytes sent again: the same digests, on allocations of their
	// own.
	second := sentPieces(t, "any")
	for slot := range second {
		second[slot].PutInvocation = fmt.Appendf(nil, "second put %d", slot)
	}

	_, err = f.park(t, second)
	require.NoError(t, err)

	require.Equal(t, parksOf(second), f.parked(t, s))
}

func TestReleaseOfAStripeOnAQueueWithNoStripeUploaderFailsAndKeepsTheStripesEncryptionParameters(t *testing.T) {
	f := newStripeFixture(t, func(d *spacestripequeue.Deps) { d.Stripes = nil })
	pieces := sentPieces(t, "any")
	s := stripeOf(pieces)
	f.unreferenced(t, s, pieces)
	params := registry.BlobEncryptionParams{
		Space: f.space, Digest: s.Hash(), RegionWrappedCEK: []byte("wrapped"), RegionKeyVersion: "v1", HeaderLen: 1, AAD: []byte("aad"),
	}
	require.NoError(t, f.reg.PutEncryptionParams(t.Context(), params))
	spec, err := spacestripequeue.ReleaseSpec(f.space, s.Hash(), registry.DueNow(), spacestripequeue.ReleaseTask{})
	require.NoError(t, err)
	id, err := f.tasks.Submit(t.Context(), spec)
	require.NoError(t, err)

	_, err = f.tasks.Wait(t.Context(), spec.Queue, id)

	require.ErrorContains(t, err, "no stripe uploader")
	got, err := f.reg.GetEncryptionParams(t.Context(), f.space, s.Hash())
	require.NoError(t, err)
	require.Equal(t, &params, got)
	require.Equal(t, unlocated(pieces), f.pieces(t, s))
}

// releaseLater queues the release of the stripe s in space, due in an hour,
// as a commit queues it after its reader grace.
func (f *stripeFixture) releaseLater(t *testing.T, space did.DID, s cid.Cid) {
	t.Helper()
	spec, err := spacestripequeue.ReleaseSpec(space, s.Hash(), time.Now().Add(time.Hour), spacestripequeue.ReleaseTask{})
	require.NoError(t, err)
	_, err = f.tasks.Submit(t.Context(), spec)
	require.NoError(t, err)
}

func TestDrainSpaceRunsAStripeReleaseStillInsideItsGraceNow(t *testing.T) {
	f := newStripeFixture(t)
	pieces := sentPieces(t, "any")
	s := stripeOf(pieces)
	f.unreferenced(t, s, pieces)
	f.releaseLater(t, f.space, s)

	require.NoError(t, f.q.DrainSpace(t.Context(), f.space))

	require.Equal(t, []cid.Cid{s}, f.service.removedStripes())
	require.Empty(t, f.pieces(t, s))
}

// The release fails and waits to retry, which holds its subject, so the
// drain gives up once its time is out: a test of about 30 seconds.
func TestDrainSpaceTellsTheCallerToRetryWhenAStripeReleaseCannotFinish(t *testing.T) {
	f := newStripeFixture(t)
	f.service.removeErr = errors.New("the upload service is unreachable")
	pieces := sentPieces(t, "any")
	s := stripeOf(pieces)
	f.unreferenced(t, s, pieces)
	f.releaseLater(t, f.space, s)

	err := f.q.DrainSpace(t.Context(), f.space)

	require.EqualError(t, err, "the space's stripes' releases did not finish in time; retry")
	require.Equal(t, unlocated(pieces), f.pieces(t, s))
}

func TestDrainSpaceLeavesAnotherSpacesStripeReleasePending(t *testing.T) {
	f := newStripeFixture(t)
	other := testutil.RandomDID(t)
	s := stripeOf(sentPieces(t, "any"))
	f.releaseLater(t, other, s)

	require.NoError(t, f.q.DrainSpace(t.Context(), f.space))

	require.Equal(t, []queued{{spacequeuelib.ReleaseAction, spacequeuelib.Subject(other, s.Hash()), "pending"}}, f.queuedOn(t, spacestripequeue.Name))
	require.Empty(t, f.service.removedStripes())
}

func TestPinTakesAReferenceOnTheStripeQueueToAStripeTheSpaceHolds(t *testing.T) {
	f := newStripeFixture(t)
	pieces := sentPieces(t, "any")
	s := stripeOf(pieces)
	_, err := f.add(t, pieces)
	require.NoError(t, err)

	_, err = f.q.Pin(t.Context(), f.space, "any-bucket", s, spacestripequeue.ReleaseTask{})

	require.NoError(t, err)
	require.Equal(t, 2, f.references(t, s))
	require.Equal(t, [][]uploader.UploadedBlob{pieces}, f.service.concluded, "a pin concludes nothing")
	require.Empty(t, f.ended(t, spaceshardqueue.Name, spacequeuelib.AddAction), "adds on the blob queue")
}

func TestPinFailsForAStripeTheSpaceDoesNotHold(t *testing.T) {
	f := newStripeFixture(t)
	s := stripeOf(sentPieces(t, "any"))

	_, err := f.q.Pin(t.Context(), f.space, "any-bucket", s, spacestripequeue.ReleaseTask{})

	require.ErrorIs(t, err, spacestripequeue.ErrStripeGone)
	require.Zero(t, f.references(t, s))
}
