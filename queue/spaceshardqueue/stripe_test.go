package spaceshardqueue_test

import (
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
	"github.com/fil-forge/ingot/queue/spaceshardqueue"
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

// commitQueue stands in for a queue whose tasks apply a commit's writes
// (ApplyWrites), as queue-bucket's do. Its one action applies the writes the
// test hands it.
const (
	commitQueue = "queue-any-commit"
	applyAction = "apply"
)

type stripeFixture struct {
	q       *spaceshardqueue.Queue
	reg     *registry.Postgres
	pool    *pgxpool.Pool
	tasks   *taskrunner.Runner
	service *stripeService
	space   did.DID
	// writes carries a commit's writes to the task that applies them.
	writes chan registry.CommitWrites
}

func newStripeFixture(t *testing.T) *stripeFixture {
	t.Helper()
	pool := pgtest.New(t)
	tasks, err := taskrunner.New(pool, taskrunner.Options{
		Schema: "ingot",
		Queues: []taskrunner.QueueOptions{
			{Name: commitQueue, Workers: 1},
			{Name: spaceshardqueue.Name, Workers: 2},
			{Name: spaceshardqueue.StripeName, Workers: 2},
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
	service := &stripeService{}
	q, err := spaceshardqueue.New(tasks, spaceshardqueue.Deps{
		Intents:   reg,
		Parks:     reg,
		Claims:    reg,
		Locations: reg,
		Remover:   testfakes.NopUploader{},
		Deferred:  testfakes.NopUploader{},
		Streaming: testfakes.NopUploader{},
		Stripes:   service,
		Pieces:    reg,
		Shards:    shards,
		Authority: authority.New(testfakes.NopUploader{}),
		Logger:    zaptest.NewLogger(t),
	})
	require.NoError(t, err)
	writes := make(chan registry.CommitWrites, 1)
	require.NoError(t, tasks.Handle(commitQueue, applyAction, func(ctx context.Context, ex *taskrunner.Exec, _ taskrunner.Task) ([]byte, error) {
		return nil, spaceshardqueue.ApplyWrites(ctx, ex, <-writes, spaceshardqueue.ReleaseTask{})
	}))
	require.NoError(t, tasks.Migrate(context.Background()))
	require.NoError(t, tasks.Start(context.Background()))
	t.Cleanup(func() { _ = tasks.Stop(context.Background()) })
	return &stripeFixture{q: q, reg: reg, pool: pool, tasks: tasks, service: service, space: testutil.RandomDID(t), writes: writes}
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
	return f.q.AddStripe(t.Context(), f.space, "any-bucket", stripeOf(pieces), anySize, pieces, spaceshardqueue.ReleaseTask{})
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
	spec, err := spaceshardqueue.ReleaseTask{}.StripeSpec(f.space, s.Hash(), registry.DueNow())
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
	require.NoError(t, f.tasks.ExpediteTasks(t.Context(), spaceshardqueue.StripeName, expiries...))
	for _, id := range expiries {
		_, err := f.tasks.Wait(t.Context(), spaceshardqueue.StripeName, id)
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

	require.Equal(t, []ended{{"succeeded", spaceshardqueue.ReleasedResult}}, f.ended(t, spaceshardqueue.StripeName, spaceshardqueue.ReleaseAction))
	require.Empty(t, f.ended(t, spaceshardqueue.Name, spaceshardqueue.ReleaseAction), "releases on the blob queue")
	require.Equal(t, []cid.Cid{s}, f.service.removedStripes())
	evictions, err := taskrunnertest.Tasks(t.Context(), f.pool, "ingot", shardqueue.Name)
	require.NoError(t, err)
	require.Empty(t, evictions, "tasks on the cache's queue")
}

func TestReleaseOfABlobSendsNoStripeRemoveForADigestThatHasPieceRows(t *testing.T) {
	f := newStripeFixture(t)
	pieces := sentPieces(t, "any")
	s := stripeOf(pieces)
	digests := make([]multihash.Multihash, len(pieces))
	for slot, p := range pieces {
		digests[slot] = p.Digest
	}
	// The rows a stripe's add writes before it concludes, which nothing
	// references.
	for _, st := range registry.StripeStarted(registry.UploadIntent{Space: f.space, Digest: s.Hash(), Size: anySize}, digests) {
		_, err := f.pool.Exec(t.Context(), st.SQL, st.Args...)
		require.NoError(t, err)
	}
	spec, err := spaceshardqueue.ReleaseTask{}.Spec(f.space, s.Hash(), registry.DueNow())
	require.NoError(t, err)

	result := f.run(t, spec)

	require.Equal(t, spaceshardqueue.ReleasedResult, result)
	require.Empty(t, f.service.removedStripes())
}

func TestExpiryOfAStripesPendingReferenceRunsOnTheStripeQueueAndRemovesTheStripe(t *testing.T) {
	f := newStripeFixture(t)
	pieces := sentPieces(t, "any")
	s := stripeOf(pieces)
	_, err := f.add(t, pieces)
	require.NoError(t, err)

	// Nothing takes the reference over, and its deadline comes.
	_, err = f.tasks.Expedite(t.Context(), spaceshardqueue.StripeName, spaceshardqueue.Subject(f.space, s.Hash()), spaceshardqueue.ExpireAction)
	require.NoError(t, err)
	// The first pass waits for the expiry, the second for the release it
	// queues.
	f.q.ReleaseNow(t.Context(), f.space, []multihash.Multihash{s.Hash()})
	f.q.ReleaseNow(t.Context(), f.space, []multihash.Multihash{s.Hash()})

	require.Equal(t, []ended{{"succeeded", ""}}, f.ended(t, spaceshardqueue.StripeName, spaceshardqueue.ExpireAction))
	require.Empty(t, f.ended(t, spaceshardqueue.Name, spaceshardqueue.ExpireAction), "expiries on the blob queue")
	require.Equal(t, []cid.Cid{s}, f.service.removedStripes())
	require.Zero(t, f.references(t, s))
}

func TestApplyWritesCancelsOnTheStripeQueueTheExpiryOfAStripeReferenceAClaimTakesOver(t *testing.T) {
	f := newStripeFixture(t)
	ref, err := f.add(t, sentPieces(t, "any"))
	require.NoError(t, err)
	expiries, err := f.reg.ExpiriesOf(t.Context(), []taskrunner.TaskID{ref})
	require.NoError(t, err)

	f.apply(t, registry.CommitWrites{StripeExpiries: expiries})

	require.Equal(t, []ended{{"cancelled", ""}}, f.ended(t, spaceshardqueue.StripeName, spaceshardqueue.ExpireAction))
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
	return f.q.ParkStripe(t.Context(), f.space, "any-bucket", stripeOf(pieces), anySize, pieces, spaceshardqueue.ReleaseTask{})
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
	spec := spaceshardqueue.StripeAcceptSpec(f.space, s.Hash())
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
	require.Equal(t, []ended{{"failed", ""}}, f.ended(t, spaceshardqueue.StripeName, spaceshardqueue.AcceptAction))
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

	_, err = f.tasks.Submit(t.Context(), spaceshardqueue.StripeAcceptSpec(f.space, s.Hash()))
	require.NoError(t, err)
	// The first attempt is over once the task counts a failure, or has
	// ended.
	require.Eventually(t, func() bool {
		tasks, err := taskrunnertest.Tasks(t.Context(), f.pool, "ingot", spaceshardqueue.StripeName)
		require.NoError(t, err)
		for _, task := range tasks {
			if task.Action == spaceshardqueue.AcceptAction {
				return task.Attempts > 0 || task.State != "pending"
			}
		}
		return false
	}, 5*time.Second, 10*time.Millisecond, "the accept's first attempt did not end")

	require.Equal(t, []ended{{"pending", ""}}, f.ended(t, spaceshardqueue.StripeName, spaceshardqueue.AcceptAction))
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
		require.Equal(t, spaceshardqueue.AcceptAction, spec.Action)
		out = append(out, [2]string{spec.Queue, spec.Subject})
	}
	return out
}

func TestAcceptSpecsReturnsTheAcceptOnTheQueueNamedOfEachDigestWithNonePendingThere(t *testing.T) {
	for _, queue := range []string{spaceshardqueue.Name, spaceshardqueue.StripeName} {
		t.Run(queue, func(t *testing.T) {
			f := newStripeFixture(t)
			pending, free := stripeOf(sentPieces(t, "pending")).Hash(), stripeOf(sentPieces(t, "free")).Hash()
			// An accept waits on the queue named, and one of the other
			// digest waits on the other queue.
			later := time.Now().Add(time.Hour)
			for _, spec := range []taskrunner.Spec{spaceshardqueue.AcceptSpec(f.space, pending), spaceshardqueue.StripeAcceptSpec(f.space, pending)} {
				if spec.Queue != queue {
					spec.Subject = spaceshardqueue.Subject(f.space, free)
				}
				spec.NotBefore = &later
				_, err := f.tasks.Submit(t.Context(), spec)
				require.NoError(t, err)
			}

			specs, err := f.q.AcceptSpecs(t.Context(), queue, f.space, []multihash.Multihash{pending, free})

			require.NoError(t, err)
			require.Equal(t, [][2]string{{queue, spaceshardqueue.Subject(f.space, free)}}, acceptsOf(t, specs))
		})
	}
}

func TestExpediteAcceptsBringsForwardTheAcceptsOfTheQueueNamedAndAwaitAcceptsWaitsForThemThere(t *testing.T) {
	f := newStripeFixture(t)
	pieces := sentPieces(t, "any")
	s := stripeOf(pieces)
	_, err := f.park(t, pieces)
	require.NoError(t, err)
	later := time.Now().Add(time.Hour)
	spec := spaceshardqueue.StripeAcceptSpec(f.space, s.Hash())
	spec.NotBefore = &later
	id, err := f.tasks.Submit(t.Context(), spec)
	require.NoError(t, err)

	onBlobQueue, err := f.q.ExpediteAccepts(t.Context(), spaceshardqueue.Name, f.space)
	require.NoError(t, err)
	due, err := f.q.ExpediteAccepts(t.Context(), spaceshardqueue.StripeName, f.space)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, f.q.AwaitAccepts(ctx, spaceshardqueue.StripeName, due[spec.Subject]))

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

func TestPinStripeTakesAReferenceOnTheStripeQueueToAStripeTheSpaceHolds(t *testing.T) {
	f := newStripeFixture(t)
	pieces := sentPieces(t, "any")
	s := stripeOf(pieces)
	_, err := f.add(t, pieces)
	require.NoError(t, err)

	_, err = f.q.PinStripe(t.Context(), f.space, "any-bucket", s, spaceshardqueue.ReleaseTask{})

	require.NoError(t, err)
	require.Equal(t, 2, f.references(t, s))
	require.Equal(t, [][]uploader.UploadedBlob{pieces}, f.service.concluded, "a pin concludes nothing")
	require.Empty(t, f.ended(t, spaceshardqueue.Name, spaceshardqueue.AddAction), "adds on the blob queue")
}

func TestPinStripeFailsForAStripeTheSpaceDoesNotHold(t *testing.T) {
	f := newStripeFixture(t)
	s := stripeOf(sentPieces(t, "any"))

	_, err := f.q.PinStripe(t.Context(), f.space, "any-bucket", s, spaceshardqueue.ReleaseTask{})

	require.ErrorIs(t, err, spaceshardqueue.ErrBlobGone)
	require.Zero(t, f.references(t, s))
}
