package spaceshardqueue_test

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	stripecmds "github.com/fil-forge/libforge/commands/stripe"
	"github.com/fil-forge/libforge/taskrunner"
	"github.com/fil-forge/libforge/testutil"
	"github.com/fil-forge/ucantone/did"
	"github.com/google/uuid"
	"github.com/ipfs/go-cid"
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

type stripeFixture struct {
	q       *spaceshardqueue.Queue
	reg     *registry.Postgres
	tasks   *taskrunner.Runner
	service *stripeService
	space   did.DID
}

func newStripeFixture(t *testing.T) *stripeFixture {
	t.Helper()
	pool := pgtest.New(t)
	tasks, err := taskrunner.New(pool, taskrunner.Options{
		Schema: "ingot",
		Queues: []taskrunner.QueueOptions{
			{Name: spaceshardqueue.Name, Workers: 2},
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
		Pieces:    reg,
		Remover:   testfakes.NopUploader{},
		Deferred:  testfakes.NopUploader{},
		Streaming: testfakes.NopUploader{},
		Stripes:   service,
		Shards:    shards,
		Authority: authority.New(testfakes.NopUploader{}),
		Logger:    zaptest.NewLogger(t),
	})
	require.NoError(t, err)
	require.NoError(t, tasks.Migrate(context.Background()))
	require.NoError(t, tasks.Start(context.Background()))
	t.Cleanup(func() { _ = tasks.Stop(context.Background()) })
	return &stripeFixture{q: q, reg: reg, tasks: tasks, service: service, space: testutil.RandomDID(t)}
}

// sentPieces are a stripe's three pieces as they stand once their bytes have
// gone to their nodes: parked under the digests hashed on the way. seed
// tells one stripe's pieces from another's.
func sentPieces(t *testing.T, seed string) []uploader.UploadedBlob {
	t.Helper()
	pieces := make([]uploader.UploadedBlob, 3)
	for slot := range pieces {
		d, err := multihash.Sum(fmt.Appendf(nil, "%s piece %d", seed, slot), multihash.SHA2_256, -1)
		require.NoError(t, err)
		pieces[slot] = uploader.UploadedBlob{Digest: d, Size: 1000, PutInvocation: []byte("put")}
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
	spec, err := spaceshardqueue.ReleaseTask{}.Spec(f.space, s.Hash(), registry.DueNow())
	require.NoError(t, err)
	id, err := f.tasks.Submit(t.Context(), spec)
	require.NoError(t, err)
	_, err = f.tasks.Wait(t.Context(), spaceshardqueue.Name, id)
	require.NoError(t, err)
}

// drop drops the pending reference an add took, as the commit that claims
// the stripe and the delete that drops the claim do between them.
func (f *stripeFixture) drop(t *testing.T, ref taskrunner.TaskID) {
	t.Helper()
	expiries, err := f.reg.ExpiriesOf(t.Context(), []taskrunner.TaskID{ref})
	require.NoError(t, err)
	require.NoError(t, f.tasks.ExpediteTasks(t.Context(), spaceshardqueue.Name, expiries...))
	for _, id := range expiries {
		_, err := f.tasks.Wait(t.Context(), spaceshardqueue.Name, id)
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
