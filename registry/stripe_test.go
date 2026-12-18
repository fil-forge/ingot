package registry_test

import (
	"testing"

	"github.com/fil-forge/libforge/testutil"
	"github.com/fil-forge/ucantone/did"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"

	"github.com/fil-forge/ingot/internal/pgtest"
	"github.com/fil-forge/ingot/registry"
)

// stripeRows is a registry with one space, for tests of the rows a stripe's
// tasks write.
type stripeRows struct {
	pool  *pgxpool.Pool
	reg   *registry.Postgres
	space did.DID
}

func newStripeRows(t *testing.T) stripeRows {
	t.Helper()
	pool := pgtest.New(t)
	return stripeRows{pool: pool, reg: liveRegistry(pool, liveUploadTasks(t, pool)), space: testutil.RandomDID(t)}
}

// commit applies statements in one transaction, as a task's commit does.
func (r stripeRows) commit(t *testing.T, statements ...registry.Statement) {
	t.Helper()
	tx, err := r.pool.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(t.Context()) }()
	for _, st := range statements {
		_, err := tx.Exec(t.Context(), st.SQL, st.Args...)
		require.NoError(t, err, st.SQL)
	}
	require.NoError(t, tx.Commit(t.Context()))
}

// anyParks are the put state of a two-piece stripe's parked pieces. Each
// slot has an add task of its own, as a test double's pieces can; the upload
// service gives every slot of a stripe the same one.
func anyParks() []registry.StripePark {
	return []registry.StripePark{
		{Slot: 0, Digest: multihash.Multihash{0xa0}, Size: 7, AddTask: []byte{1}, AcceptTask: []byte{2}, PutInvocation: []byte{3}},
		{Slot: 1, Digest: multihash.Multihash{0xa1}, Size: 7, AddTask: []byte{5}, AcceptTask: []byte{2}, PutInvocation: []byte{4}},
	}
}

// park records stripe parked in the space, with anyParks.
func (r stripeRows) park(t *testing.T, stripe multihash.Multihash) {
	t.Helper()
	r.commit(t, registry.StripeParked(registry.UploadIntent{Space: r.space, Digest: stripe, Size: 14, State: registry.IntentParked}, anyParks())...)
}

// anyLocated are anyParks' pieces where a receipt locates them.
func anyLocated() []registry.StripePiece {
	return []registry.StripePiece{
		{Slot: 0, Digest: multihash.Multihash{0xa0}, Provider: "did:web:node-0", URL: "http://node-0/piece"},
		{Slot: 1, Digest: multihash.Multihash{0xa1}, Provider: "did:web:node-1", URL: "http://node-1/piece"},
	}
}

// parkedPart records part 1 of an open upload in the space, parked and
// naming stripes, and returns a read of the part's state.
func (r stripeRows) parkedPart(t *testing.T, stripes ...multihash.Multihash) (state func() string) {
	t.Helper()
	require.NoError(t, r.reg.CreateSession(t.Context(), registry.MultipartSession{UploadID: "any-upload", Bucket: "any-bucket", ObjectKey: "any-key", Space: r.space}))
	_, err := r.reg.PutPart(t.Context(), registry.MultipartPart{UploadID: "any-upload", PartNumber: 1, ETagMD5: []byte{1}, Size: 1, BlobDigests: stripes}, nil)
	require.NoError(t, err)
	return func() string {
		t.Helper()
		parts, err := r.reg.ListParts(t.Context(), "any-upload")
		require.NoError(t, err)
		require.Len(t, parts, 1)
		return parts[0].State
	}
}

func TestStripeAcceptedClearsThePutState(t *testing.T) {
	r := newStripeRows(t)
	stripe := multihash.Multihash{0x51}
	r.park(t, stripe)

	r.commit(t, registry.StripeAccepted(r.space, stripe, anyLocated())...)

	parked, err := r.reg.ParkedStripe(t.Context(), r.space, stripe)
	require.NoError(t, err)
	require.Empty(t, parked)
	pieces, err := r.reg.StripePieces(t.Context(), r.space, stripe)
	require.NoError(t, err)
	require.Equal(t, anyLocated(), pieces)
	intent, err := r.reg.GetIntent(t.Context(), r.space, stripe)
	require.NoError(t, err)
	require.Equal(t, registry.IntentAccepted, intent.State)
}

func TestAcceptedStripePartsMarksAPartAcceptedOnceEveryStripeItNamesIsLocated(t *testing.T) {
	r := newStripeRows(t)
	first, second := multihash.Multihash{0x51}, multihash.Multihash{0x52}
	state := r.parkedPart(t, first, second)
	r.commit(t, registry.StripeAccepted(r.space, first, anyLocated())...)
	r.commit(t, registry.AcceptedStripeParts(r.space, first)...)

	// The accept of the second stripe locates it and marks the part in one
	// commit.
	r.commit(t, append(registry.StripeAccepted(r.space, second, anyLocated()), registry.AcceptedStripeParts(r.space, second)...)...)

	require.Equal(t, registry.PartAccepted, state())
}

func TestAcceptedStripePartsLeavesAPartParkedWhileAStripeItNamesIsNotLocated(t *testing.T) {
	stripe, other := multihash.Multihash{0x51}, multihash.Multihash{0x52}
	for _, tc := range []struct {
		name string
		// names are the stripes the part names, and arrange leaves one of
		// them not located.
		names   []multihash.Multihash
		arrange func(t *testing.T, r stripeRows)
	}{
		{"the part names a second stripe, which is not located", []multihash.Multihash{stripe, other}, func(t *testing.T, r stripeRows) {
			r.commit(t, registry.StripeAccepted(r.space, stripe, anyLocated())...)
		}},
		{"the stripe is parked, with no piece located", []multihash.Multihash{stripe}, func(t *testing.T, r stripeRows) {
			r.park(t, stripe)
		}},
		{"one piece of the stripe is not located", []multihash.Multihash{stripe}, func(t *testing.T, r stripeRows) {
			r.park(t, stripe)
			r.commit(t, registry.StripeAccepted(r.space, stripe, anyLocated()[:1])...)
		}},
		{"the stripe has no pieces", []multihash.Multihash{stripe}, func(*testing.T, stripeRows) {}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newStripeRows(t)
			state := r.parkedPart(t, tc.names...)
			tc.arrange(t, r)

			r.commit(t, registry.AcceptedStripeParts(r.space, stripe)...)

			require.Equal(t, registry.PartParked, state())
		})
	}
}

func (r stripeRows) parked(t *testing.T, stripe multihash.Multihash) []registry.StripePark {
	t.Helper()
	parked, err := r.reg.ParkedStripe(t.Context(), r.space, stripe)
	require.NoError(t, err)
	return parked
}

func TestStripeParkedReplacesTheRowsNoReceiptHasLocated(t *testing.T) {
	r := newStripeRows(t)
	stripe := multihash.Multihash{0x51}
	r.park(t, stripe)
	// The same pieces sent again, on allocations of their own.
	again := anyParks()
	for i := range again {
		again[i].AddTask, again[i].PutInvocation = []byte{9}, []byte{byte(10 + i)}
	}

	r.commit(t, registry.StripeParked(registry.UploadIntent{Space: r.space, Digest: stripe, Size: 14, State: registry.IntentParked}, again)...)

	require.Equal(t, again, r.parked(t, stripe))
}

func TestStripeParkedLeavesLocatedRowsAsTheyAre(t *testing.T) {
	r := newStripeRows(t)
	stripe := multihash.Multihash{0x51}
	r.commit(t, registry.StripeAccepted(r.space, stripe, anyLocated())...)

	r.park(t, stripe)

	require.Empty(t, r.parked(t, stripe))
	pieces, err := r.reg.StripePieces(t.Context(), r.space, stripe)
	require.NoError(t, err)
	require.Equal(t, anyLocated(), pieces)
}

func TestStripeParkDroppedClearsThePutStateOfEverySlotTheAddTasksMade(t *testing.T) {
	r := newStripeRows(t)
	stripe := multihash.Multihash{0x51}
	r.park(t, stripe)

	r.commit(t, registry.StripeParkDropped(r.space, stripe, [][]byte{{1}, {5}}))

	require.Empty(t, r.parked(t, stripe))
	pieces, err := r.reg.StripePieces(t.Context(), r.space, stripe)
	require.NoError(t, err)
	require.Equal(t, []registry.StripePiece{{Slot: 0, Digest: multihash.Multihash{0xa0}}, {Slot: 1, Digest: multihash.Multihash{0xa1}}}, pieces)
}

func TestStripeParkDroppedLeavesAParkOtherAddTasksMade(t *testing.T) {
	r := newStripeRows(t)
	stripe := multihash.Multihash{0x51}
	r.park(t, stripe)

	r.commit(t, registry.StripeParkDropped(r.space, stripe, [][]byte{{9}})) // no add task of anyParks

	require.Equal(t, anyParks(), r.parked(t, stripe))
}

func sumOf(t *testing.T, s string) multihash.Multihash {
	t.Helper()
	d, err := multihash.Sum([]byte(s), multihash.SHA2_256, -1)
	require.NoError(t, err, "multihash")
	return d
}

func TestPieceLocations(t *testing.T) {
	pool := pgtest.New(t)
	pg := registry.NewPostgres(pool)
	ctx := t.Context()
	space := testutil.RandomDID(t)
	stripe, located, started := sumOf(t, "any stripe"), sumOf(t, "a located piece"), sumOf(t, "a piece with no location yet")
	sts := registry.StripeStarted(registry.UploadIntent{Space: space, Digest: stripe, Size: 1}, []multihash.Multihash{located, started})
	sts = append(sts, registry.StripeAccepted(space, stripe, []registry.StripePiece{{Slot: 0, Digest: located, Provider: "did:web:any-node", URL: "https://any-node.test/piece"}})...)
	for _, st := range sts {
		_, err := pool.Exec(ctx, st.SQL, st.Args...)
		require.NoError(t, err, "exec %q", st.SQL)
	}

	t.Run("returns the node and URL the stripe's receipt located the piece at", func(t *testing.T) {
		locs, err := pg.PieceLocations(ctx, space, located)
		require.NoError(t, err)
		require.Equal(t, []registry.BlobLocation{{Space: space, Digest: located, Provider: "did:web:any-node", URL: "https://any-node.test/piece", Size: locs[0].Size}}, locs)
	})
	t.Run("finds no piece the receipt has not located", func(t *testing.T) {
		locs, err := pg.PieceLocations(ctx, space, started)
		require.NoError(t, err)
		require.Empty(t, locs)
	})
	t.Run("finds no piece in another space", func(t *testing.T) {
		locs, err := pg.PieceLocations(ctx, testutil.RandomDID(t), located)
		require.NoError(t, err)
		require.Empty(t, locs)
	})
}

func TestPieceLocationsListEveryCopyInSlotOrder(t *testing.T) {
	pool := pgtest.New(t)
	pg := registry.NewPostgres(pool)
	ctx := t.Context()
	space := testutil.RandomDID(t)
	stripe, copy := sumOf(t, "any stripe of copies"), sumOf(t, "the copied blob")
	require.NoError(t, pg.PutStripePieces(ctx, space, stripe, []registry.StripePiece{
		{Slot: 0, Digest: copy, Provider: "did:web:node-a", URL: "https://node-a.test/blob"},
		{Slot: 1, Digest: copy, Provider: "did:web:node-b", URL: "https://node-b.test/blob"},
		{Slot: 2, Digest: copy, Provider: "did:web:node-c", URL: "https://node-c.test/blob"},
	}))

	locs, err := pg.PieceLocations(ctx, space, copy)
	require.NoError(t, err)
	require.Equal(t, []string{"https://node-a.test/blob", "https://node-b.test/blob", "https://node-c.test/blob"}, urlsOf(locs))
}

func TestDeleteStripePiecesForgetsOnlyThatStripe(t *testing.T) {
	pool := pgtest.New(t)
	pg := registry.NewPostgres(pool)
	ctx := t.Context()
	space := testutil.RandomDID(t)
	removed, kept := sumOf(t, "a removed stripe"), sumOf(t, "a kept stripe")
	copy, other := sumOf(t, "the removed stripe's blob"), sumOf(t, "the kept stripe's blob")
	require.NoError(t, pg.PutStripePieces(ctx, space, removed, []registry.StripePiece{{Slot: 0, Digest: copy, Provider: "did:web:node-a", URL: "https://node-a.test/blob"}}))
	require.NoError(t, pg.PutStripePieces(ctx, space, kept, []registry.StripePiece{{Slot: 0, Digest: other, Provider: "did:web:node-a", URL: "https://node-a.test/other"}}))

	require.NoError(t, pg.DeleteStripePieces(ctx, space, removed))

	locs, err := pg.PieceLocations(ctx, space, copy)
	require.NoError(t, err)
	require.Empty(t, locs)
	locs, err = pg.PieceLocations(ctx, space, other)
	require.NoError(t, err)
	require.Equal(t, []string{"https://node-a.test/other"}, urlsOf(locs))
}

func urlsOf(locs []registry.BlobLocation) []string {
	urls := make([]string, len(locs))
	for i, l := range locs {
		urls[i] = l.URL
	}
	return urls
}
