package registry_test

import (
	"testing"

	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"

	"github.com/fil-forge/ingot/internal/pgtest"
	"github.com/fil-forge/ingot/registry"
	"github.com/fil-forge/libforge/testutil"
)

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

func TestInvalidatePieceLocationDropsOnlyThatNodesCopy(t *testing.T) {
	pool := pgtest.New(t)
	pg := registry.NewPostgres(pool)
	ctx := t.Context()
	space := testutil.RandomDID(t)
	stripe, copy := sumOf(t, "any stripe of copies"), sumOf(t, "the copied blob")
	require.NoError(t, pg.PutStripePieces(ctx, space, stripe, []registry.StripePiece{
		{Slot: 0, Digest: copy, Provider: "did:web:node-a", URL: "https://node-a.test/blob"},
		{Slot: 1, Digest: copy, Provider: "did:web:node-b", URL: "https://node-b.test/blob"},
	}))

	require.NoError(t, pg.InvalidatePieceLocation(ctx, space, copy, "did:web:node-a"))

	locs, err := pg.PieceLocations(ctx, space, copy)
	require.NoError(t, err)
	require.Equal(t, []string{"https://node-b.test/blob"}, urlsOf(locs))
}

func urlsOf(locs []registry.BlobLocation) []string {
	urls := make([]string, len(locs))
	for i, l := range locs {
		urls[i] = l.URL
	}
	return urls
}
