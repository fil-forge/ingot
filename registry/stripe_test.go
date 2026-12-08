package registry_test

import (
	"testing"

	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"

	"github.com/fil-forge/ingot/internal/pgtest"
	"github.com/fil-forge/ingot/registry"
	"github.com/fil-forge/libforge/testutil"
)

func TestPieceLocation(t *testing.T) {
	pool := pgtest.New(t)
	pg := registry.NewPostgres(pool)
	ctx := t.Context()
	space := testutil.RandomDID(t)
	digest := func(s string) multihash.Multihash {
		d, err := multihash.Sum([]byte(s), multihash.SHA2_256, -1)
		require.NoError(t, err, "multihash")
		return d
	}
	stripe, located, started := digest("any stripe"), digest("a located piece"), digest("a piece with no location yet")
	sts := registry.StripeStarted(registry.UploadIntent{Space: space, Digest: stripe, Size: 1}, []multihash.Multihash{located, started})
	sts = append(sts, registry.StripeAccepted(space, stripe, []registry.StripePiece{{Slot: 0, Digest: located, Provider: "did:web:any-node", URL: "https://any-node.test/piece"}})...)
	for _, st := range sts {
		_, err := pool.Exec(ctx, st.SQL, st.Args...)
		require.NoError(t, err, "exec %q", st.SQL)
	}

	t.Run("returns the node and URL the stripe's receipt located the piece at", func(t *testing.T) {
		loc, err := pg.PieceLocation(ctx, space, located)
		require.NoError(t, err)
		require.Equal(t, registry.BlobLocation{Space: space, Digest: located, Provider: "did:web:any-node", URL: "https://any-node.test/piece", Size: loc.Size}, *loc)
	})
	t.Run("finds no piece the receipt has not located", func(t *testing.T) {
		_, err := pg.PieceLocation(ctx, space, started)
		require.ErrorIs(t, err, registry.ErrNotFound)
	})
	t.Run("finds no piece in another space", func(t *testing.T) {
		_, err := pg.PieceLocation(ctx, testutil.RandomDID(t), located)
		require.ErrorIs(t, err, registry.ErrNotFound)
	})
}
