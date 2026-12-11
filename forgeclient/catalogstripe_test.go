package forgeclient_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"

	"github.com/fil-forge/ingot/blockstore"
	"github.com/fil-forge/ingot/forgeclient"
	"github.com/fil-forge/ingot/internal/reqscope"
	"github.com/fil-forge/ingot/uploader"
)

// The uploader imports this package, so its ship runs against the fake upload
// service here, in the external test package.
func TestCatalogStripesReturnsTheStripesSubmitShardStoresTheCARAndItsIndexAs(t *testing.T) {
	c, fake, space := forgeclient.StripeFixture(t)
	fg, err := uploader.NewForge(uploader.ForgeConfig{Client: c, PutClient: forgeclient.NodesClient(), CatalogStripes: true})
	require.NoError(t, err)
	car := []byte("any catalog segment")
	path := filepath.Join(t.TempDir(), "segment.car")
	require.NoError(t, os.WriteFile(path, car, 0o600))
	digest, err := multihash.Sum(car, multihash.SHA2_256, -1)
	require.NoError(t, err)
	shard := uploader.CARShard{
		Path:      path,
		Size:      int64(len(car)),
		SHA256:    digest,
		Positions: map[cid.Cid]blockstore.BlockLoc{cid.NewCidV1(cid.Raw, digest): {Offset: 0, Length: uint64(len(car))}},
	}
	// The fixture's client holds the space's /stripe/add delegation.
	ctx := context.WithValue(t.Context(), reqscope.ProofStoreKey(), c)

	_, _, err = fg.SubmitShard(ctx, blockstore.PlaneCatalog, space, shard)
	require.NoError(t, err)

	carStripe, indexStripe, ok, err := fg.CatalogStripes(shard)
	require.NoError(t, err)
	require.True(t, ok, "a Forge that stores catalog shards as stripes names none")
	require.Equal(t, fake.Accepted(), []cid.Cid{carStripe, indexStripe})
}
