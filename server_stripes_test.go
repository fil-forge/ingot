package ingot

import (
	"context"
	"testing"
	"time"

	"github.com/fil-forge/libforge/testutil"
	"github.com/fil-forge/ucantone/did"
	block "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	"github.com/fil-forge/ingot/blockstore"
	"github.com/fil-forge/ingot/internal/pgtest"
	"github.com/fil-forge/ingot/internal/testfakes"
	"github.com/fil-forge/ingot/logstore"
	"github.com/fil-forge/ingot/registry"
	"github.com/fil-forge/ingot/uploader"
)

// stripingUploader names the same two stripes for every shard, and records
// the shards it is asked to name stripes for and to ship.
type stripingUploader struct {
	testfakes.NopUploader
	car, index     cid.Cid
	named, shipped []uploader.CARShard
}

func (u *stripingUploader) CatalogStripes(shard uploader.CARShard) (cid.Cid, cid.Cid, bool, error) {
	u.named = append(u.named, shard)
	return u.car, u.index, true, nil
}

func (u *stripingUploader) SubmitShard(_ context.Context, _ blockstore.Plane, _ did.DID, shard uploader.CARShard) (uploader.BlobLocation, multihash.Multihash, error) {
	u.shipped = append(u.shipped, shard)
	return uploader.BlobLocation{}, nil, nil
}

// shipOneSegment ships one segment of a bucket's log through the flush
// callback and the Stripes hook the server builds from an uploader that
// stores stripes, and returns the uploader and the segment's row.
func shipOneSegment(t *testing.T) (*stripingUploader, logstore.SegmentMeta) {
	t.Helper()
	ctx := t.Context()
	pool := pgtest.New(t)
	reg := registry.NewPostgres(pool)
	space := testutil.RandomDID(t)
	require.NoError(t, reg.Create(ctx, "any-bucket", space, registry.CreateState{Tenant: space}), "Create")
	stripe := func(s string) cid.Cid {
		mh, err := multihash.Sum([]byte(s), multihash.SHA2_256, -1)
		require.NoError(t, err)
		return cid.NewCidV1(cid.DagCBOR, mh)
	}
	up := &stripingUploader{car: stripe("any car stripe"), index: stripe("any index stripe")}
	s, err := logstore.Open(ctx, logstore.Config{
		Dir:    t.TempDir(),
		Bucket: "any-bucket",
		Meta:   reg,
		Catalog: logstore.PlaneConfig{SealBytes: 1 << 20, SealAge: 50 * time.Millisecond, Ship: true,
			Flush:   newBucketFlushFunc(up, reg, reg, reg, "any-bucket", zaptest.NewLogger(t)),
			Stripes: newSegmentStripesFunc(up)},
		Logger: zaptest.NewLogger(t),
	})
	require.NoError(t, err, "Open")
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	blk := block.NewBlock([]byte("any catalog block"))
	_, err = s.AppendBatch(ctx, []block.Block{blk}, blockstore.OpRoot{Bucket: "any-bucket", Root: blk.Cid()})
	require.NoError(t, err, "append")
	// The segment seals on age; a ship runs it, as queue-bucket.ship would.
	require.Eventually(t, func() bool {
		_ = s.Ship(ctx, registry.NewDirectWrites(pool))
		return len(up.shipped) > 0
	}, 5*time.Second, 10*time.Millisecond, "the segment never shipped")
	rows, err := reg.ListSegments(ctx, blockstore.PlaneCatalog, "any-bucket")
	require.NoError(t, err, "ListSegments")
	require.Len(t, rows, 1, "segment rows")
	return up, rows[0]
}

func TestAShipRecordsOnTheSegmentsRowTheStripesItsUploaderNames(t *testing.T) {
	up, row := shipOneSegment(t)

	require.Equal(t, []multihash.Multihash{up.car.Hash(), up.index.Hash()}, []multihash.Multihash{row.CARStripe, row.IndexStripe})
}

func TestAShipNamesTheStripesOfTheShardItSubmits(t *testing.T) {
	up, _ := shipOneSegment(t)

	require.Equal(t, up.shipped, up.named)
}

func TestAShipHasNoStripesHookWhenItsUploaderStoresNoStripes(t *testing.T) {
	require.Nil(t, newSegmentStripesFunc(testfakes.NopUploader{}))
}

func TestASegmentStoredAsCopiesIsRecordedOnlyAsThePiecesOfItsStripe(t *testing.T) {
	ctx := t.Context()
	reg := registry.NewPostgres(pgtest.New(t))
	space := testutil.RandomDID(t)
	digest, err := multihash.Sum([]byte("any segment"), multihash.SHA2_256, -1)
	require.NoError(t, err)
	stripe, err := multihash.Sum([]byte("any segment stripe"), multihash.SHA2_256, -1)
	require.NoError(t, err)
	copies := []uploader.BlobLocation{
		{Provider: "did:web:node-a", URL: "http://node-a/blob"},
		{Provider: "did:web:node-b", URL: "http://node-b/blob"},
		{Provider: "did:web:node-c", URL: "http://node-c/blob"},
	}
	loc := copies[0]
	loc.Stripe, loc.Copies = stripe, copies

	require.NoError(t, putSegmentLocation(ctx, reg, space, digest, 100, loc))

	_, err = reg.GetLocation(ctx, space, digest)
	require.ErrorIs(t, err, registry.ErrNotFound)
	pieces, err := reg.PieceLocations(ctx, space, digest)
	require.NoError(t, err)
	urls := make([]string, len(pieces))
	for i, p := range pieces {
		urls[i] = p.URL
	}
	require.Equal(t, []string{"http://node-a/blob", "http://node-b/blob", "http://node-c/blob"}, urls)
}
