package registry

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/fil-forge/ucantone/did"
	mh "github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/fil-forge/ingot/blockstore/locator"
)

// fakeLocStore is a minimal in-test LocationReader + InclusionReader, so the
// locator's lookups are tested without a database. Keyed by string(digest).
type fakeLocStore struct {
	locs   map[string]*BlobLocation
	incs   map[string]*BlobInclusion
	pieces map[string][]BlobLocation
}

func (f fakeLocStore) PieceLocations(_ context.Context, _ did.DID, digest mh.Multihash) ([]BlobLocation, error) {
	return f.pieces[string(digest)], nil
}

func (f fakeLocStore) GetLocation(_ context.Context, _ did.DID, digest mh.Multihash) (*BlobLocation, error) {
	if loc, ok := f.locs[string(digest)]; ok {
		return loc, nil
	}
	return nil, ErrNotFound
}

func (f fakeLocStore) GetInclusion(_ context.Context, _ did.DID, digest mh.Multihash) (*BlobInclusion, error) {
	if inc, ok := f.incs[string(digest)]; ok {
		return inc, nil
	}
	return nil, ErrNotFound
}

const testProviderDID = "did:key:z6MkhaXgBZDvotDkL5257faiztiGiC2QtKLGpbnnEGta2doK"

func mustDigest(t *testing.T, data string) mh.Multihash {
	t.Helper()
	digest, err := mh.Sum([]byte(data), mh.SHA2_256, -1)
	require.NoError(t, err, "multihash")
	return digest
}

func TestLocalLocator_Locate(t *testing.T) {
	ctx := context.Background()
	digest := mustDigest(t, "blob bytes")
	space, err := did.Parse(testProviderDID)
	require.NoError(t, err, "parse space")
	const url = "http://piri:80/blob/z6abc"

	ll := NewLocalLocator(fakeLocStore{locs: map[string]*BlobLocation{
		string(digest): {Space: space, Digest: digest, Provider: testProviderDID, URL: url, Size: 1234},
	}}, fakeLocStore{}, fakeLocStore{})

	locs, err := ll.Locate(ctx, []did.DID{space}, digest)
	require.NoError(t, err, "Locate")
	require.Len(t, locs, 1)
	cm := locs[0].Commitment
	assert.Equal(t, testProviderDID, cm.Node.String(), "Node")
	assert.Equal(t, string(digest), string(cm.Content), "Content digest mismatch")
	assert.True(t, len(cm.Location) == 1 && cm.Location[0].URL().String() == url, "Location = %v, want [%s]", cm.Location, url)
	// Whole blob, End inclusive: [0, size-1] so Forge computes End-Start+1 = size.
	assert.Equal(t, int64(0), locs[0].Range.Start, "Range.Start")
	assert.Equal(t, int64(1233), locs[0].Range.End, "Range.End")
}

// TestLocalLocator_InclusionFallthrough is the retired-catalog-block case: the
// block has no whole-blob location row, but an inclusion row names its shard,
// and the shard has a location. The result must point the retrieval at the
// SHARD (Content = shard digest) with the inner block's byte range.
func TestLocalLocator_InclusionFallthrough(t *testing.T) {
	ctx := context.Background()
	blockDigest := mustDigest(t, "manifest block")
	shardDigest := mustDigest(t, "segment car bytes")
	space, err := did.Parse(testProviderDID)
	require.NoError(t, err, "parse space")
	const url = "http://piri:80/blob/zshard"

	store := fakeLocStore{
		locs: map[string]*BlobLocation{
			string(shardDigest): {Space: space, Digest: shardDigest, Provider: testProviderDID, URL: url, Size: 131033},
		},
		incs: map[string]*BlobInclusion{
			string(blockDigest): {Space: space, Digest: blockDigest, ShardDigest: shardDigest, RangeStart: 52114, RangeEnd: 52420},
		},
	}
	ll := NewLocalLocator(store, store, store)

	locs, err := ll.Locate(ctx, []did.DID{space}, blockDigest)
	require.NoError(t, err, "Locate")
	require.Len(t, locs, 1)
	cm := locs[0].Commitment
	assert.Equal(t, string(shardDigest), string(cm.Content), "Content = %x, want shard digest %x (retrieve reads the shard, ranged)", cm.Content, shardDigest)
	assert.True(t, len(cm.Location) == 1 && cm.Location[0].URL().String() == url, "Location = %v, want [%s]", cm.Location, url)
	assert.Equal(t, int64(52114), locs[0].Range.Start, "Range.Start")
	assert.Equal(t, int64(52420), locs[0].Range.End, "Range.End")
}

// An inclusion whose shard has no location row is a broken write-path
// invariant, not absent data: it must surface as a hard error, never as
// NotFound (which would read as "block was never stored").
func TestLocalLocator_InclusionWithoutShardLocation(t *testing.T) {
	blockDigest := mustDigest(t, "orphaned block")
	shardDigest := mustDigest(t, "unrecorded shard")
	space, _ := did.Parse(testProviderDID)

	store := fakeLocStore{
		incs: map[string]*BlobInclusion{
			string(blockDigest): {Space: space, Digest: blockDigest, ShardDigest: shardDigest, RangeStart: 0, RangeEnd: 10},
		},
	}
	ll := NewLocalLocator(store, store, store)

	_, err := ll.Locate(context.Background(), []did.DID{space}, blockDigest)
	require.Error(t, err, "Locate succeeded, want invariant-violation error")
	var nf locator.NotFoundError
	require.False(t, errors.As(err, &nf), "err = %v, want a non-NotFound error", err)
}

// A stripe's piece has neither a blob location nor an inclusion: its row in
// the stripe's pieces says which node holds it.
func TestLocalLocatorFindsAStripePieceAtItsNode(t *testing.T) {
	piece := mustDigest(t, "a stripe piece")
	space, _ := did.Parse(testProviderDID)
	const url = "http://piri-2:80/blob/zpiece"
	store := fakeLocStore{pieces: map[string][]BlobLocation{
		string(piece): {{Space: space, Digest: piece, Provider: testProviderDID, URL: url, Size: pieceSizeUnknown}},
	}}

	locs, err := NewLocalLocator(store, store, store).Locate(context.Background(), []did.DID{space}, piece)
	require.NoError(t, err, "Locate")
	require.Len(t, locs, 1)
	cm := locs[0].Commitment
	assert.Equal(t, testProviderDID, cm.Node.String(), "Node")
	assert.Equal(t, piece, cm.Content, "Content")
	assert.True(t, len(cm.Location) == 1 && cm.Location[0].URL().String() == url, "Location = %v, want [%s]", cm.Location, url)
}

func TestLocalLocator_NotFound(t *testing.T) {
	space, _ := did.Parse(testProviderDID)
	digest := mustDigest(t, "absent")
	ll := NewLocalLocator(fakeLocStore{}, fakeLocStore{}, fakeLocStore{})

	_, err := ll.Locate(context.Background(), []did.DID{space}, digest)
	var nf locator.NotFoundError
	require.ErrorAs(t, err, &nf, "err = %v, want locator.NotFoundError", err)
}

const otherProviderDID = "did:key:z6MkpTHR8VNsBxYAAWHut2Geadd9jSwuBV8xRoAnwWsdvktH"

// copyRows are the piece rows of a blob stored as a stripe of three copies:
// the first is the copy its blob_locations row also names.
func copyRows(space did.DID, digest mh.Multihash) []BlobLocation {
	return []BlobLocation{
		{Space: space, Digest: digest, Provider: testProviderDID, URL: "http://piri-0/blob", Size: pieceSizeUnknown},
		{Space: space, Digest: digest, Provider: otherProviderDID, URL: "http://piri-1/blob", Size: pieceSizeUnknown},
		{Space: space, Digest: digest, Provider: otherProviderDID, URL: "http://piri-2/blob", Size: pieceSizeUnknown},
	}
}

func locationsOf(locs []locator.Location) []string {
	out := make([]string, len(locs))
	for i, l := range locs {
		out[i] = fmt.Sprintf("%s [%d,%d]", l.Commitment.Location[0].URL().String(), l.Range.Start, l.Range.End)
	}
	return out
}

func TestLocalLocatorListsEveryCopyOfAWholeBlobWithItsSize(t *testing.T) {
	digest := mustDigest(t, "a segment stored as copies")
	space, _ := did.Parse(testProviderDID)
	store := fakeLocStore{
		locs:   map[string]*BlobLocation{string(digest): {Space: space, Digest: digest, Provider: testProviderDID, URL: "http://piri-0/blob", Size: 100}},
		pieces: map[string][]BlobLocation{string(digest): copyRows(space, digest)},
	}

	locs, err := NewLocalLocator(store, store, store).Locate(context.Background(), []did.DID{space}, digest)
	require.NoError(t, err)
	require.Equal(t, []string{"http://piri-0/blob [0,99]", "http://piri-1/blob [0,99]", "http://piri-2/blob [0,99]"}, locationsOf(locs))
}

func TestLocalLocatorListsEveryCopyOfAShardForABlockInIt(t *testing.T) {
	block, shard := mustDigest(t, "a retired block"), mustDigest(t, "its segment, stored as copies")
	space, _ := did.Parse(testProviderDID)
	store := fakeLocStore{
		locs:   map[string]*BlobLocation{string(shard): {Space: space, Digest: shard, Provider: testProviderDID, URL: "http://piri-0/blob", Size: 100}},
		incs:   map[string]*BlobInclusion{string(block): {Space: space, Digest: block, ShardDigest: shard, RangeStart: 10, RangeEnd: 19}},
		pieces: map[string][]BlobLocation{string(shard): copyRows(space, shard)},
	}

	locs, err := NewLocalLocator(store, store, store).Locate(context.Background(), []did.DID{space}, block)
	require.NoError(t, err)
	require.Equal(t, []string{"http://piri-0/blob [10,19]", "http://piri-1/blob [10,19]", "http://piri-2/blob [10,19]"}, locationsOf(locs))
}

func TestLocalLocatorListsEveryCopyOfAStripePiece(t *testing.T) {
	digest := mustDigest(t, "a body stripe's copy")
	space, _ := did.Parse(testProviderDID)
	store := fakeLocStore{pieces: map[string][]BlobLocation{string(digest): copyRows(space, digest)}}

	locs, err := NewLocalLocator(store, store, store).Locate(context.Background(), []did.DID{space}, digest)
	require.NoError(t, err)
	require.Len(t, locs, 3)
	require.Equal(t, "http://piri-2/blob", locs[2].Commitment.Location[0].URL().String())
}

func TestLocalLocatorLeavesOutAnInvalidatedFirstCopyOfAWholeBlob(t *testing.T) {
	digest := mustDigest(t, "a segment whose first copy is gone")
	space, _ := did.Parse(testProviderDID)
	store := fakeLocStore{
		locs: map[string]*BlobLocation{string(digest): {Space: space, Digest: digest, Provider: testProviderDID, URL: "http://piri-0/blob", Size: 100}},
		// piri-0's piece row was invalidated, so PieceLocations no longer lists it.
		pieces: map[string][]BlobLocation{string(digest): copyRows(space, digest)[1:]},
	}

	locs, err := NewLocalLocator(store, store, store).Locate(context.Background(), []did.DID{space}, digest)
	require.NoError(t, err)
	require.Equal(t, []string{"http://piri-1/blob [0,99]", "http://piri-2/blob [0,99]"}, locationsOf(locs))
}
