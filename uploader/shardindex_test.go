package uploader

import (
	"encoding/binary"
	"testing"

	"github.com/fil-forge/ingot/blockstore"
	"github.com/fil-forge/libforge/blobindex/datamodel"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"
)

// TestShardIndexBlob_FullSegment: the index of a segment holding as many
// blocks as the log lets one hold (logstore's SealBlocks default) builds.
func TestShardIndexBlob_FullSegment(t *testing.T) {
	positions := make(map[cid.Cid]blockstore.BlockLoc, datamodel.MaxSlices)
	for i := range datamodel.MaxSlices {
		var n [8]byte
		binary.BigEndian.PutUint64(n[:], uint64(i))
		digest, err := multihash.Sum(n[:], multihash.SHA2_256, -1)
		require.NoError(t, err)
		positions[cid.NewCidV1(cid.DagCBOR, digest)] = blockstore.BlockLoc{Offset: uint64(i), Length: 1}
	}
	sha, err := multihash.Sum([]byte("segment"), multihash.SHA2_256, -1)
	require.NoError(t, err)

	_, _, err = shardIndexBlob(CARShard{SHA256: sha, Size: int64(len(positions)), Positions: positions})
	require.NoError(t, err)
}
