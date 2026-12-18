package s3frontend

import (
	"context"
	"fmt"

	"github.com/fil-forge/ucantone/did"
	"github.com/ipfs/go-cid"

	"github.com/fil-forge/ingot/blockstore"
	msbucket "github.com/fil-forge/ingot/bucket"
	"github.com/fil-forge/ingot/mst"
)

// VersionTotals is what a bucket's catalog holds at one root: its versions,
// delete markers included, and their bytes as S3 bills them.
type VersionTotals struct {
	Objects int64
	Bytes   int64
}

// CountVersions walks the catalog of the bucket in space at root and counts
// every version of every key, current and noncurrent, with its body's size.
// A version's size is only in its manifest, so this reads every manifest the
// root reaches. It counts what a bucket's totals count for its versions; the
// parts of uploads in progress are not in the catalog.
func CountVersions(ctx context.Context, read blockstore.Reader, space did.DID, root cid.Cid) (VersionTotals, error) {
	var totals VersionTotals
	if !root.Defined() {
		return totals, nil
	}
	count := func(mf *msbucket.ObjectManifest) {
		totals.Objects++
		totals.Bytes += mf.Body.Size
	}
	manifest := func(c cid.Cid) error {
		var em msbucket.EnvelopedManifest
		if err := read.Get(ctx, space, c, &em); err != nil {
			return fmt.Errorf("manifest %s: %w", c, err)
		}
		count(em.Manifest)
		return nil
	}
	err := mst.LoadMST(read, space, root).WalkLeavesFromNocache(ctx, "", func(key string, valCid cid.Cid) error {
		var val msbucket.ObjectValue
		if err := read.Get(ctx, space, valCid, &val); err != nil {
			return fmt.Errorf("value of %q: %w", key, err)
		}
		if val.Leaf == nil {
			count(val.Manifest)
			return nil
		}
		if err := manifest(val.Leaf.Current.Manifest); err != nil {
			return err
		}
		if val.Leaf.Prev == nil {
			return nil
		}
		return mst.LoadMST(read, space, *val.Leaf.Prev).WalkLeavesFromNocache(ctx, "", func(_ string, mfCid cid.Cid) error {
			return manifest(mfCid)
		})
	})
	if err != nil {
		return VersionTotals{}, fmt.Errorf("s3frontend: count versions: %w", err)
	}
	return totals, nil
}
