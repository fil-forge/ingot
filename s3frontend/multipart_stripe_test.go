package s3frontend

import (
	"bytes"
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	stripecmds "github.com/fil-forge/libforge/commands/stripe"
	"github.com/fil-forge/versitygw/s3err"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"

	msbucket "github.com/fil-forge/ingot/bucket"
	"github.com/fil-forge/ingot/registry"
)

// partStripes are the stripes the open upload's part n is recorded as.
func partStripes(t *testing.T, b *Backend, uploadID string, n int) []multihash.Multihash {
	t.Helper()
	parts, err := b.multipart.ListParts(context.Background(), uploadID)
	require.NoError(t, err, "ListParts")
	for _, p := range parts {
		if p.PartNumber == n {
			return p.BlobDigests
		}
	}
	require.FailNow(t, "no such part", "part %d", n)
	return nil
}

// requireStripeReleased drains the releases and checks that stripe was
// removed from the nodes and its encryption parameters deleted.
func requireStripeReleased(t *testing.T, b *Backend, mem *testStore, nodes *stripeNodes, stripe multihash.Multihash) {
	t.Helper()
	drainReleases(t, b)
	require.Contains(t, nodes.removedStripes(), msbucket.StripeLink(stripe), "/stripe/remove of the stripe")
	_, err := mem.GetEncryptionParams(context.Background(), mem.bk(), stripe)
	require.ErrorIs(t, err, registry.ErrNotFound, "the encryption parameters under S")
}

func TestUploadPartStoresThePartAsAStripeWhenTheRegionCodes(t *testing.T) {
	for name, tc := range map[string]struct {
		size   int
		scheme string
	}{
		"coded from 5 MiB":         {size: 5 << 20, scheme: "/stripe/rs/0"},
		"three copies under 5 MiB": {size: 5<<20 - 1, scheme: "/stripe/copies/0"},
	} {
		t.Run(name, func(t *testing.T) {
			b, mem, nodes := newStripeBackend(t)
			uploadID := mpCreate(t, b, "any-key", "", "")

			_, err := mpUploadPart(t, b, "any-key", uploadID, 1, testBody(tc.size), nil)

			require.NoError(t, err, "UploadPart")
			sent := nodes.sent()
			require.Len(t, sent, 1, "stripes added")
			require.Equal(t, tc.scheme, sent[0].scheme.Key(), "scheme")
			require.Zero(t, nodes.blobAdds, "blobs added outside a stripe")
			stripes := partStripes(t, b, uploadID, 1)
			require.Len(t, stripes, 1, "the part's stripes")
			pieces, err := mem.StripePieces(context.Background(), mem.bk(), stripes[0])
			require.NoError(t, err, "stripe pieces")
			require.Len(t, pieces, len(sent[0].slots), "pieces recorded")
			for _, p := range pieces {
				require.NotEmpty(t, p.URL, "piece %d is not located: the stripe was not concluded", p.Slot)
			}
		})
	}
}

func TestCompleteMultipartUploadListsThePartsStripesInTheManifest(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	parts := [][]byte{testBody(5 << 20), testBody(70_000)}

	whole := completeAll(t, b, "any-key", parts, []int32{1, 2})

	sent := nodes.sent()
	require.Len(t, sent, 2, "stripes added")
	body := currentBody(t, b, "any-key")
	require.NotNil(t, body.Stripes, "the manifest lists no stripes")
	require.Empty(t, body.Blobs.Head, "the manifest lists blobs")
	var offsets []int64
	var read []byte
	for i, e := range body.Stripes.Head {
		offsets = append(offsets, e.Offset)
		var rec stripecmds.Record
		require.NoError(t, b.read.Get(context.Background(), bucketSpace(t, b), e.Stripe, &rec), "the catalog block under S of part %d", i+1)
		read = append(read, decryptStripe(t, b, e.Stripe, sent[i].envelope(t), len(parts[i]))...)
	}
	require.Equal(t, []int64{0, 5 << 20}, offsets, "stripe offsets")
	require.True(t, string(whole) == string(read), "the object read back from the stripes' data pieces differs from the parts")
	require.Zero(t, nodes.blobAdds, "blobs added outside a stripe")
	assertObjectTree(t, b, "any-key", whole)
}

func TestCompleteMultipartUploadHashesAPartThatLandedAtAnotherOffsetFromItsStripe(t *testing.T) {
	// The short last part lands first, so its tree is hashed at an offset
	// the first part then proves wrong, and Complete reads it back.
	b, _, _ := newStripeBackend(t)
	parts := [][]byte{testBody(5 << 20), testBody(70_000)}

	whole := completeAll(t, b, "any-key", parts, []int32{2, 1})

	assertObjectTree(t, b, "any-key", whole)
}

func TestAbortMultipartUploadRemovesThePartsStripes(t *testing.T) {
	b, mem, nodes := newStripeBackend(t)
	bucket, key := "bk", "any-key"
	uploadID := mpCreate(t, b, key, "", "")
	_, err := mpUploadPart(t, b, key, uploadID, 1, codedBody(), nil)
	require.NoError(t, err, "UploadPart")
	stripe := partStripes(t, b, uploadID, 1)[0]

	require.NoError(t, b.AbortMultipartUpload(context.Background(), &s3.AbortMultipartUploadInput{Bucket: &bucket, Key: &key, UploadId: &uploadID}), "Abort")

	requireStripeReleased(t, b, mem, nodes, stripe)
}

func TestUploadPartRemovesTheStripesOfThePartItReplaces(t *testing.T) {
	b, mem, nodes := newStripeBackend(t)
	uploadID := mpCreate(t, b, "any-key", "", "")
	_, err := mpUploadPart(t, b, "any-key", uploadID, 1, codedBody(), nil)
	require.NoError(t, err, "UploadPart")
	replaced := partStripes(t, b, uploadID, 1)[0]

	_, err = mpUploadPart(t, b, "any-key", uploadID, 1, testBody(5<<20+1), nil)

	require.NoError(t, err, "UploadPart again")
	requireStripeReleased(t, b, mem, nodes, replaced)
	require.NotContains(t, nodes.removedStripes(), msbucket.StripeLink(partStripes(t, b, uploadID, 1)[0]), "the new part's stripe was removed")
}

func TestCompleteMultipartUploadRemovesTheStripesOfAPartItLeavesOut(t *testing.T) {
	b, mem, nodes := newStripeBackend(t)
	uploadID, completed, _ := uploadAll(t, b, "any-key", [][]byte{codedBody(), testBody(70_000)}, []int32{1, 2})
	orphan := partStripes(t, b, uploadID, 2)[0]

	completeUpload(t, b, "any-key", uploadID, completed[:1])

	requireStripeReleased(t, b, mem, nodes, orphan)
	require.Equal(t, []cid.Cid{msbucket.StripeLink(orphan)}, nodes.removedStripes(), "stripes removed")
}

func TestAnExpiredUploadsStripesAreRemoved(t *testing.T) {
	b, mem, nodes := newStripeBackend(t)
	uploadID := mpCreate(t, b, "any-key", "", "")
	_, err := mpUploadPart(t, b, "any-key", uploadID, 1, codedBody(), nil)
	require.NoError(t, err, "UploadPart")
	stripe := partStripes(t, b, uploadID, 1)[0]

	_, err = sweepUploads(context.Background(), b)

	require.NoError(t, err, "the upload's auto-abort")
	requireStripeReleased(t, b, mem, nodes, stripe)
}

func TestUploadPartCopyStoresThePartAsAStripeWhenTheRegionCodes(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	// A source written before the region coded is a body of blobs.
	k := b.stripeK
	b.stripeK = 0
	src := codedBody()
	putObjV(t, b, "any-source", src)
	b.stripeK = k
	blobAdds := nodes.blobAdds
	uploadID := mpCreate(t, b, "any-key", "", "")

	res, err := upc(t, b, "any-key", uploadID, 1, "bk/any-source", nil)

	require.NoError(t, err, "UploadPartCopy")
	sent := nodes.sent()
	require.Len(t, sent, 1, "stripes added")
	require.Equal(t, "/stripe/rs/0", sent[0].scheme.Key(), "scheme")
	require.Equal(t, blobAdds, nodes.blobAdds, "blobs added outside a stripe by the copy")
	completeUpload(t, b, "any-key", uploadID, []types.CompletedPart{completed(res, 1)})
	e := currentBody(t, b, "any-key").Stripes.Head[0]
	require.True(t, string(src) == string(decryptStripe(t, b, e.Stripe, sent[0].envelope(t), len(src))), "the part read back from the stripe's data pieces differs from the source")
}

func TestUploadPartCopyCopiesFromASourceStoredAsStripes(t *testing.T) {
	b, _, _ := newStripeBackend(t)
	src := codedBody()
	putObjV(t, b, "any-source", src)
	uploadID := mpCreate(t, b, "any-key", "", "")

	res, err := upc(t, b, "any-key", uploadID, 1, "bk/any-source", nil)
	require.NoError(t, err, "UploadPartCopy")
	completeUpload(t, b, "any-key", uploadID, []types.CompletedPart{completed(res, 1)})

	_, got, err := getObjV(t, b, "any-key", "")
	require.NoError(t, err, "GetObject")
	require.True(t, bytes.Equal(src, got), "the copied part differs from its source")
}

func TestCompleteMultipartUploadRefusesPartsStoredBothAsBlobsAndAsStripes(t *testing.T) {
	b, mem, _ := newStripeBackend(t)
	uploadID, completed, _ := uploadAll(t, b, "any-key", [][]byte{codedBody(), testBody(70_000)}, []int32{1, 2})
	// Part 1 as a part recorded before the region coded: a part of blobs.
	_, err := mem.pool.Exec(context.Background(), `UPDATE ingot.multipart_parts SET stripe_records = NULL WHERE upload_id = $1 AND part_number = 1`, uploadID)
	require.NoError(t, err, "seed a part of blobs")

	_, err = mpComplete(t, b, "any-key", uploadID, completed, nil)

	require.Equal(t, s3err.GetAPIError(s3err.ErrInvalidPart), err)
}
