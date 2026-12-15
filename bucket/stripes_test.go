package bucket

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"reflect"
	"testing"

	"github.com/fil-forge/ucantone/did"
	"github.com/ipfs/go-cid"
	mh "github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"
)

// stripeRoundTrip builds refs into a manifest as a body of stripes, with
// lists of the given sizes, encodes it as a value block, decodes it, and
// returns the decoded body and the block store holding its extents.
func stripeRoundTrip(t *testing.T, refs BlobRefs, sizes BlobListSizes) (Body, *memBlocks) {
	t.Helper()
	store := newMemBlocks()
	list, err := BuildStripeList(context.Background(), store, refs, sizes)
	require.NoError(t, err, "BuildStripeList")
	mf := &ObjectManifest{Key: "k", Body: Body{Size: refs.Size(), Stripes: &list}}
	var buf bytes.Buffer
	require.NoError(t, ManifestValue(mf).MarshalCBOR(&buf), "marshal")
	var em EnvelopedManifest
	require.NoError(t, em.UnmarshalCBOR(bytes.NewReader(buf.Bytes())), "unmarshal")
	return em.Manifest.Body, store
}

func TestStripeListReadsBackTheStripesItWasBuiltFrom(t *testing.T) {
	// A head of 2 and extents of 3: inline only, one past the head, a full
	// extent, and one past it.
	sizes := BlobListSizes{Head: 2, Extent: 3}
	for _, n := range []int{1, 2, 3, 5, 6} {
		t.Run(fmt.Sprintf("%d stripes", n), func(t *testing.T) {
			refs := uniformRefs(t, n, 1000)

			body, store := stripeRoundTrip(t, refs, sizes)

			require.True(t, body.Striped())
			assertSameBlobs(t, body.Index(store, did.Undef), refs)
		})
	}
}

func TestStripeListStoresEachStripeAsTheLinkOfItsRecord(t *testing.T) {
	refs := uniformRefs(t, 3, 1000)

	body, store := stripeRoundTrip(t, refs, BlobListSizes{Head: 2, Extent: 3})

	var ext EnvelopedStripeExtent
	require.NoError(t, store.Get(context.Background(), did.Undef, body.Stripes.Extents[0].Link, &ext))
	require.Equal(t, []StripeEntry{
		{Stripe: cid.NewCidV1(cid.DagCBOR, refs[0].Digest), Offset: 0},
		{Stripe: cid.NewCidV1(cid.DagCBOR, refs[1].Digest), Offset: 1000},
		{Stripe: cid.NewCidV1(cid.DagCBOR, refs[2].Digest), Offset: 2000},
	}, append(body.Stripes.Head, ext.Extent.Entries...))
}

func TestStripeExtentDecodesOnlyUnderItsOwnUnionKey(t *testing.T) {
	var stripes bytes.Buffer
	require.NoError(t, (&EnvelopedStripeExtent{Extent: &StripeExtent{Entries: []StripeEntry{{StripeLink(blobDigest(t, 0)), 0}}}}).MarshalCBOR(&stripes))
	require.Contains(t, stripes.String(), "/stripeextent/0")
	var blobs bytes.Buffer
	require.NoError(t, (&EnvelopedBlobExtent{Extent: &BlobExtent{Entries: []BlobEntry{{blobDigest(t, 0), 0}}}}).MarshalCBOR(&blobs))

	require.ErrorContains(t, new(EnvelopedBlobExtent).UnmarshalCBOR(bytes.NewReader(stripes.Bytes())), "not an enveloped blob extent")
	require.ErrorContains(t, new(EnvelopedStripeExtent).UnmarshalCBOR(bytes.NewReader(blobs.Bytes())), "not an enveloped stripe extent")
	require.ErrorContains(t, new(EnvelopedStripeExtent).MarshalCBOR(&bytes.Buffer{}), "must carry an extent")
}

// A manifest of a body of blobs as Ingot encoded it before a body could list
// stripes: two blobs of 100 and 50 bytes, the second in an extent.
const blobsManifestBeforeStripes = "a1712f6f626a6563746d616e69666573742f31b36162a9616d40617318966262334062626ca26168818258221220a32b217ef17069c89f5f22c5a0b1b0f1292375d7304acc3f5d8a6ecc7e0c720800617881821864d82a58250001711220d79419c3530f0f48f7cd5e1ba01447f56f6bb33b94681dea1b6e6129891fb5f6626972f662706380627073806274624062746300616560616b616b6174006263616062636360626364606263656062636b6062636c60626374606263796062646df462657860626d64a0627074f4627371006276696062777260"

func TestManifestOfABodyOfBlobsKeepsTheEncodingItHadBeforeStripes(t *testing.T) {
	refs := refsOf(t, 100, 50)
	list, err := BuildBlobList(context.Background(), newMemBlocks(), refs, BlobListSizes{Head: 1, Extent: 1})
	require.NoError(t, err)

	var buf bytes.Buffer
	require.NoError(t, ManifestValue(&ObjectManifest{Key: "k", Body: Body{Size: refs.Size(), Blobs: list}}).MarshalCBOR(&buf))

	require.Equal(t, blobsManifestBeforeStripes, hex.EncodeToString(buf.Bytes()))
}

func TestManifestWrittenBeforeStripesDecodesAsABodyOfBlobs(t *testing.T) {
	raw, err := hex.DecodeString(blobsManifestBeforeStripes)
	require.NoError(t, err)

	var em EnvelopedManifest
	require.NoError(t, em.UnmarshalCBOR(bytes.NewReader(raw)))

	require.False(t, em.Manifest.Body.Striped())
	require.Len(t, em.Manifest.Body.Blobs.Head, 1)
	require.Len(t, em.Manifest.Body.Blobs.Extents, 1)
}

func TestStripedManifestIsWrittenUnderItsOwnUnionKey(t *testing.T) {
	list := StripeList{Head: []StripeEntry{{StripeLink(blobDigest(t, 0)), 0}}}
	var buf bytes.Buffer
	require.NoError(t, (&EnvelopedManifest{Manifest: &ObjectManifest{Key: "k", Body: Body{Size: 1000, Stripes: &list}}}).MarshalCBOR(&buf))

	var raw ValueUnion
	require.NoError(t, raw.UnmarshalCBOR(bytes.NewReader(buf.Bytes())))

	require.NotNil(t, raw.Striped, "Striped")
	require.Nil(t, raw.Manifest, "Manifest")
	require.Nil(t, raw.ManifestV0, "ManifestV0")
}

func TestStripedManifestReadsBackEveryFieldItWasWrittenWith(t *testing.T) {
	root := StripeLink(blobDigest(t, 9))
	mf := &ObjectManifest{
		Key:          "any-key",
		ContentType:  "any/type",
		Created:      1,
		ETag:         "any-etag",
		DeleteMarker: true,
		Seq:          2,
		VersionID:    "any-version",
		Body: Body{
			Size: 2000,
			MD5:  []byte{1},
			Stripes: &StripeList{
				Head:    []StripeEntry{{StripeLink(blobDigest(t, 0)), 0}},
				Extents: []ExtentRef{{Offset: 1000, Link: StripeLink(blobDigest(t, 1))}},
			},
			BLAKE3:        []byte{2},
			TreeChunkLog:  4,
			TreeBlocks:    []byte{3},
			PartSizes:     []int64{2000},
			PartChecksums: []string{"any-checksum"},
			IndexRoot:     &root,
		},
		ChecksumAlgorithm:       "any-algorithm",
		Checksum:                "any-checksum",
		ChecksumType:            "any-type",
		ContentEncoding:         "any-encoding",
		ContentDisposition:      "any-disposition",
		ContentLanguage:         "any-language",
		CacheControl:            "any-cache-control",
		Expires:                 "any-expires",
		WebsiteRedirectLocation: "any-location",
		Metadata:                map[string]string{"any": "value"},
		Plaintext:               true,
	}
	// A field added to ObjectManifest or Body fails here until this test
	// sets it, so the striped arm's conversions cannot silently drop it.
	requireEveryFieldSet(t, reflect.ValueOf(*mf), "Body")
	requireEveryFieldSet(t, reflect.ValueOf(mf.Body), "Blobs")

	var buf bytes.Buffer
	require.NoError(t, (&EnvelopedManifest{Manifest: mf}).MarshalCBOR(&buf))
	var em EnvelopedManifest
	require.NoError(t, em.UnmarshalCBOR(bytes.NewReader(buf.Bytes())))

	require.Equal(t, mf, em.Manifest)
}

// requireEveryFieldSet fails for each field of v that is zero, other than
// the skipped one.
func requireEveryFieldSet(t *testing.T, v reflect.Value, skip string) {
	t.Helper()
	for i := range v.NumField() {
		f := v.Type().Field(i)
		if f.Name != skip {
			require.False(t, v.Field(i).IsZero(), "%s.%s is zero", v.Type().Name(), f.Name)
		}
	}
}

func TestEncodingAManifestFailsWhenItsBodyListsBothBlobsAndStripes(t *testing.T) {
	d := blobDigest(t, 0)
	list := StripeList{Head: []StripeEntry{{StripeLink(d), 0}}}
	mf := &ObjectManifest{Key: "k", Body: Body{Size: 1000, Blobs: BlobList{Head: []BlobEntry{{d, 0}}}, Stripes: &list}}

	err := (&EnvelopedManifest{Manifest: mf}).MarshalCBOR(&bytes.Buffer{})

	require.ErrorContains(t, err, "a body lists both blobs and stripes")
}

const wantStripeLink = "want a DAG-CBOR link with a 32-byte SHA2-256 digest"

func TestIndexRefusesAStoredHeadStripeThatIsNotADagCborSha256Link(t *testing.T) {
	sha512, err := mh.Sum([]byte("any"), mh.SHA2_512, -1)
	require.NoError(t, err)
	for name, bad := range map[string]cid.Cid{
		"raw codec":       cid.NewCidV1(cid.Raw, blobDigest(t, 0)),
		"SHA2-512 digest": cid.NewCidV1(cid.DagCBOR, sha512),
		"CIDv0":           cid.NewCidV0(blobDigest(t, 0)),
	} {
		t.Run(name, func(t *testing.T) {
			list := StripeList{Head: []StripeEntry{{bad, 0}}}
			body := decodeStripedBody(t, list, 1000)
			idx := body.Index(newMemBlocks(), did.Undef)

			_, err := idx.Locate(context.Background(), 0)
			require.ErrorContains(t, err, fmt.Sprintf("stripe 0 is %s, %s", bad, wantStripeLink), "Locate")
			_, err = idx.Digests(context.Background())
			require.ErrorContains(t, err, fmt.Sprintf("stripe 0 is %s, %s", bad, wantStripeLink), "Digests")
		})
	}
}

func TestIndexRefusesAStoredExtentStripeThatIsNotADagCborSha256Link(t *testing.T) {
	store := newMemBlocks()
	bad := cid.NewCidV1(cid.Raw, blobDigest(t, 1))
	link, err := store.Put(context.Background(), &EnvelopedStripeExtent{Extent: &StripeExtent{Entries: []StripeEntry{{bad, 1000}}}})
	require.NoError(t, err)
	list := StripeList{
		Head:    []StripeEntry{{StripeLink(blobDigest(t, 0)), 0}},
		Extents: []ExtentRef{{Offset: 1000, Link: link}},
	}
	body := decodeStripedBody(t, list, 2000)
	idx := body.Index(store, did.Undef)

	_, err = idx.Locate(context.Background(), 0)
	require.NoError(t, err, "Locate in the head")
	_, err = idx.Locate(context.Background(), 1000)
	require.ErrorContains(t, err, fmt.Sprintf("stripe 0 is %s, %s", bad, wantStripeLink))
}

func TestBuildStripeListRefusesARefWhoseDigestIsNotSha256(t *testing.T) {
	sha512, err := mh.Sum([]byte("any"), mh.SHA2_512, -1)
	require.NoError(t, err)
	refs := uniformRefs(t, 2, 1000)
	refs[1].Digest = sha512
	store := newMemBlocks()

	_, err = BuildStripeList(context.Background(), store, refs, BlobListSizes{Head: 1, Extent: 1})

	require.ErrorContains(t, err, fmt.Sprintf("stripe 1 is %s, %s", StripeLink(sha512), wantStripeLink))
	require.Empty(t, store.blocks, "extent blocks written")
}

// decodeStripedBody encodes a manifest whose body is list, of size bytes,
// and returns the body decoded from it.
func decodeStripedBody(t *testing.T, list StripeList, size int64) Body {
	t.Helper()
	var buf bytes.Buffer
	require.NoError(t, (&EnvelopedManifest{Manifest: &ObjectManifest{Key: "k", Body: Body{Size: size, Stripes: &list}}}).MarshalCBOR(&buf))
	var em EnvelopedManifest
	require.NoError(t, em.UnmarshalCBOR(bytes.NewReader(buf.Bytes())))
	return em.Manifest.Body
}
