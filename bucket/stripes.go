package bucket

import (
	"context"
	"fmt"
	"io"

	"github.com/ipfs/go-cid"
	mh "github.com/multiformats/go-multihash"

	"github.com/fil-forge/ingot/blockstore"
)

// StripeList is the list of a body stored as erasure coding stripes, in
// byte order: the first entries inline, the rest in extent blocks (see
// StripeExtent) that ExtentRefs point to, as a BlobList lists blobs. A body
// holds one list or the other (Body.Stripes); a manifest whose body holds
// this one is stored as a StripedManifest. Read it through Body.Index;
// write it with BuildStripeList.
//
// In memory a stripe is a BlobRef whose Digest is the multihash of S, the
// link of the stripe's record, and whose span is the plaintext the stripe
// holds. The claims on a body's digests and the references that pin them
// are the same for both kinds of body.
type StripeList struct {
	// Head holds the first stripes, starting at offset 0.
	Head []StripeEntry `cborgen:"h"`
	// Extents points to the stripes after Head, in offset order. Empty when
	// Head holds them all.
	Extents []ExtentRef `cborgen:"x"`
}

// StripeEntry names one stripe of a body, tuple-encoded as [S, offset].
type StripeEntry struct {
	// Stripe is S, the link of the stripe's record, which the catalog holds
	// as a block: a CIDv1 DAG-CBOR link with a SHA2-256 digest.
	Stripe cid.Cid
	// Offset is the absolute plaintext offset of the stripe's first byte.
	Offset int64
}

// StripeExtent is one block of a body's stripes after its Head, stored as a
// catalog block under the "/stripeextent/0" union key and encoded as a bare
// array of entries.
type StripeExtent struct {
	Entries []StripeEntry `cborgen:"transparent"`
}

// StripeExtentUnion is the keyed union for stripe extent blocks, separate
// from BlobExtentUnion so that neither kind of extent decodes as the other.
// Decode through EnvelopedStripeExtent, which requires the arm.
type StripeExtentUnion struct {
	Extent *StripeExtent `cborgen:"/stripeextent/0,omitempty"`
}

// EnvelopedStripeExtent reads/writes one stripe extent block under its
// "/stripeextent/0" union key.
type EnvelopedStripeExtent struct {
	Extent *StripeExtent
}

func (e *EnvelopedStripeExtent) MarshalCBOR(w io.Writer) error {
	if e.Extent == nil {
		return fmt.Errorf("bucket: stripe extent block must carry an extent")
	}
	u := StripeExtentUnion{Extent: e.Extent}
	return u.MarshalCBOR(w)
}

func (e *EnvelopedStripeExtent) UnmarshalCBOR(r io.Reader) error {
	var u StripeExtentUnion
	if err := u.UnmarshalCBOR(r); err != nil {
		return err
	}
	if u.Extent == nil {
		return fmt.Errorf("bucket: block is not an enveloped stripe extent")
	}
	e.Extent = u.Extent
	return nil
}

// StripedManifest is the "/objectmanifest/2" manifest: an ObjectManifest
// whose body is striped. It has ObjectManifest's fields and keys, with a
// StripedBody. ObjectValue converts to it on write and back on read, so
// nothing past the codec sees it.
type StripedManifest struct {
	Key                     string            `cborgen:"k"`
	ContentType             string            `cborgen:"ct"`
	Created                 int64             `cborgen:"t"`
	Body                    StripedBody       `cborgen:"b"`
	ETag                    string            `cborgen:"e"`
	DeleteMarker            bool              `cborgen:"dm"`
	Seq                     uint64            `cborgen:"sq"`
	VersionID               string            `cborgen:"vi"`
	ChecksumAlgorithm       string            `cborgen:"ca"`
	Checksum                string            `cborgen:"ck"`
	ChecksumType            string            `cborgen:"cy"`
	ContentEncoding         string            `cborgen:"ce"`
	ContentDisposition      string            `cborgen:"cd"`
	ContentLanguage         string            `cborgen:"cl"`
	CacheControl            string            `cborgen:"cc"`
	Expires                 string            `cborgen:"ex"`
	WebsiteRedirectLocation string            `cborgen:"wr"`
	Metadata                map[string]string `cborgen:"md"`
	Plaintext               bool              `cborgen:"pt"`
}

// StripedBody is Body for a striped body: its fields and keys, with the
// stripe list in place of the blob list.
type StripedBody struct {
	Size          int64      `cborgen:"s"`
	MD5           []byte     `cborgen:"m"`
	Stripes       StripeList `cborgen:"st"`
	BLAKE3        []byte     `cborgen:"b3"`
	TreeChunkLog  uint8      `cborgen:"tc"`
	TreeBlocks    []byte     `cborgen:"tb"`
	PartSizes     []int64    `cborgen:"ps,maxlen=10000"`
	PartChecksums []string   `cborgen:"pc,maxlen=10000"`
	IndexRoot     *cid.Cid   `cborgen:"ir"`
}

// newStripedManifest returns m, whose body is striped, as a StripedManifest.
// It refuses a body that lists blobs too, which the encoding cannot hold.
func newStripedManifest(m *ObjectManifest) (*StripedManifest, error) {
	b := m.Body
	if len(b.Blobs.Head) > 0 || len(b.Blobs.Extents) > 0 {
		return nil, fmt.Errorf("bucket: a body lists both blobs and stripes")
	}
	return &StripedManifest{
		Key:          m.Key,
		ContentType:  m.ContentType,
		Created:      m.Created,
		ETag:         m.ETag,
		DeleteMarker: m.DeleteMarker,
		Seq:          m.Seq,
		VersionID:    m.VersionID,
		Body: StripedBody{
			Size:          b.Size,
			MD5:           b.MD5,
			Stripes:       *b.Stripes,
			BLAKE3:        b.BLAKE3,
			TreeChunkLog:  b.TreeChunkLog,
			TreeBlocks:    b.TreeBlocks,
			PartSizes:     b.PartSizes,
			PartChecksums: b.PartChecksums,
			IndexRoot:     b.IndexRoot,
		},
		ChecksumAlgorithm:       m.ChecksumAlgorithm,
		Checksum:                m.Checksum,
		ChecksumType:            m.ChecksumType,
		ContentEncoding:         m.ContentEncoding,
		ContentDisposition:      m.ContentDisposition,
		ContentLanguage:         m.ContentLanguage,
		CacheControl:            m.CacheControl,
		Expires:                 m.Expires,
		WebsiteRedirectLocation: m.WebsiteRedirectLocation,
		Metadata:                m.Metadata,
		Plaintext:               m.Plaintext,
	}, nil
}

// toObjectManifest returns the manifest as an ObjectManifest whose Body
// lists Stripes and no blobs.
func (m *StripedManifest) toObjectManifest() *ObjectManifest {
	b := m.Body
	stripes := b.Stripes
	return &ObjectManifest{
		Key:          m.Key,
		ContentType:  m.ContentType,
		Created:      m.Created,
		ETag:         m.ETag,
		DeleteMarker: m.DeleteMarker,
		Seq:          m.Seq,
		VersionID:    m.VersionID,
		Body: Body{
			Size:          b.Size,
			MD5:           b.MD5,
			Stripes:       &stripes,
			BLAKE3:        b.BLAKE3,
			TreeChunkLog:  b.TreeChunkLog,
			TreeBlocks:    b.TreeBlocks,
			PartSizes:     b.PartSizes,
			PartChecksums: b.PartChecksums,
			IndexRoot:     b.IndexRoot,
		},
		ChecksumAlgorithm:       m.ChecksumAlgorithm,
		Checksum:                m.Checksum,
		ChecksumType:            m.ChecksumType,
		ContentEncoding:         m.ContentEncoding,
		ContentDisposition:      m.ContentDisposition,
		ContentLanguage:         m.ContentLanguage,
		CacheControl:            m.CacheControl,
		Expires:                 m.Expires,
		WebsiteRedirectLocation: m.WebsiteRedirectLocation,
		Metadata:                m.Metadata,
		Plaintext:               m.Plaintext,
	}
}

// StripeLink is S for the multihash a stripe's BlobRef carries: a stripe
// record is a DAG-CBOR block.
func StripeLink(digest mh.Multihash) cid.Cid { return cid.NewCidV1(cid.DagCBOR, digest) }

// checkStripeLink refuses a link that is not S as StripeLink builds it, so
// that the multihash the index keeps names the stored link alone. i is the
// entry's position in its list or extent.
func checkStripeLink(i int, c cid.Cid) error {
	p := c.Prefix()
	if p.Codec != cid.DagCBOR || p.MhType != mh.SHA2_256 || p.MhLength != 32 {
		return fmt.Errorf("bucket: stripe %d is %s, want a DAG-CBOR link with a 32-byte SHA2-256 digest", i, c)
	}
	return nil
}

// Striped reports whether the body is stored as stripes, so that its Index
// lists stripes where another body's lists blobs.
func (b *Body) Striped() bool { return b.Stripes != nil }

// BuildStripeList is BuildBlobList for a body of stripes: refs are the
// body's stripes, each under the multihash of its S. It refuses a digest
// whose S the reader would refuse.
func BuildStripeList(ctx context.Context, w blockstore.Writer, refs BlobRefs, sizes BlobListSizes) (StripeList, error) {
	for i, r := range refs {
		if err := checkStripeLink(i, StripeLink(r.Digest)); err != nil {
			return StripeList{}, err
		}
	}
	list, err := cutList(refs, sizes, func(entries []BlobEntry) (cid.Cid, error) {
		return w.Put(ctx, &EnvelopedStripeExtent{Extent: &StripeExtent{Entries: stripeEntries(entries)}})
	})
	if err != nil {
		return StripeList{}, err
	}
	return StripeList{Head: stripeEntries(list.Head), Extents: list.Extents}, nil
}

func stripeEntries(entries []BlobEntry) []StripeEntry {
	out := make([]StripeEntry, len(entries))
	for i, e := range entries {
		out[i] = StripeEntry{Stripe: StripeLink(e.Digest), Offset: e.Offset}
	}
	return out
}

// stripeBlobEntries are stored stripe entries as the index reads every
// entry: by the multihash of S. It refuses an entry whose S is not a link
// StripeLink builds.
func stripeBlobEntries(entries []StripeEntry) ([]BlobEntry, error) {
	out := make([]BlobEntry, len(entries))
	for i, e := range entries {
		if err := checkStripeLink(i, e.Stripe); err != nil {
			return nil, err
		}
		out[i] = BlobEntry{Digest: e.Stripe.Hash(), Offset: e.Offset}
	}
	return out, nil
}
