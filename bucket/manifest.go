package bucket

import (
	"github.com/ipfs/go-cid"

	"encoding/hex"
)

// ObjectManifest is the per-object metadata record stored as a CBOR
// block in the IPLD blockstore. The MST leaf for an object key points
// at this record's CID. Body describes the object's bytes as an
// ordered list of content-addressed blobs (see Body / BlobList). It is
// stored under the "/objectmanifest/1" union key, or as a StripedManifest
// under "/objectmanifest/2" when its body is striped; ObjectManifestV0
// decodes the "/objectmanifest/0" form.
type ObjectManifest struct {
	Key         string `cborgen:"k"`
	ContentType string `cborgen:"ct"`
	Created     int64  `cborgen:"t"`
	Body        Body   `cborgen:"b"`

	// ETag is the object's S3 ETag stored verbatim (the hex md5 of the
	// body for a single-part object, or hex(md5(concat of part md5s)) +
	// "-N" for a multipart object). It is stored rather than derived
	// because a multipart ETag cannot be recomputed from the body bytes.
	ETag string `cborgen:"e"`

	// DeleteMarker flags a tombstone version: a zero Body, no ETag, and no
	// blob claims. Markers are versions like any other — they occupy a leaf
	// slot and carry a Seq/VersionID. See docs/s3-versioning.md §2.3.
	DeleteMarker bool `cborgen:"dm"`

	// Seq is the version's per-bucket ordinal (== its leaf/prev-tree
	// position); VersionID is its S3 client handle — "null" for a
	// null version, else the ULID token minted from Seq. Zero/empty only
	// in pre-versioning blocks. See docs/s3-versioning.md §2–§3.
	Seq       uint64 `cborgen:"sq"`
	VersionID string `cborgen:"vi"`

	// ChecksumAlgorithm / Checksum carry the S3 additional checksum the client
	// requested at PUT (x-amz-checksum-*), if any: the algorithm name (e.g.
	// "SHA256", "CRC32") and the base64 value computed over the body. Stored so
	// GET/HEAD can echo it under x-amz-checksum-mode. Empty when no additional
	// checksum was requested. Independent of the internal sha256 content address.
	ChecksumAlgorithm string `cborgen:"ca"`
	Checksum          string `cborgen:"ck"`
	// ChecksumType is the S3 checksum type of Checksum: "FULL_OBJECT" (computed
	// over the whole body) or "COMPOSITE" (a multipart checksum-of-checksums
	// with a "-N" part-count suffix). Empty in blocks written before the type
	// was recorded, which are all full-object.
	ChecksumType string `cborgen:"cy"`

	// HTTP/S3 system headers carried through PUT and replayed on
	// HEAD/GET. Empty strings are omitted from responses.
	ContentEncoding    string `cborgen:"ce"`
	ContentDisposition string `cborgen:"cd"`
	ContentLanguage    string `cborgen:"cl"`
	CacheControl       string `cborgen:"cc"`

	// Expires is the HTTP `Expires` caching header (RFC 7234) carried through
	// PUT and replayed verbatim on GET/HEAD. Despite the name it is NOT object
	// lifecycle/TTL — it never deletes the object; it is a passthrough system
	// header like CacheControl. (Real S3 Lifecycle expiration is a separate,
	// unimplemented feature — see docs/architecture.md §12.)
	Expires string `cborgen:"ex"`

	// WebsiteRedirectLocation is the S3 `x-amz-website-redirect-location`
	// system header carried through PUT/COPY and replayed on HEAD/GET. It
	// requests a redirect (or an object-scoped redirect) when the bucket is
	// configured as a static website; Ingot stores and echoes it but does not
	// itself serve website redirects. Empty when unset.
	WebsiteRedirectLocation string `cborgen:"wr"`

	// Metadata is the user metadata map (the x-amz-meta-* headers, with
	// the prefix stripped and keys lower-cased by the S3 layer). Nil when
	// the object carries no user metadata.
	Metadata map[string]string `cborgen:"md"`

	// Plaintext marks an object whose body blobs are stored as received:
	// no FEE envelope, no blob_encryption_params row, the digest naming the
	// plaintext bytes. It is the read path's dispatch: a plaintext body is
	// served as stored, every other body is decrypted and fails closed on a
	// blob without a row. False (and so absent from blocks written before the
	// field) means encrypted. Written only for a bucket whose encryption is
	// "none" (docs/architecture.md; s3frontend/sse.go).
	Plaintext bool `cborgen:"pt"`
}

// Body describes an object's bytes as an ordered, contiguous list of
// content-addressed blobs that together cover [0, Size). A small object
// is a single blob; an object larger than max_blob_size is a coarse
// split into N blobs (no fine chunking); a multipart object is the
// ordered union of its parts' blobs. A zero-byte object has no blobs.
// Blobs is read through Index and written by BuildBlobList. A body stored
// as erasure coding stripes lists Stripes instead (see StripedBody).
//
// Size is the total byte count. MD5 is the whole-object md5, the source for
// a single-part object's S3 ETag. BLAKE3 is the whole-object digest clients
// verify against (see CID), with TreeChunkLog and TreeBlocks the tree
// material for verifying ranged reads.
type Body struct {
	Size  int64    `cborgen:"s"`
	MD5   []byte   `cborgen:"m"`
	Blobs BlobList `cborgen:"bl"`
	// Stripes lists the stripes of a body stored as erasure coding stripes,
	// in place of Blobs, which is then empty. Nil for a body of blobs. It is
	// not part of this type's encoding: a manifest whose body is striped is
	// written as a StripedManifest under "/objectmanifest/2".
	Stripes *StripeList `cborgen:"-"`

	// BLAKE3 is the blake3 multihash of the whole body, the digest the
	// x-cid header carries as a raw-codec CID. Nil in blocks written before
	// it was recorded, which return no x-cid.
	BLAKE3 []byte `cborgen:"b3"`
	// TreeChunkLog is the block size of TreeBlocks as a base-2 exponent of
	// BLAKE3 chunks, the unit Bao libraries take: 4 (16 KiB) for bodies up
	// to 8 MiB, then the block grows with the square root of the size
	// (blake3tree.ChunkLog): 4096 blocks of 256 KiB at 1 GiB, 10,240 of
	// 1 MiB at 10 GiB, capped at 32768 blocks (1 MiB) from 32 GiB. Zero
	// when BLAKE3 is nil.
	TreeChunkLog uint8 `cborgen:"tc"`
	// TreeBlocks holds the BLAKE3 chaining value (32 bytes) of every block
	// of the body, concatenated in order. A client
	// checks the list against BLAKE3 by merging it up to the root, then
	// verifies each block it reads against its CV. Nil for a zero-byte
	// body and in blocks written before it was recorded.
	TreeBlocks []byte `cborgen:"tb"`

	// PartSizes records the byte length of each multipart part, in upload order,
	// segmenting [0, Size) into the parts the client completed. It lets a GET/HEAD
	// with ?partNumber=N return part N's byte span and the x-amz-mp-parts-count
	// header (the blob list alone cannot, since a part may span several blobs or
	// share a blob boundary). Nil for a single-PUT object, which has no parts — a
	// ?partNumber=1 there addresses the whole object and omits the parts count.
	// The sum of PartSizes equals Size. See docs/architecture.md §7.2.
	PartSizes []int64 `cborgen:"ps,maxlen=10000"`

	// PartChecksums records each multipart part's base64 checksum (in the
	// object's ChecksumAlgorithm), in upload order, parallel to PartSizes. It is
	// set only for a multipart upload created with a checksum algorithm, and lets
	// GetObjectAttributes report the per-part list and a ?partNumber GET/HEAD
	// return that part's checksum — the two responses AWS populates only for a
	// checksummed multipart object. Nil for single-PUT and non-checksummed
	// multipart objects (which expose no per-part checksums).
	PartChecksums []string `cborgen:"pc,maxlen=10000"`

	// IndexRoot is reserved (nullable) for a future UnixFS + sharded-dag-index
	// record that would make a multi-shard object reassemblable without Ingot
	// ("credible exit"). It is unused this iteration; Blobs is the working
	// index. See docs/architecture.md §8.
	IndexRoot *cid.Cid `cborgen:"ir"`
}

// QuotedETag is the version's ETag as S3 headers carry it, in double quotes:
// the stored ETag, or the hex MD5 of the body when none is stored.
func (m *ObjectManifest) QuotedETag() string {
	tag := m.ETag
	if tag == "" {
		tag = hex.EncodeToString(m.Body.MD5)
	}
	return `"` + tag + `"`
}
