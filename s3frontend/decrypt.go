package s3frontend

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/filecoin-project/go-fee"
	"github.com/multiformats/go-multihash"

	"github.com/fil-forge/ingot/blockstore"
	msbucket "github.com/fil-forge/ingot/bucket"
	"github.com/fil-forge/ingot/regionkey"
	"github.com/fil-forge/ingot/registry"
	"github.com/fil-forge/ucantone/did"
)

// This file is the decrypting half of the body read path (the FilOne
// encryption design's read side). An encrypted body blob is stored as a FEE
// envelope: a COSE header followed by the AES-256-GCM STREAM ciphertext of
// the blob's plaintext. The blob_encryption_params row caches everything the
// decryptor needs — the header length, the AAD (whose protected header holds
// the STREAM base nonce, chunk size and plaintext length), and the
// region-wrapped CEK — so a ranged GET unwraps the CEK through the region key
// provider and fetches ONLY the ciphertext chunks its plaintext range
// overlaps, never the envelope header.
//
// Coordinates: BlobRef.Start/End are inclusive plaintext spans (the manifest
// describes the object's plaintext layout), while BlobRef.Digest names the
// stored — for an encrypted blob, ciphertext — bytes. The bodyOpener is
// where the two meet: go-fee's fee.DecryptRangeWithCEK maps a plaintext range
// of one blob onto the contiguous ciphertext span that serves it, and
// decrypts that span as it streams. Every range in this file is HTTP-style
// inclusive [start, end].

// bodyOpener returns the BlobRangeOpener for one request over the inclusive
// plaintext range [start, end] of a body's blobs: the plain opener for a body
// its manifest marks plaintext (stored as received under a "none" bucket,
// sse.go), else a decrypting opener over the blobs the range covers (the
// plain opener alone when the range is empty). The manifest's mark is the
// only thing that makes a body plaintext: every encrypted body blob is
// written with its params row committed before the manifest, so a covered
// blob without a row is an error — never "stored as plaintext": failing open
// there would stream raw envelope bytes under a 200.
//
// The decrypting opener fetches encryption state one stored extent of the
// blob list at a time, two queries per extent whatever its size, and only
// for the blobs inside the range. The extent holding start is fetched here,
// so for a range within one extent (every read of a body of up to 1,024
// blobs) a missing row or location is a request error, before any response
// headers are written. A later extent of a long read is fetched when the
// read reaches it, and its errors end the response body.
//
// The encryption-params store and the region key provider are required
// dependencies (validated at server construction): which implementation
// backs the provider — OpenBao in production, in-process for tests and
// development — is configuration, but bucket encryption itself is not
// optional. The guard below only turns a mis-built harness into a clear
// error instead of a nil-pointer panic.
func (b *Backend) bodyOpener(ctx context.Context, space did.DID, blobs msbucket.BlobIndex, plaintext bool, start, end int64) (msbucket.BlobRangeOpener, error) {
	return b.rangeOpener(ctx, space, blobs, nil, plaintext, start, end)
}

// storedBodyOpener is bodyOpener for a stored object's body, blobs being
// body's index: a body stored as stripes has their records read from the
// catalog.
func (b *Backend) storedBodyOpener(ctx context.Context, space did.DID, body msbucket.Body, blobs msbucket.BlobIndex, plaintext bool, start, end int64) (msbucket.BlobRangeOpener, error) {
	var stripes *recordsByStripe
	if body.Striped() {
		stripes = catalogRecords(b.read, space)
		stripes.logger, stripes.metrics = b.logger, b.stripeMetrics
	}
	return b.rangeOpener(ctx, space, blobs, stripes, plaintext, start, end)
}

// rangeOpener is bodyOpener for a body of blobs (stripes nil) or of the
// stripes whose records stripes holds.
func (b *Backend) rangeOpener(ctx context.Context, space did.DID, blobs msbucket.BlobIndex, stripes *recordsByStripe, plaintext bool, start, end int64) (msbucket.BlobRangeOpener, error) {
	if b.regionKeys == nil || b.encParams == nil {
		return nil, errors.New("s3frontend: encryption dependencies not configured (EncParams, RegionKeys)")
	}
	plain := msbucket.NewPlainOpener(b.read)
	if stripes != nil {
		plain = plainStripeOpener{read: b.read, stripes: stripes}
	}
	if plaintext || end < start {
		return plain, nil
	}
	o := &decryptingOpener{
		read:      b.read,
		keys:      b.regionKeys,
		enc:       make(map[string]encBlob),
		stripes:   stripes,
		b:         b,
		space:     space,
		blobs:     blobs,
		rangeFrom: start,
		rangeTo:   end,
	}
	if err := o.prefetch(ctx, start); err != nil {
		return nil, err
	}
	return o, nil
}

// encBlob is one encrypted blob's prefetched decryption state.
type encBlob struct {
	desc       fee.BodyDescriptor
	params     registry.BlobEncryptionParams
	storedSize int64 // whole stored blob: envelope header + ciphertext
}

// decryptingOpener serves each blob's plaintext range: it unwraps the CEK,
// fetches the covering ciphertext span, and decrypts it in a streaming pass.
// A blob's state comes from enc, which holds one extent's at a time, fetched
// by prefetch; a blob outside [rangeFrom, rangeTo] is refused rather than
// fall through to raw bytes.
type decryptingOpener struct {
	read blockstore.BlobReader
	keys regionkey.Provider
	enc  map[string]encBlob
	// stripes, when set, says the body's blobs are stripes, and holds their
	// records: a stripe's stored size is its record's, and its stored bytes
	// are read from its data pieces.
	stripes *recordsByStripe

	b                  *Backend
	space              did.DID
	blobs              msbucket.BlobIndex
	rangeFrom, rangeTo int64
}

// prefetch replaces the opener's encryption state with that of the blobs in
// the extent holding off that its range covers: two queries, the params rows
// and the locations. A read moves forward, so the state of the extent it
// leaves is not needed again, and holding at most one extent's keeps a read
// of a body of any size to a bounded amount of key material.
func (o *decryptingOpener) prefetch(ctx context.Context, off int64) error {
	ext, err := o.blobs.Extent(ctx, off)
	if err != nil {
		return fmt.Errorf("s3frontend: body blobs: %w", err)
	}
	var covered []multihash.Multihash
	seen := make(map[string]bool)
	for _, ref := range ext {
		if ref.End < o.rangeFrom || ref.Start > o.rangeTo || seen[string(ref.Digest)] {
			continue
		}
		seen[string(ref.Digest)] = true
		covered = append(covered, ref.Digest)
	}
	enc := make(map[string]encBlob, len(covered))
	if len(covered) == 0 {
		o.enc = enc
		return nil
	}
	params, err := o.b.encParams.GetEncryptionParamsBatch(ctx, o.space, covered)
	if err != nil {
		return fmt.Errorf("s3frontend: encryption params: %w", err)
	}
	// The stored (ciphertext) size: recorded at accept in blob_locations,
	// out of reach of whoever can write to the object store. The chunk
	// geometry is derived from it, so a truncated or padded stored blob
	// surfaces as a decrypt error rather than as silently wrong bytes.
	var locs map[string]registry.BlobLocation
	if o.stripes == nil {
		if locs, err = o.b.locations.GetLocations(ctx, o.space, covered); err != nil {
			return fmt.Errorf("s3frontend: encrypted blob locations: %w", err)
		}
	} else if err := o.stripes.load(ctx, covered); err != nil {
		return err
	}
	for _, d := range covered {
		p, ok := params[string(d)]
		if !ok {
			// Fail closed: the row is the blob's decryption key material. A
			// covered blob without one is unreadable (a shredded or lost
			// row), not plaintext.
			return fmt.Errorf("s3frontend: blob %x has no encryption-params row; refusing to serve ciphertext", d)
		}
		loc, ok := locs[string(d)]
		if o.stripes != nil {
			rec, err := o.stripes.get(ctx, d)
			if err != nil {
				return err
			}
			loc.Size, ok = stripeSize(rec), true
		}
		if !ok {
			return fmt.Errorf("s3frontend: encrypted blob %x has no recorded location: %w", d, registry.ErrNotFound)
		}
		// The row must describe a FEE body, and an envelope that declares its
		// plaintext length must agree with the stored size, so a bad row or a
		// truncated or padded blob fails before any of its bytes are served.
		desc := fee.BodyDescriptor{HeaderLen: p.HeaderLen, AAD: p.AAD}
		if _, err := desc.PlaintextSize(loc.Size); err != nil {
			return fmt.Errorf("s3frontend: blob %x: %w", d, err)
		}
		enc[string(d)] = encBlob{desc: desc, params: p, storedSize: loc.Size}
	}
	o.enc = enc
	return nil
}

func (o *decryptingOpener) OpenBlobRange(ctx context.Context, space did.DID, ref msbucket.BlobRef, start, end int64) (io.ReadCloser, error) {
	if o.stripes == nil {
		return o.decrypt(ctx, space, ref, start, end, nil, nil)
	}
	read, ctx := o.stripes.metrics.startRead(ctx)
	cur, err := o.decrypt(ctx, space, ref, start, end, nil, read)
	if err != nil {
		read.done()
		return nil, err
	}
	return &checkedStripeRange{o: o, ctx: ctx, space: space, ref: ref, pos: start, end: end, cur: cur, read: read}, nil
}

// decrypt opens the plaintext range [start, end] of a blob, or of a stripe:
// read without the slots excluded, or those found to send wrong bytes when
// nil, and counted towards read.
func (o *decryptingOpener) decrypt(ctx context.Context, space did.DID, ref msbucket.BlobRef, start, end int64, excluded map[int]bool, read *stripeRead) (io.ReadCloser, error) {
	e, ok := o.enc[string(ref.Digest)]
	if !ok && ref.End >= o.rangeFrom && ref.Start <= o.rangeTo {
		if err := o.prefetch(ctx, ref.Start); err != nil {
			return nil, err
		}
		e, ok = o.enc[string(ref.Digest)]
	}
	if !ok {
		return nil, fmt.Errorf("s3frontend: blob %x has no prefetched encryption state; refusing to serve ciphertext", ref.Digest)
	}

	// The CEK's wrap is context-bound to (space, digest): a row transplanted
	// under another blob fails authentication here rather than decrypting.
	cek, err := o.keys.Unwrap(ctx,
		regionkey.BindingContext{Space: space, Digest: ref.Digest},
		regionkey.WrappedKey{
			Version:    regionkey.KeyVersion(e.params.RegionKeyVersion),
			Ciphertext: e.params.RegionWrappedCEK,
		})
	if err != nil {
		return nil, fmt.Errorf("s3frontend: unwrap CEK for blob %x: %w", ref.Digest, err)
	}
	// DecryptRangeWithCEK copies the key into its cipher at construction, so
	// the raw CEK is wiped before this function returns, on every path.
	defer clear(cek)

	// No ciphertext is read until the first Read, so the reader is built
	// first, and its ciphertext span then fetched in one ranged request.
	src := &spanReaderAt{}
	rr, err := fee.DecryptRangeWithCEK(src, e.storedSize, cek, start, end, &e.desc)
	if err != nil {
		return nil, fmt.Errorf("s3frontend: decrypt blob %x: %w", ref.Digest, err)
	}
	if rr.Len() < end-start+1 {
		// The manifest's plaintext span extends past what this ciphertext
		// decrypts to: the registry row and the manifest disagree. (go-fee
		// clamps such a range rather than rejecting it.)
		_ = rr.Close()
		return nil, fmt.Errorf("s3frontend: blob %x: plaintext range [%d,%d] exceeds the %d bytes its ciphertext holds",
			ref.Digest, start, end, rr.Size())
	}
	spanStart, spanEnd := rr.CiphertextSpan()
	var span io.ReadCloser
	if o.stripes != nil {
		span, err = o.stripes.open(ctx, o.read, space, ref.Digest, spanStart, spanEnd, excluded, read)
	} else {
		span, err = blockstore.OpenBlobRangeOf(ctx, o.read, space, ref.Digest, spanStart, spanEnd)
	}
	if err != nil {
		_ = rr.Close()
		return nil, fmt.Errorf("s3frontend: fetch ciphertext span of blob %x: %w", ref.Digest, err)
	}
	src.span, src.pos = span, spanStart
	// Read fails mid-stream, ending the response body, on a chunk that fails
	// authentication (tampered or stale ciphertext: aesstream.ErrCorrupted)
	// or a fetch that ends before its span does.
	return decryptedRange{RangeReader: rr, span: span}, nil
}

// spanReaderAt serves go-fee's reads of one blob's ciphertext span from a
// single ranged fetch of that span. fee.DecryptRangeWithCEK reads the span in
// order, each read starting where the last ended and the whole covering
// exactly RangeReader.CiphertextSpan, so a read at any other offset is a bug
// and fails rather than returning the wrong bytes.
type spanReaderAt struct {
	span io.Reader // the fetched span; nil until it is opened
	pos  int64     // blob-absolute offset of span's next byte
}

func (s *spanReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if s.span == nil {
		return 0, errors.New("s3frontend: ciphertext read before its span was fetched")
	}
	if off != s.pos {
		return 0, fmt.Errorf("s3frontend: ciphertext read at offset %d, want %d", off, s.pos)
	}
	n, err := io.ReadFull(s.span, p)
	s.pos += int64(n)
	return n, err
}

// decryptedRange is one blob's decrypted plaintext range. Closing it releases
// both the decryptor and the ciphertext fetch it reads from.
type decryptedRange struct {
	*fee.RangeReader
	span io.Closer
}

func (d decryptedRange) Close() error {
	return errors.Join(d.RangeReader.Close(), d.span.Close())
}

// blobPlaintextLen reports how many plaintext bytes a stored, encrypted
// blob decrypts to: the FEE geometry derived from its encryption-params row
// and the stored (envelope) byte count, checked against the plaintext length
// the envelope declares. Every encrypted body blob has a row;
// a missing one is an error — treating it as plaintext would record the
// envelope byte count as the manifest span, permanently corrupting the
// object's Size and every range GET. Multipart Complete uses this to rebuild
// the manifest's plaintext spans from upload_intents' stored sizes (a
// plaintext session's stored sizes are its spans already).
func (b *Backend) blobPlaintextLen(ctx context.Context, space did.DID, digest multihash.Multihash, storedSize int64) (int64, error) {
	params, err := b.encParams.GetEncryptionParams(ctx, space, digest)
	if errors.Is(err, registry.ErrNotFound) {
		return 0, fmt.Errorf("blob %x has no encryption-params row", digest)
	}
	if err != nil {
		return 0, fmt.Errorf("encryption params for blob %x: %w", digest, err)
	}
	plainLen, err := fee.BodyDescriptor{HeaderLen: params.HeaderLen, AAD: params.AAD}.PlaintextSize(storedSize)
	if err != nil {
		return 0, fmt.Errorf("blob %x: %d stored bytes do not fit its FEE geometry: %w", digest, storedSize, err)
	}
	return plainLen, nil
}
