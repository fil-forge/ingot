package s3frontend

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/fil-forge/versitygw/s3response"

	stripecmds "github.com/fil-forge/libforge/commands/stripe"
	"github.com/fil-forge/libforge/testutil"
	"github.com/fil-forge/ucantone/did"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"

	"github.com/fil-forge/ingot/blockstore"
	msbucket "github.com/fil-forge/ingot/bucket"
)

// A Complete reads a part back when its tree was hashed at the wrong offset.
// These tests read a stripe a PutObject stored, through the opener that read
// uses.

// record is the stripe's encoded record, as the write that sent it keeps it.
func (st *sentStripe) record(t testing.TB) []byte {
	t.Helper()
	var digests []multihash.Multihash
	for _, d := range st.digests(t) {
		digests = append(digests, d)
	}
	rec, err := stripecmds.RecordFor(st.scheme, st.size, digests)
	require.NoError(t, err, "record")
	var raw bytes.Buffer
	require.NoError(t, rec.MarshalCBOR(&raw), "encode the record")
	return raw.Bytes()
}

// putStripe puts body under any-key and returns it as the one stripe it
// was stored as, with the stripe's record.
func putStripe(t *testing.T, b *Backend, nodes *stripeNodes, body []byte) (msbucket.BlobRefs, [][]byte) {
	t.Helper()
	putObjV(t, b, "any-key", body)
	sent := nodes.sent()
	require.Len(t, sent, 1, "stripes added")
	var refs msbucket.BlobRefs
	refs.Append(currentBody(t, b, "any-key").Stripes.Head[0].Stripe.Hash(), int64(len(body)))
	return refs, [][]byte{sent[0].record(t)}
}

func TestStripeBodyOpenerReadsARangeOfAStripeFromItsNodes(t *testing.T) {
	for name, tc := range map[string]struct {
		size      int
		plaintext bool
	}{
		"coded":                     {size: 5<<20 + 12345},
		"stored as copies":          {size: 70_000},
		"coded, stored as received": {size: 5<<20 + 12345, plaintext: true},
	} {
		t.Run(name, func(t *testing.T) {
			b, _, nodes := newStripeBackend(t)
			if tc.plaintext {
				setNone(t, b)
			}
			body := testBody(tc.size)
			refs, records := putStripe(t, b, nodes, body)
			ctx, space := context.Background(), bucketSpace(t, b)
			start, end := int64(tc.size/3), int64(tc.size-3)

			opener, err := b.stripeBodyOpener(ctx, space, refs, records, tc.plaintext, start, end)
			require.NoError(t, err, "opener")
			rc := msbucket.OpenBodyRange(ctx, opener, space, refs, start, end)
			defer rc.Close()
			got, err := io.ReadAll(rc)

			require.NoError(t, err, "read")
			require.True(t, bytes.Equal(body[start:end+1], got), "the range read back differs from the bytes stored (%d bytes read, %d wanted)", len(got), end-start+1)
		})
	}
}

func TestStripeBodyOpenerFailsTheReadWhenADataPieceCannotBeOpened(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	body := codedBody()
	refs, records := putStripe(t, b, nodes, body)
	nodes.lose(nodes.sent()[0].digests(t)[1])
	ctx, space := context.Background(), bucketSpace(t, b)

	opener, err := b.stripeBodyOpener(ctx, space, refs, records, false, 0, int64(len(body))-1)
	require.NoError(t, err, "opener")
	rc := msbucket.OpenBodyRange(ctx, opener, space, refs, 0, int64(len(body))-1)
	defer rc.Close()
	_, err = io.ReadAll(rc)

	require.ErrorContains(t, err, "stripe piece 1")
}

func TestStripeBodyOpenerRefusesAStripeItHasNoRecordOf(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	body := codedBody()
	refs, _ := putStripe(t, b, nodes, body)

	_, err := b.stripeBodyOpener(context.Background(), bucketSpace(t, b), refs, nil, false, 0, int64(len(body))-1)

	require.ErrorContains(t, err, "has no record; refusing to read it")
}

func TestGetObjectReadsABodyStoredAsStripes(t *testing.T) {
	for name, tc := range map[string]struct {
		size      int
		plaintext bool
		mods      []func(*Deps)
	}{
		"coded":                     {size: 5<<20 + 12345},
		"stored as copies":          {size: 70_000},
		"coded, stored as received": {size: 5<<20 + 12345, plaintext: true},
		// Blobs of at most 4 MiB make stripe chunks of 9 MiB: one coded
		// stripe and one of copies.
		"in two stripes": {size: 10 << 20, mods: []func(*Deps){func(d *Deps) { d.MaxBlobSize = 4 << 20 }}},
	} {
		t.Run(name, func(t *testing.T) {
			b, _, _ := newStripeBackend(t, tc.mods...)
			if tc.plaintext {
				setNone(t, b)
			}
			body := testBody(tc.size)
			putObjV(t, b, "any-key", body)

			_, got, err := getObjV(t, b, "any-key", "")
			require.NoError(t, err, "GetObject")
			require.True(t, bytes.Equal(body, got), "the body read back differs from the one stored (%d bytes read, %d wanted)", len(got), len(body))

			start, end := tc.size/3, tc.size-3
			got = getRange(t, b, "any-key", fmt.Sprintf("bytes=%d-%d", start, end))
			require.True(t, bytes.Equal(body[start:end+1], got), "the range read back differs from the bytes stored (%d bytes read, %d wanted)", len(got), end-start+1)
		})
	}
}

func TestCopyObjectCopiesASourceStoredAsStripes(t *testing.T) {
	for name, algo := range map[string]types.ChecksumAlgorithm{
		"pinning its body": "",
		// Another checksum algorithm than the source's makes CopyObject read
		// the source to compute it.
		"reading its body": types.ChecksumAlgorithmSha256,
	} {
		t.Run(name, func(t *testing.T) {
			b, _, _ := newStripeBackend(t)
			body := codedBody()
			putObjV(t, b, "any-source", body)
			bucket, source := "bk", "bk/any-source"

			_, err := b.CopyObject(context.Background(), s3response.CopyObjectInput{Bucket: &bucket, Key: aws.String("any-copy"), CopySource: &source, ChecksumAlgorithm: algo})
			require.NoError(t, err, "CopyObject")

			_, got, err := getObjV(t, b, "any-copy", "")
			require.NoError(t, err, "GetObject")
			require.True(t, bytes.Equal(body, got), "the copy differs from its source")
		})
	}
}

// slowCatalog serves stripe records, each after a pause, and records how
// many it served at once.
type slowCatalog struct {
	recs          map[cid.Cid]stripecmds.Record
	mu            sync.Mutex
	inFlight, max int
}

func (c *slowCatalog) Get(_ context.Context, _ did.DID, k cid.Cid, out any) error {
	c.mu.Lock()
	c.inFlight++
	c.max = max(c.max, c.inFlight)
	c.mu.Unlock()
	time.Sleep(20 * time.Millisecond)
	c.mu.Lock()
	c.inFlight--
	c.mu.Unlock()
	var buf bytes.Buffer
	if err := c.recs[k].MarshalCBOR(&buf); err != nil {
		return err
	}
	return out.(interface{ UnmarshalCBOR(io.Reader) error }).UnmarshalCBOR(&buf)
}

// slowStore is a catalog read store whose Get is cat's.
type slowStore struct {
	blockstore.ReadStore
	cat *slowCatalog
}

func (s slowStore) Get(ctx context.Context, space did.DID, k cid.Cid, out any) error {
	return s.cat.Get(ctx, space, k, out)
}

// anySlowCatalog holds the records of four stripes of copies, and returns
// their digests.
func anySlowCatalog(t *testing.T) (*slowCatalog, []multihash.Multihash) {
	t.Helper()
	cat := &slowCatalog{recs: map[cid.Cid]stripecmds.Record{}}
	var digests []multihash.Multihash
	for i := range 4 {
		d, err := multihash.Sum([]byte{byte(i)}, multihash.SHA2_256, -1)
		require.NoError(t, err)
		rec := stripecmds.Record{RecordUnion: stripecmds.RecordUnion{Copies: &stripecmds.CopiesStripe{Size: 1, Digest: d, Copies: 3}}}
		s, err := rec.Link()
		require.NoError(t, err)
		cat.recs[s] = rec
		digests = append(digests, s.Hash())
	}
	return cat, digests
}

func TestStripeRecordsLoadSeveralAtOnce(t *testing.T) {
	cat, digests := anySlowCatalog(t)

	recs := catalogRecords(cat, testutil.RandomDID(t))
	require.NoError(t, recs.load(context.Background(), digests))

	require.Greater(t, cat.max, 1, "records loaded at once")
	for _, d := range digests {
		_, ok := recs.known[string(d)]
		require.True(t, ok, "record of %s loaded", msbucket.StripeLink(d))
	}
}

func TestAPinnedCopyReadsItsStripeRecordsSeveralAtOnce(t *testing.T) {
	cat, digests := anySlowCatalog(t)
	refs := make(msbucket.BlobRefs, len(digests))
	for i, d := range digests {
		refs[i] = msbucket.BlobRef{Digest: d}
	}

	got, err := (&Backend{read: slowStore{cat: cat}}).encodedRecords(context.Background(), testutil.RandomDID(t), refs)

	require.NoError(t, err)
	require.Len(t, got, len(digests))
	require.Greater(t, cat.max, 1, "records loaded at once")
}
