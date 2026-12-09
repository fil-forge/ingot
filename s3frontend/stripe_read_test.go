package s3frontend

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/fil-forge/versitygw/s3response"

	stripecmds "github.com/fil-forge/libforge/commands/stripe"
	"github.com/fil-forge/libforge/testutil"
	"github.com/fil-forge/ucantone/did"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"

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

// A range inside one data piece opens that piece and reads the others as
// empty, which the race detector checks while the opens run in parallel.
func TestGetObjectReadsARangeInsideOneDataPiece(t *testing.T) {
	for _, plaintext := range []bool{false, true} {
		t.Run(fmt.Sprintf("plaintext %v", plaintext), func(t *testing.T) {
			b, _, _ := newStripeBackend(t)
			if plaintext {
				setNone(t, b)
			}
			body := codedBody()
			putObjV(t, b, "any-key", body)

			for _, start := range []int{10, len(body) - 100} {
				got := getRange(t, b, "any-key", fmt.Sprintf("bytes=%d-%d", start, start+20))
				require.True(t, bytes.Equal(body[start:start+21], got), "bytes=%d-%d differs from the bytes stored", start, start+20)
			}
		})
	}
}

func TestGetObjectLeavesNoPieceOpenWhenItsHeadersCannotBeRead(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	lockBucket(t, b)
	putObjV(t, b, "any-key", codedBody())
	// A stored retention that does not parse fails the object-lock headers.
	require.NoError(t, b.PutObjectRetention(context.Background(), "bk", "any-key", "", []byte("not json")), "PutObjectRetention")

	_, _, err := getObjV(t, b, "any-key", "")

	require.ErrorContains(t, err, "parse stored retention")
	require.Zero(t, nodes.openReads(), "piece reads left open")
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

func TestStripeRecordsLoadSeveralAtOnce(t *testing.T) {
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

	recs := catalogRecords(cat, testutil.RandomDID(t))
	require.NoError(t, recs.load(context.Background(), digests))

	require.Greater(t, cat.max, 1, "records loaded at once")
	for _, d := range digests {
		_, ok := recs.known[string(d)]
		require.True(t, ok, "record of %s loaded", msbucket.StripeLink(d))
	}
}

// codedPieces puts a coded body under any-key and returns it with the
// digests of its stripe's pieces, data then parity.
func codedPieces(t *testing.T, b *Backend, nodes *stripeNodes) ([]byte, [][]byte) {
	t.Helper()
	body := testBody(5<<20 + 12345)
	putObjV(t, b, "any-key", body)
	return body, nodes.sent()[0].digests(t)
}

func TestGetObjectReadsAroundAPieceThatFails(t *testing.T) {
	for name, fail := range map[string]func(nodes *stripeNodes, pieces [][]byte){
		"a data piece lost before the read": func(n *stripeNodes, p [][]byte) { n.lose(p[1]) },
		"a data piece failing part way":     func(n *stripeNodes, p [][]byte) { n.failAfter(p[0], 1<<20+5, -1) },
		"a data piece failing once":         func(n *stripeNodes, p [][]byte) { n.failAfter(p[2], 300_000, 1) },
		// With every parity piece lost, only asking for the piece again reads past it.
		"a data piece failing once with no parity left": func(n *stripeNodes, p [][]byte) {
			for _, parity := range p[anyK:] {
				n.lose(parity)
			}
			n.failAfter(p[2], 300_000, 1)
		},
		// With every parity piece lost, only opening the piece again reads past it.
		"a data piece refusing an open with no parity left": func(n *stripeNodes, p [][]byte) {
			for _, parity := range p[anyK:] {
				n.lose(parity)
			}
			n.refuse(p[2], 1)
		},
		"a data piece that stalls":       func(n *stripeNodes, p [][]byte) { n.stall(p[2]) },
		"two data pieces lost":           func(n *stripeNodes, p [][]byte) { n.lose(p[0]); n.lose(p[2]) },
		"a data and a parity piece lost": func(n *stripeNodes, p [][]byte) { n.lose(p[1]); n.lose(p[anyK]) },
	} {
		t.Run(name, func(t *testing.T) {
			setPieceStallTimeout(t, 200*time.Millisecond)
			b, _, nodes := newStripeBackend(t)
			body, pieces := codedPieces(t, b, nodes)
			fail(nodes, pieces)

			_, got, err := getObjV(t, b, "any-key", "")
			require.NoError(t, err, "GetObject")
			require.True(t, bytes.Equal(body, got), "the body read back differs from the one stored (%d bytes read, %d wanted)", len(got), len(body))

			start, end := len(body)/3, len(body)-3
			got = getRange(t, b, "any-key", fmt.Sprintf("bytes=%d-%d", start, end))
			require.True(t, bytes.Equal(body[start:end+1], got), "the range read back differs from the bytes stored")
		})
	}
}

func TestGetObjectReadsAStripeOfCopiesPastACopyThatFailsPartWay(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	body := testBody(70_000)
	putObjV(t, b, "any-key", body)
	nodes.failAfter(nodes.sent()[0].digests(t)[0], 30_000, 1)

	_, got, err := getObjV(t, b, "any-key", "")

	require.NoError(t, err, "GetObject")
	require.True(t, bytes.Equal(body, got), "the body read back differs from the one stored")
}

func TestGetObjectReadsAStripeOfCopiesFromAnotherCopyWhenOneStalls(t *testing.T) {
	setPieceStallTimeout(t, 200*time.Millisecond)
	b, _, nodes := newStripeBackend(t)
	body := testBody(70_000)
	putObjV(t, b, "any-key", body)
	nodes.stall(nodes.sent()[0].digests(t)[0])

	_, got, err := getObjV(t, b, "any-key", "")

	require.NoError(t, err, "GetObject")
	require.True(t, bytes.Equal(body, got), "the body read back differs from the one stored")
}

func TestGetObjectAnswersServiceUnavailableWhenFewerThanKPiecesOpen(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	_, pieces := codedPieces(t, b, nodes)
	// anyM+1 pieces lost leaves anyK-1.
	for _, p := range pieces[:anyM+1] {
		nodes.lose(p)
	}

	_, _, err := getObjV(t, b, "any-key", "")

	require.Equal(t, errServiceUnavailable, err)
}

func TestGetObjectEndsTheBodyWhenFewerThanKPiecesRemainPartWay(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	body, pieces := codedPieces(t, b, nodes)
	for _, p := range pieces[:anyM+1] {
		nodes.failAfter(p, 1<<20+5, -1)
	}
	bucket, key := "bk", "any-key"

	out, err := b.GetObject(context.Background(), &s3.GetObjectInput{Bucket: &bucket, Key: &key})
	require.NoError(t, err, "GetObject answers before the pieces fail")
	defer out.Body.Close()
	got, err := io.ReadAll(out.Body)

	require.ErrorIs(t, err, errStripeUnreadable)
	require.Less(t, len(got), len(body), "bytes read before the body ended")
}

func TestGetObjectReadsPastAPieceThatSendsWrongBytes(t *testing.T) {
	for name, fail := range map[string]func(nodes *stripeNodes, pieces [][]byte){
		"a data piece":    func(n *stripeNodes, p [][]byte) { n.sendWrong(p[1]) },
		"two data pieces": func(n *stripeNodes, p [][]byte) { n.sendWrong(p[0]); n.sendWrong(p[2]) },
		"a parity piece read in place of a lost data piece": func(n *stripeNodes, p [][]byte) {
			n.lose(p[0])
			n.sendWrong(p[anyK])
		},
	} {
		t.Run(name, func(t *testing.T) {
			b, _, nodes := newStripeBackend(t)
			body, pieces := codedPieces(t, b, nodes)
			fail(nodes, pieces)

			_, got, err := getObjV(t, b, "any-key", "")
			require.NoError(t, err, "GetObject")
			require.True(t, bytes.Equal(body, got), "the body read back differs from the one stored (%d bytes read, %d wanted)", len(got), len(body))

			start, end := len(body)/3, len(body)-3
			got = getRange(t, b, "any-key", fmt.Sprintf("bytes=%d-%d", start, end))
			require.True(t, bytes.Equal(body[start:end+1], got), "the range read back differs from the bytes stored")
		})
	}
}

func TestGetObjectReadsAStripeOfCopiesFromAnotherCopyWhenOneSendsWrongBytes(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	body := testBody(70_000)
	putObjV(t, b, "any-key", body)
	nodes.sendWrong(nodes.sent()[0].digests(t)[0])

	_, got, err := getObjV(t, b, "any-key", "")

	require.NoError(t, err, "GetObject")
	require.True(t, bytes.Equal(body, got), "the body read back differs from the one stored")
}

func TestGetObjectAnswersServiceUnavailableWhenEveryCopySendsWrongBytes(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	putObjV(t, b, "any-key", testBody(70_000))
	nodes.sendWrongFrom(nodes.sent()[0].digests(t)[0], math.MaxInt)

	_, _, err := getObjV(t, b, "any-key", "")

	require.Equal(t, errServiceUnavailable, err)
}

func TestGetObjectAnswersServiceUnavailableWhenMoreThanMPiecesSendWrongBytes(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	_, pieces := codedPieces(t, b, nodes)
	for _, p := range pieces[:anyM+1] {
		nodes.sendWrong(p)
	}

	_, _, err := getObjV(t, b, "any-key", "")

	require.Equal(t, errServiceUnavailable, err)
}

// setPieceStallTimeout sets how long a read of a piece may go unanswered
// for the test.
func setPieceStallTimeout(t *testing.T, d time.Duration) {
	old := pieceStallTimeout
	pieceStallTimeout = d
	t.Cleanup(func() { pieceStallTimeout = old })
}

// endlessPiece serves a piece that never ends, whatever range is asked for.
type endlessPiece struct{}

func (endlessPiece) OpenBlob(context.Context, did.DID, multihash.Multihash) (io.ReadCloser, error) {
	return io.NopCloser(iotest.OneByteReader(endless{})), nil
}

func (p endlessPiece) OpenBlobRange(ctx context.Context, space did.DID, d multihash.Multihash, _, _ int64) (io.ReadCloser, error) {
	return p.OpenBlob(ctx, space, d)
}

type endless struct{}

func (endless) Read(p []byte) (int, error) { return len(p), nil }

func TestPieceCheckStopsAtThePieceSizeWhenTheNodeSendsMore(t *testing.T) {
	o := &decryptingOpener{read: endlessPiece{}}
	piece, err := multihash.Sum([]byte("any-piece"), multihash.SHA2_256, -1)
	require.NoError(t, err)
	done := make(chan bool)

	go func() { done <- o.pieceMatches(context.Background(), testutil.RandomDID(t), piece, 9) }()

	select {
	case matched := <-done:
		require.False(t, matched, "a piece longer than its size matches")
	case <-time.After(5 * time.Second):
		t.Fatal("the check is still reading a piece longer than its size")
	}
}

func TestPieceCheckLeavesOutAPieceItCannotRead(t *testing.T) {
	o := &decryptingOpener{read: newStripeNodes()}
	piece, err := multihash.Sum([]byte("any-piece"), multihash.SHA2_256, -1)
	require.NoError(t, err)

	require.False(t, o.pieceMatches(context.Background(), testutil.RandomDID(t), piece, 9))
}
