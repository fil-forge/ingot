package s3frontend

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/fil-forge/versitygw/s3response"
	"github.com/filecoin-project/go-fee/aesstream"

	stripecmds "github.com/fil-forge/libforge/commands/stripe"
	"github.com/fil-forge/libforge/digestutil"
	"github.com/fil-forge/libforge/testutil"
	"github.com/fil-forge/ucantone/did"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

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
		"a data piece refusing an open":     func(n *stripeNodes, p [][]byte) { n.refuse(p[2], 1) },
		"two data pieces lost":              func(n *stripeNodes, p [][]byte) { n.lose(p[0]); n.lose(p[2]) },
		"a data and a parity piece lost":    func(n *stripeNodes, p [][]byte) { n.lose(p[1]); n.lose(p[anyK]) },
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

func TestGetObjectDoesNotAskAgainForAPieceTheReadTierGaveUpOn(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	body, pieces := codedPieces(t, b, nodes)
	nodes.refuse(pieces[2], 1)

	_, got, err := getObjV(t, b, "any-key", "")

	require.NoError(t, err, "GetObject")
	require.True(t, bytes.Equal(body, got), "the body read back differs from the one stored")
	require.Equal(t, 1, nodes.opensOf(pieces[2]), "opens of the failed piece")
}

func TestGetObjectSkipsOnLaterStripesANodeThatFailedOnAnEarlierOne(t *testing.T) {
	// Blobs of at most 4 MiB make Reed-Solomon stripes of 9 MiB, so the body
	// is two of them, and every stripe's slot 1 is on the same node.
	b, _, nodes := newStripeBackend(t, func(d *Deps) { d.MaxBlobSize = 4 << 20 })
	body := testBody(18 << 20)
	putObjV(t, b, "any-key", body)
	nodes.takeDown(pieceNode(1))
	bucket, key := "bk", "any-key"

	// The memory of failed nodes the auth layer puts on each request.
	out, err := b.GetObject(blockstore.WithNodeMemory(context.Background()), &s3.GetObjectInput{Bucket: &bucket, Key: &key})
	require.NoError(t, err, "GetObject")
	defer out.Body.Close()
	got, err := io.ReadAll(out.Body)

	require.NoError(t, err, "read the body")
	require.True(t, bytes.Equal(body, got), "the body read back differs from the one stored")
	require.Len(t, nodes.sent(), 2, "stripes")
	require.Equal(t, 1, nodes.asksOf(pieceNode(1)), "opens sent to the node that is down")
}

func TestGetObjectFailsWithThePiecesErrorWhenItIsNotOneTheReadGoesOnFrom(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	_, pieces := codedPieces(t, b, nodes)
	refusal := errors.New("any refusal every piece would give")
	nodes.answer(pieces[1], refusal)

	_, _, err := getObjV(t, b, "any-key", "")

	require.ErrorIs(t, err, refusal)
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

func TestGetObjectAnswersServiceUnavailableWhenNoCopyOfAStripeOfCopiesAnswers(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	putObjV(t, b, "any-key", testBody(70_000))
	nodes.lose(nodes.sent()[0].digests(t)[0])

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

func TestCopyObjectAnswersServiceUnavailableWhenItsSourceStripeCannotBeRead(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	_, pieces := codedPieces(t, b, nodes)
	for _, p := range pieces[:anyM+1] {
		nodes.lose(p)
	}
	bucket, src, dst := "bk", "bk/any-key", "any-copy"

	// A copy that re-encrypts its source reads it.
	_, err := b.CopyObject(context.Background(), s3response.CopyObjectInput{Bucket: &bucket, Key: &dst, CopySource: &src, ChecksumAlgorithm: types.ChecksumAlgorithmSha256})

	require.Equal(t, errServiceUnavailable, err)
}

func TestUploadPartCopyAnswersServiceUnavailableWhenItsSourceStripeCannotBeRead(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	_, pieces := codedPieces(t, b, nodes)
	for _, p := range pieces[:anyM+1] {
		nodes.lose(p)
	}
	bucket, key, src := "bk", "any-part-copy", "bk/any-key"
	up, err := b.CreateMultipartUpload(context.Background(), s3response.CreateMultipartUploadInput{Bucket: &bucket, Key: &key})
	require.NoError(t, err, "CreateMultipartUpload")
	part := int32(1)

	_, err = b.UploadPartCopy(context.Background(), &s3.UploadPartCopyInput{Bucket: &bucket, Key: &key, UploadId: &up.UploadId, PartNumber: &part, CopySource: &src})

	require.Equal(t, errServiceUnavailable, err)
}

// collectStripeMetrics reads the stripe read counters, by name and
// attributes.
func collectStripeMetrics(t *testing.T, reader *sdkmetric.ManualReader) map[string]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm), "collect")
	got := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			d, ok := m.Data.(metricdata.Sum[int64])
			if !ok || !strings.HasPrefix(m.Name, "ingot.stripes.") {
				continue
			}
			for _, dp := range d.DataPoints {
				var attrs []string
				for _, kv := range dp.Attributes.ToSlice() {
					attrs = append(attrs, string(kv.Key)+"="+kv.Value.String())
				}
				got[m.Name+"{"+strings.Join(attrs, ",")+"}"] = dp.Value
			}
		}
	}
	return got
}

func TestStripeReadsAreCountedByOutcomeWithTheirPieceFailures(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	b, _, nodes := newStripeBackend(t, meteredBackend(reader))
	_, pieces := codedPieces(t, b, nodes)
	_, _, err := getObjV(t, b, "any-key", "")
	require.NoError(t, err, "healthy GetObject")
	nodes.lose(pieces[1])
	_, _, err = getObjV(t, b, "any-key", "")
	require.NoError(t, err, "degraded GetObject")
	nodes.lose(pieces[0])
	nodes.lose(pieces[2])
	_, _, err = getObjV(t, b, "any-key", "")
	require.Equal(t, errServiceUnavailable, err, "unreadable GetObject")

	require.Equal(t, map[string]int64{
		"ingot.stripes.reads{outcome=healthy}":    1,
		"ingot.stripes.reads{outcome=degraded}":   1,
		"ingot.stripes.reads{outcome=unreadable}": 1,
		// One failure in the degraded read; three before the unreadable one
		// gave up.
		"ingot.stripes.piece_failures{node=did:web:node-1,reason=not_allocated}": 2,
		"ingot.stripes.piece_failures{node=did:web:node-0,reason=not_allocated}": 1,
		"ingot.stripes.piece_failures{node=did:web:node-2,reason=not_allocated}": 1,
	}, collectStripeMetrics(t, reader))
}

func TestGetObjectReadsPastAPieceThatSendsWrongBytes(t *testing.T) {
	for name, fail := range map[string]func(nodes *stripeNodes, pieces [][]byte){
		"a data piece": func(n *stripeNodes, p [][]byte) { n.sendWrong(p[1], 1) },
		"a parity piece read in place of a lost data piece": func(n *stripeNodes, p [][]byte) {
			n.lose(p[0])
			n.sendWrong(p[anyK], anyK)
		},
		// The lost piece is read around without counting as wrong.
		"a data piece, with another lost": func(n *stripeNodes, p [][]byte) {
			n.lose(p[0])
			n.sendWrong(p[1], 1)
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

func TestGetObjectFailsWithTheTagErrorWhenTwoPiecesSendWrongBytes(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	_, pieces := codedPieces(t, b, nodes)
	nodes.sendWrong(pieces[0], 0)
	nodes.sendWrong(pieces[2], 2)

	_, _, err := getObjV(t, b, "any-key", "")

	require.ErrorIs(t, err, aesstream.ErrCorrupted)
}

func TestGetObjectEndsTheSearchForAWrongPieceOnAnErrorThatIsNotATag(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	_, pieces := codedPieces(t, b, nodes)
	nodes.sendWrong(pieces[1], 1)
	// Every candidate reads the first parity piece.
	refusal := errors.New("any refusal every piece would give")
	nodes.answer(pieces[anyK], refusal)
	bucket, key := "bk", "any-key"

	// The first chunk is in the first data piece alone.
	out, err := b.GetObject(context.Background(), &s3.GetObjectInput{Bucket: &bucket, Key: &key})
	require.NoError(t, err, "GetObject")
	defer out.Body.Close()
	_, err = io.ReadAll(out.Body)

	require.ErrorIs(t, err, refusal)
}

func TestGetObjectReadsAStripeOfCopiesFromAnotherNodeWhenOneSendsWrongBytes(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	body := testBody(70_000)
	putObjV(t, b, "any-key", body)
	nodes.sendWrong(nodes.sent()[0].digests(t)[0], 0)

	_, got, err := getObjV(t, b, "any-key", "")

	require.NoError(t, err, "GetObject")
	require.True(t, bytes.Equal(body, got), "the body read back differs from the one stored")
}

func TestGetObjectReadsAStripeOfCopiesFromAThirdNodeWhenTheCopyFailedOverToSendsWrongBytes(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	body := testBody(70_000)
	putObjV(t, b, "any-key", body)
	digest := nodes.sent()[0].digests(t)[0]
	nodes.failOver(digest, 1000) // the first copy's node goes away part way
	nodes.sendWrong(digest, 1)   // and the copy read in its place is wrong

	_, got, err := getObjV(t, b, "any-key", "")

	require.NoError(t, err, "GetObject")
	require.True(t, bytes.Equal(body, got), "the body read back differs from the one stored")
}

func TestGetObjectAnswersServiceUnavailableWhenEveryCopySendsWrongBytes(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	putObjV(t, b, "any-key", testBody(70_000))
	nodes.sendWrong(nodes.sent()[0].digests(t)[0], 0, 1, 2)

	_, _, err := getObjV(t, b, "any-key", "")

	require.Equal(t, errServiceUnavailable, err)
}

func TestAPieceThatSendsWrongBytesIsCountedAgainstItsNode(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	b, _, nodes := newStripeBackend(t, meteredBackend(reader))
	_, pieces := codedPieces(t, b, nodes)
	nodes.sendWrong(pieces[1], 1)

	_, _, err := getObjV(t, b, "any-key", "")

	require.NoError(t, err, "GetObject")
	require.Equal(t, map[string]int64{
		"ingot.stripes.reads{outcome=degraded}":                                1,
		"ingot.stripes.piece_failures{node=did:web:node-1,reason=wrong_bytes}": 1,
	}, collectStripeMetrics(t, reader))
}

func TestAPieceThatSendsWrongBytesIsLoggedWithItsDigestAndNode(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	b, _, nodes := newStripeBackend(t, func(d *Deps) { d.Logger = zap.New(core) })
	_, pieces := codedPieces(t, b, nodes)
	nodes.sendWrong(pieces[1], 1)

	_, _, err := getObjV(t, b, "any-key", "")

	require.NoError(t, err, "GetObject")
	var got []map[string]any
	for _, e := range logs.FilterMessage("stripe piece sent wrong bytes; reading without it").All() {
		f := e.ContextMap()
		got = append(got, map[string]any{"slot": f["slot"], "piece": f["piece"], "node": f["node"]})
	}
	require.Equal(t, []map[string]any{{"slot": int64(1), "piece": digestutil.Format(pieces[1]), "node": "did:web:node-1"}}, got)
}
