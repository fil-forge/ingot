package s3frontend

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	stripecmds "github.com/fil-forge/libforge/commands/stripe"
	"github.com/fil-forge/libforge/erasure"
	"github.com/fil-forge/ucantone/did"
	"github.com/fil-forge/ucantone/ucan"
	"github.com/fil-forge/versitygw/s3err"
	"github.com/fil-forge/versitygw/s3response"
	"github.com/filecoin-project/go-fee"
	block "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"

	"github.com/fil-forge/ingot/blockstore"
	msbucket "github.com/fil-forge/ingot/bucket"
	"github.com/fil-forge/ingot/internal/testfakes"
	"github.com/fil-forge/ingot/regionkey"
	"github.com/fil-forge/ingot/registry"
	"github.com/fil-forge/ingot/uploader"
)

// stripeNodes stands in for the upload service and the nodes of a region
// that codes. It allocates a stripe's slots as the scheme lays them out,
// keeps the bytes each slot is sent, and accepts a stripe whose pieces were
// all sent under the digests of those bytes, answering with the S they give.
type stripeNodes struct {
	testfakes.NopUploader

	mu      sync.Mutex
	stripes []*sentStripe
	slots   map[cid.Cid]*sentSlot
	// blobAdds counts the blobs added outside a stripe.
	blobAdds int
	removed  []cid.Cid
	// lost are the digests of the pieces the nodes no longer serve.
	lost map[string]bool
	// failing are the pieces whose reads fail part way, by digest.
	failing map[string]*pieceFailure
	// refused counts the opens of a piece still to be refused.
	refused map[string]int
	// answers are errors the opens of a piece fail with that are not the
	// read tier giving up on it, by digest.
	answers map[string]error
	// opens counts the opens of each piece, by digest.
	opens map[string]int
	// down are the nodes that answer nothing, as the read tier finds them:
	// it asks one once and excludes it from the request's reads.
	down map[string]bool
	// asks counts the opens sent to each node that is down, by DID.
	asks map[string]int
	// wrong are the slots, by digest, whose nodes send the piece's bytes
	// flipped.
	wrong map[string]map[int]bool
	// failsOver are the stripes of copies, by digest, whose next read fails
	// part way, after the bytes given, and goes on from the next copy, as
	// the read tier does.
	failsOver map[string]int
	// open counts the piece reads opened and not yet closed.
	open int
	// startErr and concludeErr, when set, are the answers to a /stripe/add
	// and to a conclude. A test that changes concludeErr between concludes
	// sets it with failConcludes.
	startErr, concludeErr error
	// gate, when set, holds every conclude until it is closed (hold), and
	// entered signals each one as it starts.
	gate    chan struct{}
	entered chan struct{}
	// concludes counts the concludes started.
	concludes int
}

// sentStripe is one /stripe/add and the bytes its slots were sent.
type sentStripe struct {
	scheme stripecmds.Scheme
	size   uint64
	slots  []*sentSlot
}

type sentSlot struct {
	stripe *sentStripe
	data   []byte
}

func newStripeNodes() *stripeNodes {
	return &stripeNodes{slots: map[cid.Cid]*sentSlot{}, lost: map[string]bool{}, failing: map[string]*pieceFailure{}, refused: map[string]int{}, answers: map[string]error{}, opens: map[string]int{}, down: map[string]bool{}, asks: map[string]int{}, wrong: map[string]map[int]bool{}, failsOver: map[string]int{}}
}

func (n *stripeNodes) StartBlob(ctx context.Context, space did.DID, size int64) (uploader.StreamedBlob, error) {
	n.mu.Lock()
	n.blobAdds++
	n.mu.Unlock()
	return n.NopUploader.StartBlob(ctx, space, size)
}

func (n *stripeNodes) StartStripe(_ context.Context, _ did.DID, scheme stripecmds.Scheme, size uint64) ([]uploader.StreamedBlob, error) {
	if n.startErr != nil {
		return nil, n.startErr
	}
	var sizes []uint64
	if rs := scheme.ReedSolomon; rs != nil {
		layout, err := erasure.NewLayout(size, rs.K, rs.M, rs.CellSize)
		if err != nil {
			return nil, err
		}
		for slot := range layout.Slots() {
			sizes = append(sizes, layout.PieceSize(slot))
		}
	} else {
		for range scheme.Copies.Copies {
			sizes = append(sizes, size)
		}
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	st := &sentStripe{scheme: scheme, size: size}
	n.stripes = append(n.stripes, st)
	out := make([]uploader.StreamedBlob, len(sizes))
	for slot, pieceSize := range sizes {
		sum, err := multihash.Sum(fmt.Appendf(nil, "stripe %d slot %d", len(n.stripes), slot), multihash.SHA2_256, -1)
		if err != nil {
			return nil, err
		}
		add := cid.NewCidV1(cid.Raw, sum)
		sl := &sentSlot{stripe: st}
		st.slots = append(st.slots, sl)
		n.slots[add] = sl
		out[slot] = uploader.StreamedBlob{Size: int64(pieceSize), AddTask: add, AcceptTask: add, PutInvocation: []byte("put")}
	}
	return out, nil
}

func (n *stripeNodes) PutBlob(ctx context.Context, blob uploader.StreamedBlob, body io.Reader) error {
	n.mu.Lock()
	sl := n.slots[blob.AddTask]
	n.mu.Unlock()
	if sl == nil {
		return n.NopUploader.PutBlob(ctx, blob, body)
	}
	data, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	if int64(len(data)) != blob.Size {
		return fmt.Errorf("slot was sent %d bytes, allocated %d", len(data), blob.Size)
	}
	n.mu.Lock()
	sl.data = data
	n.mu.Unlock()
	return nil
}

// hold makes every conclude from now on wait until the returned func is
// called. Each conclude signals n.entered as it starts.
func (n *stripeNodes) hold() (release func()) {
	gate := make(chan struct{})
	n.mu.Lock()
	n.gate, n.entered = gate, make(chan struct{}, 16)
	n.mu.Unlock()
	return sync.OnceFunc(func() { close(gate) })
}

// failConcludes makes every conclude from now on answer err, or succeed
// again when err is nil.
func (n *stripeNodes) failConcludes(err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.concludeErr = err
}

// concluded returns how many concludes have started.
func (n *stripeNodes) concluded() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.concludes
}

func (n *stripeNodes) ConcludeStripe(ctx context.Context, pieces []uploader.UploadedBlob) (cid.Cid, []uploader.BlobLocation, error) {
	n.mu.Lock()
	n.concludes++
	gate, entered := n.gate, n.entered
	n.mu.Unlock()
	if gate != nil {
		entered <- struct{}{}
		select {
		case <-gate:
		case <-ctx.Done():
			return cid.Undef, nil, ctx.Err()
		}
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.concludeErr != nil {
		return cid.Undef, nil, n.concludeErr
	}
	if len(pieces) == 0 {
		return cid.Undef, nil, errors.New("no pieces concluded")
	}
	st := n.slots[pieces[0].AddTask].stripe
	if len(pieces) != len(st.slots) {
		return cid.Undef, nil, fmt.Errorf("%d of the stripe's %d pieces concluded", len(pieces), len(st.slots))
	}
	digests := make([]multihash.Multihash, len(pieces))
	locations := make([]uploader.BlobLocation, len(pieces))
	for slot, p := range pieces {
		sl := n.slots[p.AddTask]
		if sl != st.slots[slot] {
			return cid.Undef, nil, fmt.Errorf("piece %d is not the stripe's slot %d", slot, slot)
		}
		sum := sha256.Sum256(sl.data)
		digest, err := multihash.Encode(sum[:], multihash.SHA2_256)
		if err != nil {
			return cid.Undef, nil, err
		}
		if !bytes.Equal(digest, p.Digest) {
			return cid.Undef, nil, fmt.Errorf("piece %d was concluded under a digest its bytes do not have", slot)
		}
		digests[slot] = digest
		locations[slot] = uploader.BlobLocation{Provider: fmt.Sprintf("did:web:node-%d", slot), URL: fmt.Sprintf("https://node-%d.test/%x", slot, digest), Size: p.Size}
	}
	rec, err := stripecmds.RecordFor(st.scheme, st.size, digests)
	if err != nil {
		return cid.Undef, nil, err
	}
	s, err := rec.Link()
	return s, locations, err
}

func (n *stripeNodes) RemoveStripe(_ context.Context, _ did.DID, s cid.Cid) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.removed = append(n.removed, s)
	return nil
}

// GetBlock serves no catalog blocks: those come from the log tier.
func (n *stripeNodes) GetBlock(context.Context, did.DID, cid.Cid) (block.Block, error) {
	return nil, blockstore.ErrNotFound
}

// OpenBlob serves a piece from the bytes a slot was sent, as the read tier
// does: from the first node holding it that the request has not excluded,
// node-<slot>, and giving up on it (blockstore.ErrNoLocationAnswered) when it
// is lost, refused or fails part way.
func (n *stripeNodes) OpenBlob(ctx context.Context, _ did.DID, digest multihash.Multihash) (io.ReadCloser, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.opens[string(digest)]++
	if err := n.answers[string(digest)]; err != nil {
		return nil, err
	}
	if n.refused[string(digest)] > 0 {
		n.refused[string(digest)]--
		return nil, fmt.Errorf("%w: the node is busy", blockstore.ErrNoLocationAnswered)
	}
	for _, st := range n.stripes {
		for slot, sl := range st.slots {
			sum := sha256.Sum256(sl.data)
			if d, _ := multihash.Encode(sum[:], multihash.SHA2_256); !bytes.Equal(d, digest) {
				continue
			}
			node := pieceNode(slot)
			if n.lost[string(digest)] {
				blockstore.ReportFailure(ctx, node, blockstore.FailureNotAllocated)
				continue
			}
			if blockstore.NodeMemoryOf(ctx).Excluded(node) {
				continue
			}
			if n.down[node.String()] {
				n.asks[node.String()]++
				blockstore.ReportFailure(ctx, node, blockstore.FailureNoAnswer)
				blockstore.NodeMemoryOf(ctx).Exclude(node)
				continue
			}
			r := n.served(digest, slot, sl.data)
			if after, ok := n.failsOver[string(digest)]; ok && slot+1 < len(st.slots) {
				delete(n.failsOver, string(digest))
				next := n.served(digest, slot+1, st.slots[slot+1].data)
				c := &countedRead{nodes: n, node: node}
				c.Reader = io.MultiReader(io.LimitReader(r, int64(after)), &switchedRead{switchTo: func() io.Reader {
					blockstore.ReportFailure(ctx, node, blockstore.FailureNoAnswer)
					blockstore.NodeMemoryOf(ctx).Exclude(node)
					c.node = pieceNode(slot + 1)
					_, _ = io.CopyN(io.Discard, next, int64(after))
					return next
				}})
				n.open++
				return c, nil
			}
			if f := n.failing[string(digest)]; f != nil && f.times != 0 {
				f.times--
				r = io.MultiReader(io.LimitReader(r, int64(f.after)), iotest.ErrReader(fmt.Errorf("%w: the node went away", blockstore.ErrNoLocationAnswered)))
			}
			n.open++
			return &countedRead{Reader: r, nodes: n, node: node}, nil
		}
	}
	return nil, fmt.Errorf("%w: no node holds %x", blockstore.ErrNoLocationAnswered, digest)
}

// OpenBlobRange serves bytes [start, end] of a piece as OpenBlob does,
// reporting the node it reads from.
func (n *stripeNodes) OpenBlobRange(ctx context.Context, space did.DID, digest multihash.Multihash, start, end int64) (io.ReadCloser, error) {
	rc, err := n.OpenBlob(ctx, space, digest)
	if err != nil {
		return nil, err
	}
	if _, err := io.CopyN(io.Discard, rc, start); err != nil {
		_ = rc.Close()
		return nil, err
	}
	c := rc.(*countedRead)
	c.Reader = io.LimitReader(c.Reader, end-start+1)
	return c, nil
}

// served is the bytes the node holding slot sends for the piece: data, or
// data flipped when the slot sends wrong bytes.
func (n *stripeNodes) served(digest multihash.Multihash, slot int, data []byte) io.Reader {
	if !n.wrong[string(digest)][slot] {
		return bytes.NewReader(data)
	}
	flipped := bytes.Clone(data)
	// A pattern of the piece's own, so that wrong pieces do not cancel out
	// when parity is decoded from them.
	for i := range flipped {
		flipped[i] ^= byte(i) | 1 ^ digest[len(digest)-1]
	}
	return bytes.NewReader(flipped)
}

// switchedRead reads from the reader switchTo returns, asked for at the
// first read.
type switchedRead struct {
	switchTo func() io.Reader
	r        io.Reader
}

func (s *switchedRead) Read(p []byte) (int, error) {
	if s.r == nil {
		s.r = s.switchTo()
	}
	return s.r.Read(p)
}

// failOver makes the next read of the stripe of copies with the given
// digest fail after after bytes and go on from the next copy.
func (n *stripeNodes) failOver(digest []byte, after int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.failsOver[string(digest)] = after
}

// pieceNode is the node the nodes hold a stripe's slot at.
func pieceNode(slot int) did.DID {
	return did.MustParse(fmt.Sprintf("did:web:node-%d", slot))
}

// countedRead is a piece read the nodes count as open until it is closed.
type countedRead struct {
	io.Reader
	nodes  *stripeNodes
	node   did.DID
	closed bool
}

func (c *countedRead) Node() did.DID { return c.node }

func (c *countedRead) Close() error {
	c.nodes.mu.Lock()
	defer c.nodes.mu.Unlock()
	if !c.closed {
		c.closed = true
		c.nodes.open--
	}
	return nil
}

func (n *stripeNodes) openReads() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.open
}

// pieceFailure is a piece whose next times reads fail after after bytes;
// times < 0 is every read.
type pieceFailure struct{ after, times int }

// failAfter makes the reads of the piece with the given digest fail after
// after bytes, times times (every time when times < 0).
func (n *stripeNodes) failAfter(digest []byte, after, times int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.failing[string(digest)] = &pieceFailure{after: after, times: times}
}

// refuse makes the next times opens of the piece with the given digest fail.
func (n *stripeNodes) refuse(digest []byte, times int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.refused[string(digest)] = times
}

// takeDown has node answer nothing from now on.
func (n *stripeNodes) takeDown(node did.DID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.down[node.String()] = true
}

// asksOf is the number of opens sent to node, a node that is down.
func (n *stripeNodes) asksOf(node did.DID) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.asks[node.String()]
}

// sendWrong makes the nodes holding the piece with the given digest in the
// given slots send its bytes flipped.
func (n *stripeNodes) sendWrong(digest []byte, slots ...int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.wrong[string(digest)] == nil {
		n.wrong[string(digest)] = map[int]bool{}
	}
	for _, slot := range slots {
		n.wrong[string(digest)][slot] = true
	}
}

// opensOf counts the opens of the piece with the given digest.
func (n *stripeNodes) opensOf(digest []byte) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.opens[string(digest)]
}

// answer makes the opens of the piece with the given digest fail with err.
func (n *stripeNodes) answer(digest []byte, err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.answers[string(digest)] = err
}

// lose makes the nodes serve no piece with the given digest.
func (n *stripeNodes) lose(digest []byte) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.lost[string(digest)] = true
}

func (n *stripeNodes) removedStripes() []cid.Cid {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]cid.Cid(nil), n.removed...)
}

// sent returns the stripes added so far, in order.
func (n *stripeNodes) sent() []*sentStripe {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]*sentStripe(nil), n.stripes...)
}

// envelope is the stripe chunk's stored bytes, as a reader gets them from
// the nodes: the data pieces dealt back in layout order, or any one copy.
func (st *sentStripe) envelope(t testing.TB) []byte {
	t.Helper()
	rs := st.scheme.ReedSolomon
	if rs == nil {
		return st.slots[0].data
	}
	layout, err := erasure.NewLayout(st.size, rs.K, rs.M, rs.CellSize)
	require.NoError(t, err, "layout")
	pieces := make([]io.Reader, rs.K)
	for slot := range pieces {
		pieces[slot] = bytes.NewReader(st.slots[slot].data)
	}
	r, err := layout.NewRangeReader(0, st.size, pieces)
	require.NoError(t, err, "range reader")
	data, err := io.ReadAll(r)
	require.NoError(t, err, "read the data pieces")
	return data
}

// anyK and anyM are the test region's Reed-Solomon setting.
const anyK, anyM = 3, 2

// newStripeBackend is a backend whose region codes with anyK data pieces and
// anyM parity pieces, and the nodes its stripes go to.
func newStripeBackend(t *testing.T, mods ...func(*Deps)) (*Backend, *testStore, *stripeNodes) {
	t.Helper()
	nodes := newStripeNodes()
	b, mem := newDeferredBackend(t, &parkingUploader{}, append([]func(*Deps){func(d *Deps) {
		d.Streaming, d.Stripes, d.Pieces = nodes, nodes, d.Registry.(*testStore)
		d.Reads = blockstore.NewLayered(d.Cache, d.Log, nodes)
		d.StripeK, d.StripeM = anyK, anyM
	}}, mods...)...)
	return b, mem, nodes
}

// decryptStripe decrypts a stripe chunk's envelope with the encryption
// parameters the bucket's space keeps under S.
func decryptStripe(t *testing.T, b *Backend, s cid.Cid, envelope []byte, n int) []byte {
	t.Helper()
	ctx := context.Background()
	st, err := b.reg.Get(ctx, "bk")
	require.NoError(t, err, "bucket")
	p, err := b.encParams.GetEncryptionParams(ctx, st.Space, s.Hash())
	require.NoError(t, err, "encryption parameters under S")
	cek, err := b.regionKeys.Unwrap(ctx,
		regionkey.BindingContext{Space: st.Space, Digest: s.Hash()},
		regionkey.WrappedKey{Version: regionkey.KeyVersion(p.RegionKeyVersion), Ciphertext: p.RegionWrappedCEK})
	require.NoError(t, err, "unwrap the CEK")
	desc := fee.BodyDescriptor{HeaderLen: p.HeaderLen, AAD: p.AAD}
	rr, err := fee.DecryptRangeWithCEK(bytes.NewReader(envelope), int64(len(envelope)), cek, 0, int64(n)-1, &desc)
	require.NoError(t, err, "decrypt")
	defer rr.Close()
	plain, err := io.ReadAll(rr)
	require.NoError(t, err, "read plaintext")
	return plain
}

// currentBody is the body of the bucket's current version of key.
func currentBody(t *testing.T, b *Backend, key string) msbucket.Body {
	t.Helper()
	rv, err := b.resolveVersion(context.Background(), "bk", key, "")
	require.NoError(t, err, "resolve %s", key)
	return rv.mf.Body
}

// codedBody is a body long enough to be coded.
func codedBody() []byte { return testBody(5 << 20) }

func TestPutObjectStoresTheBodyAsACodedStripeWhenTheRegionCodes(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	body := codedBody()

	putObjV(t, b, "any-key", body)

	sent := nodes.sent()
	require.Len(t, sent, 1, "stripes added")
	require.NotNil(t, sent[0].scheme.ReedSolomon, "scheme: %s", sent[0].scheme.Key())
	require.Equal(t, [2]uint64{anyK, anyM}, [2]uint64{sent[0].scheme.ReedSolomon.K, sent[0].scheme.ReedSolomon.M}, "k and m")
	require.Zero(t, nodes.blobAdds, "blobs added outside a stripe")

	stripes := currentBody(t, b, "any-key").Stripes
	require.NotNil(t, stripes, "the manifest lists no stripes")
	require.Len(t, stripes.Head, 1, "stripes listed")
	require.Zero(t, stripes.Head[0].Offset, "offset of the first stripe")
	require.Equal(t, body, decryptStripe(t, b, stripes.Head[0].Stripe, sent[0].envelope(t), len(body)), "the body read back from the stripe's data pieces")
}

func TestPutObjectCodesInCellsOfTheRegionsCellCap(t *testing.T) {
	for _, tc := range []struct {
		name     string
		cellCap  int64
		wantCell uint64
	}{
		{name: "the default cap when none is set", wantCell: erasure.DefaultCellCap},
		{name: "the set cap", cellCap: 64 << 10, wantCell: 64 << 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, _, nodes := newStripeBackend(t, func(d *Deps) { d.StripeCellCap = tc.cellCap })
			body := codedBody()

			putObjV(t, b, "any-key", body)

			sent := nodes.sent()
			require.Len(t, sent, 1, "stripes added")
			require.Equal(t, tc.wantCell, sent[0].scheme.ReedSolomon.CellSize, "cell size")
			stripes := currentBody(t, b, "any-key").Stripes
			require.Equal(t, body, decryptStripe(t, b, stripes.Head[0].Stripe, sent[0].envelope(t), len(body)), "the body read back from the stripe's data pieces")
		})
	}
}

// bucketSpace is the space of the test bucket.
func bucketSpace(t *testing.T, b *Backend) did.DID {
	t.Helper()
	st, err := b.reg.Get(context.Background(), "bk")
	require.NoError(t, err, "bucket")
	return st.Space
}

// digestsOf are the digests of the bytes each slot of a stripe was sent.
func (st *sentStripe) digests(t testing.TB) [][]byte {
	t.Helper()
	out := make([][]byte, len(st.slots))
	for slot, sl := range st.slots {
		sum := sha256.Sum256(sl.data)
		digest, err := multihash.Encode(sum[:], multihash.SHA2_256)
		require.NoError(t, err, "digest")
		out[slot] = digest
	}
	return out
}

func TestPutObjectWritesEachStripeRecordAsACatalogBlockUnderS(t *testing.T) {
	b, _, nodes := newStripeBackend(t)

	putObjV(t, b, "any-key", codedBody())

	s := currentBody(t, b, "any-key").Stripes.Head[0].Stripe
	var rec stripecmds.Record
	require.NoError(t, b.read.Get(context.Background(), bucketSpace(t, b), s, &rec), "the catalog block under S")
	require.NotNil(t, rec.ReedSolomon, "the record's scheme")
	require.Equal(t, nodes.sent()[0].digests(t), rec.ReedSolomon.Pieces, "the record's piece digests, in slot order")
}

func TestPutObjectRecordsWhereTheReceiptLocatesEachPiece(t *testing.T) {
	b, mem, nodes := newStripeBackend(t)

	putObjV(t, b, "any-key", codedBody())

	s := currentBody(t, b, "any-key").Stripes.Head[0].Stripe
	pieces, err := mem.StripePieces(context.Background(), bucketSpace(t, b), s.Hash())
	require.NoError(t, err, "stripe pieces")
	var want []registry.StripePiece
	for slot, digest := range nodes.sent()[0].digests(t) {
		want = append(want, registry.StripePiece{Slot: slot, Digest: digest, Provider: fmt.Sprintf("did:web:node-%d", slot), URL: fmt.Sprintf("https://node-%d.test/%x", slot, digest)})
	}
	require.Equal(t, want, pieces)
}

func TestPutObjectLeavesNoExpiryOnTheStripeItsClaimTakesOver(t *testing.T) {
	b, mem, _ := newStripeBackend(t)

	putObjV(t, b, "any-key", codedBody())

	s := currentBody(t, b, "any-key").Stripes.Head[0].Stripe
	expiries, err := mem.PendingExpiries(context.Background(), bucketSpace(t, b), s.Hash())
	require.NoError(t, err, "PendingExpiries")
	require.Empty(t, expiries, "expiries pending on the stripe once the commit lands")
}

func TestPutObjectStoresABodyUnder5MiBAsThreeCopies(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	body := testBody(5<<20 - 1)

	putObjV(t, b, "any-key", body)

	sent := nodes.sent()
	require.Len(t, sent, 1, "stripes added")
	require.NotNil(t, sent[0].scheme.Copies, "scheme: %s", sent[0].scheme.Key())
	require.EqualValues(t, 3, sent[0].scheme.Copies.Copies, "copies")
	require.Zero(t, nodes.blobAdds, "blobs added outside a stripe")
	s := currentBody(t, b, "any-key").Stripes.Head[0].Stripe
	for slot, sl := range sent[0].slots {
		require.Equal(t, body, decryptStripe(t, b, s, sl.data, len(body)), "the body read back from copy %d", slot)
	}
}

func TestPutObjectListsAStripeForEachChunkOfALongBody(t *testing.T) {
	// Blobs of at most 4 MiB make a stripe chunk of anyK data pieces at most
	// 9 MiB: 3 MiB to a piece, which leaves room for a 1 MiB cell.
	b, _, nodes := newStripeBackend(t, func(d *Deps) { d.MaxBlobSize = 4 << 20 })
	body := testBody(10 << 20)

	putObjV(t, b, "any-key", body)

	stripes := currentBody(t, b, "any-key").Stripes
	require.NotNil(t, stripes, "the manifest lists no stripes")
	sent := nodes.sent()
	require.Len(t, sent, 2, "stripes added")
	var offsets []int64
	var schemes []string
	var read []byte
	chunks := [][]byte{body[:9<<20], body[9<<20:]}
	for i, e := range stripes.Head {
		offsets = append(offsets, e.Offset)
		schemes = append(schemes, sent[i].scheme.Key())
		read = append(read, decryptStripe(t, b, e.Stripe, sent[i].envelope(t), len(chunks[i]))...)
	}
	require.Equal(t, []int64{0, 9 << 20}, offsets, "the stripes' offsets")
	require.Equal(t, []string{stripecmds.ReedSolomon(1, 1, 1).Key(), stripecmds.Copies(1).Key()}, schemes, "the chunks' schemes: the 1 MiB tail is under 5 MiB")
	require.Equal(t, body, read, "the body read back from its stripes")
}

func TestDeleteObjectRemovesTheStripesOfTheBodyItRetires(t *testing.T) {
	b, mem, nodes := newStripeBackend(t)
	putObjV(t, b, "any-key", codedBody())
	s := currentBody(t, b, "any-key").Stripes.Head[0].Stripe
	space := bucketSpace(t, b)

	deleteObj(t, b, "any-key")
	drainReleases(t, b)

	require.Equal(t, []cid.Cid{s}, nodes.removedStripes(), "stripes removed")
	_, err := mem.GetEncryptionParams(context.Background(), space, s.Hash())
	require.ErrorIs(t, err, registry.ErrNotFound, "the encryption parameters under S")
}

// commandCapturer captures, as a command's authority, the command's name.
type commandCapturer struct{ uploader.AuthorityCapturer }

func (commandCapturer) CaptureAuthority(_ context.Context, _ did.DID, cmd ucan.Command) ([]byte, error) {
	return []byte(cmd.String()), nil
}

func TestAWriteCapturesTheAuthorityToRemoveStripesForItsReleases(t *testing.T) {
	b, _, _ := newStripeBackend(t, func(d *Deps) { d.Capturer = commandCapturer{d.Capturer} })

	release := b.releaseAuthority(context.Background(), bucketSpace(t, b))

	require.Equal(t, "/stripe/remove", string(release.StripeProofs))
}

func TestPutObjectOfAStripeThatCannotBeStoredNow(t *testing.T) {
	bucket := "bk"
	for _, tc := range []struct {
		name string
		fail func(*stripeNodes)
	}{
		{"asks the client to retry when no node can take a piece", func(n *stripeNodes) {
			n.startErr = fmt.Errorf("start stripe: %w", uploader.ErrStripeNoCandidate)
		}},
		{"asks the client to retry when the upload service does not accept the stripe", func(n *stripeNodes) {
			n.concludeErr = fmt.Errorf("conclude stripe: %w", uploader.ErrStripeNotAccepted)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, _, nodes := newStripeBackend(t)
			tc.fail(nodes)
			body := codedBody()

			_, err := b.PutObject(context.Background(), s3response.PutObjectInput{Bucket: &bucket, Key: aws.String("any-key"), Body: bytes.NewReader(body), ContentLength: byteLen(body)})

			require.Equal(t, s3err.GetAPIError(s3err.ErrSlowDown), err)
			_, err = b.resolveVersion(context.Background(), "bk", "any-key", "")
			require.Equal(t, s3err.GetAPIError(s3err.ErrNoSuchKey), err, "the key after the failed write")
		})
	}
}

func TestPutObjectReportsARoutingPolicyThatCannotPlaceAStripe(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	nodes.startErr = fmt.Errorf("start stripe: %w", uploader.ErrStripeUnplaceable)
	bucket, body := "bk", codedBody()

	_, err := b.PutObject(context.Background(), s3response.PutObjectInput{Bucket: &bucket, Key: aws.String("any-key"), Body: bytes.NewReader(body), ContentLength: byteLen(body)})

	require.ErrorIs(t, err, uploader.ErrStripeUnplaceable)
	var apiErr s3err.APIError
	require.False(t, errors.As(err, &apiErr), "a configuration error is not an S3 error the client retries: %v", err)
}

func TestPutObjectStoresABodyAsReceivedInAStripeUnderABucketWithoutEncryption(t *testing.T) {
	b, mem, nodes := newStripeBackend(t)
	setNone(t, b)
	body := codedBody()

	putObjV(t, b, "any-key", body)

	sent := nodes.sent()
	require.Len(t, sent, 1, "stripes added")
	require.Equal(t, body, sent[0].envelope(t), "the bytes the data pieces hold")
	s := currentBody(t, b, "any-key").Stripes.Head[0].Stripe
	_, err := mem.GetEncryptionParams(context.Background(), bucketSpace(t, b), s.Hash())
	require.ErrorIs(t, err, registry.ErrNotFound, "encryption parameters of a body stored as received")
}

// failingPiece sends pieces to nodes, except that the PUT of one slot of
// every stripe fails with err once it has accepted after bytes. It counts the
// PUTs that returned, so a test sees every piece's goroutine finish.
type failingPiece struct {
	*stripeNodes
	slot  int
	after int64
	err   error

	mu       sync.Mutex
	returned int
}

func (f *failingPiece) PutBlob(ctx context.Context, blob uploader.StreamedBlob, body io.Reader) error {
	defer func() {
		f.mu.Lock()
		f.returned++
		f.mu.Unlock()
	}()
	f.stripeNodes.mu.Lock()
	sl := f.stripeNodes.slots[blob.AddTask]
	f.stripeNodes.mu.Unlock()
	if sl == nil || sl != sl.stripe.slots[f.slot] {
		return f.stripeNodes.PutBlob(ctx, blob, body)
	}
	if _, err := io.CopyN(io.Discard, body, f.after); err != nil {
		return err
	}
	return f.err
}

func (f *failingPiece) putsReturned() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.returned
}

func TestPutObjectFailsWithoutCommittingWhenAPiecePutFails(t *testing.T) {
	for _, tc := range []struct {
		name  string
		body  []byte
		after int64
	}{
		{"coded stripe, piece fails at once", codedBody(), 0},
		{"coded stripe, piece fails after accepting bytes", codedBody(), 1000},
		{"copies stripe, piece fails at once", testBody(64 << 10), 0},
		{"copies stripe, piece fails after accepting bytes", testBody(64 << 10), 1000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pieceErr := errors.New("any piece failure")
			var puts *failingPiece
			b, _, nodes := newStripeBackend(t, func(d *Deps) {
				puts = &failingPiece{stripeNodes: d.Stripes.(*stripeNodes), slot: 1, after: tc.after, err: pieceErr}
				d.Streaming = puts
			})
			bucket := "bk"

			done := make(chan error, 1)
			go func() {
				_, err := b.PutObject(context.Background(), s3response.PutObjectInput{Bucket: &bucket, Key: aws.String("any-key"), Body: bytes.NewReader(tc.body), ContentLength: byteLen(tc.body)})
				done <- err
			}()
			var err error
			select {
			case err = <-done:
			case <-time.After(10 * time.Second):
				require.FailNow(t, "PutObject hangs after a piece's PUT failed")
			}

			require.ErrorIs(t, err, pieceErr)
			sent := nodes.sent()
			require.Len(t, sent, 1, "stripes added")
			require.Equal(t, len(sent[0].slots), puts.putsReturned(), "piece PUTs that returned")
			_, err = b.HeadObject(context.Background(), &s3.HeadObjectInput{Bucket: &bucket, Key: aws.String("any-key")})
			require.Equal(t, s3err.GetAPIError(s3err.ErrNoSuchKey), err, "the key after the failed write")
		})
	}
}

// putStripeThenStopCoding writes any-key as a stripe, then turns coding off
// on the backend, and returns the stripe's S.
func putStripeThenStopCoding(t *testing.T, b *Backend) cid.Cid {
	t.Helper()
	putObjV(t, b, "any-key", codedBody())
	s := currentBody(t, b, "any-key").Stripes.Head[0].Stripe
	b.stripeK, b.stripeM = 0, 0
	return s
}

func TestDeleteObjectRemovesAStripeWrittenBeforeTheRegionStoppedCoding(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	s := putStripeThenStopCoding(t, b)

	deleteObj(t, b, "any-key")
	drainReleases(t, b)

	require.Equal(t, []cid.Cid{s}, nodes.removedStripes(), "stripes removed")
}

func TestPutObjectRemovesTheStripeItOverwritesWithABlobAfterTheRegionStoppedCoding(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	s := putStripeThenStopCoding(t, b)

	putObjV(t, b, "any-key", testBody(64<<10))
	drainReleases(t, b)

	require.Nil(t, currentBody(t, b, "any-key").Stripes, "the new body's stripes")
	require.Equal(t, []cid.Cid{s}, nodes.removedStripes(), "stripes removed")
}
