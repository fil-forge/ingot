package forgeclient

import (
	"bytes"
	"context"
	"io"
	"iter"
	"net/http"
	"net/http/httptest"
	"runtime/debug"
	"sync"
	"testing"
	"time"

	"github.com/fil-forge/libforge/commands"
	assertcmds "github.com/fil-forge/libforge/commands/assert"
	blobcmds "github.com/fil-forge/libforge/commands/blob"
	httpcmds "github.com/fil-forge/libforge/commands/http"
	stripecmds "github.com/fil-forge/libforge/commands/stripe"
	ucancmds "github.com/fil-forge/libforge/commands/ucan"
	"github.com/fil-forge/libforge/erasure"
	receipt_client "github.com/fil-forge/libforge/receipt"
	"github.com/fil-forge/ucantone/binding"
	"github.com/fil-forge/ucantone/client"
	"github.com/fil-forge/ucantone/did"
	ucanerrors "github.com/fil-forge/ucantone/errors"
	"github.com/fil-forge/ucantone/execution"
	"github.com/fil-forge/ucantone/ipld/datamodel"
	"github.com/fil-forge/ucantone/server"
	"github.com/fil-forge/ucantone/ucan"
	"github.com/fil-forge/ucantone/ucan/container"
	"github.com/fil-forge/ucantone/ucan/delegation"
	"github.com/fil-forge/ucantone/ucan/invocation"
	"github.com/fil-forge/ucantone/ucan/promise"
	"github.com/fil-forge/ucantone/ucan/receipt"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stripeSprue answers the stripe commands as the upload service does. A
// /stripe/add allocates a slot for each piece and promises one /stripe/accept
// task. The task runs when the last of the stripe's puts is concluded: it
// builds the stripe record from the digests the put receipts report and
// answers with S and one location commitment for each piece.
type stripeSprue struct {
	service ucan.Issuer
	node    ucan.Issuer

	mu sync.Mutex
	// pending are the stripes added and not yet accepted, by accept task.
	pending map[cid.Cid]*pendingStripe
	// acceptOf maps a put task to its stripe's accept task and its slot.
	acceptOf map[cid.Cid]stripeSlot
	// answers holds what each finished accept task answered with, which is
	// what the receipt endpoint serves.
	answers map[cid.Cid]ucan.Container
	// concludes counts the receipts each /ucan/conclude delivered.
	concludes []int
	// removed are the stripes /stripe/remove was invoked for.
	removed []cid.Cid
	// removeExpirations are the expirations of those /stripe/remove
	// invocations.
	removeExpirations []*ucan.UnixTimestamp
	// accepted are the stripes the accept tasks accepted, named by the
	// records built from what was sent.
	accepted []cid.Cid

	// addFailure, when set, is the failure every /stripe/add answers with.
	addFailure string
	// acceptFailure, when set, is the failure every /stripe/accept task ends
	// with, in place of accepting the stripe.
	acceptFailure string
	// withholdReceipt keeps the accept task's receipt out of the conclude
	// response, as when the conclude that delivers the last put is not the
	// one the client reads; the receipt endpoint serves it.
	withholdReceipt bool
	// dropLocationOf, when not negative, is the slot whose location
	// commitment is left out of the answer.
	dropLocationOf int
	// answerStripe, when defined, is the S every accepted stripe is answered
	// with, in place of the one its record gives.
	answerStripe cid.Cid
}

type pendingStripe struct {
	space   did.DID
	scheme  stripecmds.Scheme
	size    uint64
	digests []multihash.Multihash
}

type stripeSlot struct {
	accept cid.Cid
	slot   int
}

// pieceSizes are the piece lengths of a stripe of size bytes, in slot order.
func pieceSizes(t *testing.T, scheme stripecmds.Scheme, size uint64) []uint64 {
	t.Helper()
	if c := scheme.Copies; c != nil {
		sizes := make([]uint64, c.Copies)
		for i := range sizes {
			sizes[i] = size
		}
		return sizes
	}
	rs := scheme.ReedSolomon
	layout, err := erasure.NewLayout(size, rs.K, rs.M, rs.CellSize)
	require.NoError(t, err)
	sizes := make([]uint64, layout.Slots())
	for i := range sizes {
		sizes[i] = layout.PieceSize(i)
	}
	return sizes
}

func (f *stripeSprue) add(t *testing.T) binding.HandlerFunc[*stripecmds.AddArguments, *stripecmds.AddOK] {
	return func(req *binding.Request[*stripecmds.AddArguments], res *binding.Response[*stripecmds.AddOK]) error {
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.addFailure != "" {
			return res.SetFailure(ucanerrors.New(f.addFailure, "the add was refused"))
		}
		args := req.Task().Arguments()
		space := req.Invocation().Subject()
		cause := req.Task().Link()
		// Every put of a stripe is signed by one key, derived from the
		// /stripe/add task link.
		putKey := deriveBlobSigner(t, cause.Hash())

		var invs []ucan.Invocation
		var rcpts []ucan.Receipt
		var puts, accepts []promise.AwaitOK
		sizes := pieceSizes(t, args.Scheme, args.Size)
		for _, size := range sizes {
			blob := blobcmds.SpecFromDigestCode(args.DigestCode, size)
			allocInv, err := blobcmds.Allocate.Invoke(f.service, f.node.DID(),
				&blobcmds.AllocateArguments{Space: space, Blob: blob, Cause: cause},
				invocation.WithAudience(f.node.DID()))
			if err != nil {
				return err
			}
			allocRcpt, err := receipt.IssueOK(f.node, allocInv.Task().Link(), &blobcmds.AllocateOK{
				Size: size,
				Address: &blobcmds.BlobAddress{
					URL:     commands.CborURL(*mustURL(t, "http://node.example/slot/"+allocInv.Task().Link().String())),
					Headers: map[string]string{},
				},
			})
			if err != nil {
				return err
			}
			putInv, err := httpcmds.Put.Invoke(putKey, putKey.DID(),
				&httpcmds.PutArguments{Body: blob, Destination: promise.AwaitOK{Task: allocInv.Task().Link()}},
				invocation.WithAudience(putKey.DID()),
				invocation.WithMetadata(datamodel.Map{
					"keys": datamodel.Map{
						"id":   putKey.DID().String(),
						"keys": datamodel.Map{putKey.DID().String(): putKey.Bytes()},
					},
				}))
			if err != nil {
				return err
			}
			slotAccInv, err := blobcmds.Accept.Invoke(f.service, f.node.DID(),
				&blobcmds.AcceptArguments{Space: space, Blob: blob, Put: promise.AwaitOK{Task: putInv.Task().Link()}},
				invocation.WithAudience(f.node.DID()), invocation.WithNoNonce())
			if err != nil {
				return err
			}
			invs = append(invs, allocInv, putInv, slotAccInv)
			rcpts = append(rcpts, allocRcpt)
			puts = append(puts, promise.AwaitOK{Task: putInv.Task().Link()})
			accepts = append(accepts, promise.AwaitOK{Task: slotAccInv.Task().Link()})
		}
		accInv, err := stripecmds.Accept.Invoke(f.service, f.service.DID(),
			&stripecmds.AcceptArguments{Space: space, Accept: accepts},
			invocation.WithAudience(f.service.DID()), invocation.WithNoNonce())
		if err != nil {
			return err
		}
		accept := accInv.Task().Link()
		f.pending[accept] = &pendingStripe{space: space, scheme: args.Scheme, size: args.Size, digests: make([]multihash.Multihash, len(sizes))}
		for slot, put := range puts {
			f.acceptOf[put.Task] = stripeSlot{accept: accept, slot: slot}
		}
		if err := res.SetMetadata(container.New(
			container.WithInvocations(append(invs, accInv)...),
			container.WithReceipts(rcpts...),
		)); err != nil {
			return err
		}
		return res.SetSuccess(&stripecmds.AddOK{Site: promise.AwaitOK{Task: accept}})
	}
}

// conclude records each put delivered, and runs the accept task of every
// stripe whose last put this is.
func (f *stripeSprue) conclude(req *binding.Request[*ucancmds.ConcludeArguments], res *binding.Response[*ucancmds.ConcludeOK]) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delivered := req.Task().Arguments().Receipts
	f.concludes = append(f.concludes, len(delivered))
	byLink := map[cid.Cid]ucan.Receipt{}
	for _, rcpt := range req.Metadata().Receipts() {
		byLink[rcpt.Link()] = rcpt
	}

	var invs []ucan.Invocation
	var rcpts []ucan.Receipt
	for _, link := range delivered {
		putRcpt, ok := byLink[link]
		if !ok {
			return res.SetFailure(ucancmds.ErrConclusionReceiptNotFound)
		}
		at, ok := f.acceptOf[putRcpt.Ran()]
		if !ok {
			return res.SetFailure(ucancmds.ErrConclusionReceiptNotFound)
		}
		st := f.pending[at.accept]
		if st == nil {
			continue // the stripe's task has run
		}
		o, _ := putRcpt.Out().Unpack()
		var putOK httpcmds.PutOK
		if err := putOK.UnmarshalCBOR(bytes.NewReader(o)); err != nil {
			return err
		}
		st.digests[at.slot] = putOK.Blob.Digest
		if !allSet(st.digests) {
			continue
		}
		delete(f.pending, at.accept)
		answer, err := f.accept(at.accept, st)
		if err != nil {
			return err
		}
		f.answers[at.accept] = answer
		if !f.withholdReceipt {
			invs = append(invs, answer.Invocations()...)
			rcpts = append(rcpts, answer.Receipts()...)
		}
	}
	if err := res.SetMetadata(container.New(
		container.WithInvocations(invs...),
		container.WithReceipts(rcpts...),
	)); err != nil {
		return err
	}
	return res.SetSuccess(&ucancmds.ConcludeOK{})
}

// accept runs a stripe's accept task: its receipt, and on success the
// location commitment of each piece.
func (f *stripeSprue) accept(task cid.Cid, st *pendingStripe) (ucan.Container, error) {
	if f.acceptFailure != "" {
		rcpt, err := receipt.IssueErr(f.service, task, datamodel.Map{"name": f.acceptFailure, "message": "the stripe was not accepted"})
		if err != nil {
			return nil, err
		}
		return container.New(container.WithReceipts(rcpt)), nil
	}
	rec, err := stripecmds.RecordFor(st.scheme, st.size, st.digests)
	if err != nil {
		return nil, err
	}
	s, err := rec.Link()
	if err != nil {
		return nil, err
	}
	f.accepted = append(f.accepted, s)
	if f.answerStripe.Defined() {
		s = f.answerStripe
	}
	var claims []ucan.Invocation
	var sites []cid.Cid
	for slot, digest := range st.digests {
		claim, err := assertcmds.Location.Invoke(f.node, f.node.DID(),
			&assertcmds.LocationArguments{Space: st.space, Content: digest})
		if err != nil {
			return nil, err
		}
		sites = append(sites, claim.Link())
		if slot != f.dropLocationOf {
			claims = append(claims, claim)
		}
	}
	rcpt, err := receipt.IssueOK(f.service, task, &stripecmds.AcceptOK{Stripe: s, Site: sites})
	if err != nil {
		return nil, err
	}
	return container.New(container.WithInvocations(claims...), container.WithReceipts(rcpt)), nil
}

func (f *stripeSprue) remove(req *binding.Request[*stripecmds.RemoveArguments], res *binding.Response[*stripecmds.RemoveOK]) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.removed = append(f.removed, req.Task().Arguments().Stripe)
	f.removeExpirations = append(f.removeExpirations, req.Invocation().Expiration())
	return res.SetSuccess(&stripecmds.RemoveOK{})
}

// FindByTask is the fixture's receipt store: what a finished accept task
// answered with.
func (f *stripeSprue) FindByTask(_ context.Context, task cid.Cid) iter.Seq2[ucan.Container, error] {
	return func(yield func(ucan.Container, error) bool) {
		f.mu.Lock()
		answer, ok := f.answers[task]
		f.mu.Unlock()
		if ok {
			yield(answer, nil)
		}
	}
}

func allSet(digests []multihash.Multihash) bool {
	for _, d := range digests {
		if d == nil {
			return false
		}
	}
	return true
}

// handlerTransport serves a client's requests from a handler in process.
type handlerTransport struct{ handler http.Handler }

func (h handlerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	h.handler.ServeHTTP(rec, r)
	return rec.Result(), nil
}

// stripeFixture stands up a client pointed at a fake upload service, holding
// the delegations a space gives it for the stripe commands.
func stripeFixture(t *testing.T) (*Client, *stripeSprue, did.DID) {
	t.Helper()
	fake := &stripeSprue{
		service:        randomIssuer(t),
		node:           randomIssuer(t),
		pending:        map[cid.Cid]*pendingStripe{},
		acceptOf:       map[cid.Cid]stripeSlot{},
		answers:        map[cid.Cid]ucan.Container{},
		dropLocationOf: -1,
	}
	srv := server.NewHTTP(fake.service, server.WithPanicLogger(func(_ execution.Request, value any) {
		assert.Fail(t, "fake upload service panicked", "%v\n%s", value, debug.Stack())
	}))
	srv.Handle(stripecmds.Add.Command, stripecmds.Add.Handler(fake.add(t)))
	srv.Handle(ucancmds.Conclude.Command, ucancmds.Conclude.Handler(fake.conclude))
	srv.Handle(stripecmds.Remove.Command, stripecmds.Remove.Handler(fake.remove))

	agent := randomIssuer(t)
	serviceURL := mustURL(t, "http://upload.example")
	c, err := New(agent, fake.service.DID(), *serviceURL,
		WithUCANClientOptions(client.WithHTTPClient(&http.Client{Transport: srv})),
		WithReceiptsClient(receipt_client.NewClient(serviceURL.JoinPath("/receipt/"),
			receipt_client.WithHTTPClient(&http.Client{Transport: handlerTransport{receipt_client.NewHandler(fake)}}))))
	require.NoError(t, err)

	space := randomIssuer(t)
	for _, cmd := range []ucan.Command{stripecmds.Add.Command, stripecmds.Remove.Command} {
		dlg, err := delegation.Delegate(space, agent.DID(), space.DID(), cmd)
		require.NoError(t, err)
		require.NoError(t, c.AddProofs(t.Context(), dlg))
	}
	return c, fake, space.DID()
}

// anyRS is a Reed-Solomon scheme of three data pieces and one parity piece.
var anyRS = stripecmds.ReedSolomon(3, 1, 1024)

func TestStripeAddReturnsAStreamingAddForEachSlotInSlotOrder(t *testing.T) {
	c, _, space := stripeFixture(t)
	// Not a whole number of rows, so every data piece has a length of its own
	// and the order of the slots shows.
	const size = 5000

	adds, err := c.StripeAdd(t.Context(), space, anyRS, size)
	require.NoError(t, err)

	var sizes []uint64
	for _, add := range adds {
		sizes = append(sizes, add.Size)
		require.Equal(t, adds[0].AddTask, add.AddTask, "every slot names the one /stripe/add task")
		require.Equal(t, adds[0].AcceptTask, add.AcceptTask, "every slot names the one /stripe/accept task")
		require.NotEmpty(t, add.PutInvocation)
	}
	require.Equal(t, pieceSizes(t, anyRS, size), sizes)
}

// addStripe adds a stripe of anyRS and returns its pieces as they stand once
// sent: parked under the digests hashed on the way, with S, the link of the
// record those digests give.
func addStripe(t *testing.T, c *Client, space did.DID) ([]AddedBlob, cid.Cid) {
	t.Helper()
	const size = 5000
	adds, err := c.StripeAdd(t.Context(), space, anyRS, size)
	require.NoError(t, err)
	pieces := make([]AddedBlob, len(adds))
	digests := make([]multihash.Multihash, len(adds))
	for slot, add := range adds {
		digests[slot] = randomDigest(t)
		pieces[slot] = add.Parked(digests[slot])
	}
	rec, err := stripecmds.RecordFor(anyRS, size, digests)
	require.NoError(t, err)
	s, err := rec.Link()
	require.NoError(t, err)
	return pieces, s
}

// locatedDigests are the digests a stripe's location commitments name, in
// slot order.
func locatedDigests(t *testing.T, locations []ucan.Invocation) []multihash.Multihash {
	t.Helper()
	var out []multihash.Multihash
	for _, loc := range locations {
		require.Equal(t, assertcmds.Location.Command, loc.Command())
		var args assertcmds.LocationArguments
		require.NoError(t, args.UnmarshalCBOR(bytes.NewReader(loc.ArgumentsBytes())))
		out = append(out, args.Content)
	}
	return out
}

func pieceDigests(pieces []AddedBlob) []multihash.Multihash {
	var out []multihash.Multihash
	for _, p := range pieces {
		out = append(out, p.Digest)
	}
	return out
}

func TestStripeConcludeDeliversEveryPutInOneConcludeAndReturnsTheAcceptedStripe(t *testing.T) {
	c, fake, space := stripeFixture(t)
	pieces, s := addStripe(t, c, space)

	accepted, err := c.StripeConclude(t.Context(), pieces)
	require.NoError(t, err)

	require.Equal(t, []int{len(pieces)}, fake.concludes)
	require.Equal(t, s, accepted.Stripe)
	require.Equal(t, pieceDigests(pieces), locatedDigests(t, accepted.Locations))
}

func TestStripeConcludeFetchesTheReceiptByTaskWhenTheConcludeResponseLacksIt(t *testing.T) {
	c, fake, space := stripeFixture(t)
	fake.withholdReceipt = true
	pieces, s := addStripe(t, c, space)

	accepted, err := c.StripeConclude(t.Context(), pieces)
	require.NoError(t, err)

	require.Equal(t, s, accepted.Stripe)
	require.Equal(t, pieceDigests(pieces), locatedDigests(t, accepted.Locations))
}

func TestStripeConcludeFailsWithTheNamedFailureOfAStripeTheUploadServiceDidNotAccept(t *testing.T) {
	for _, name := range []string{
		stripecmds.PutFailedErrorName,
		stripecmds.DigestMismatchErrorName,
		stripecmds.PieceNotAcceptedErrorName,
		stripecmds.StripeExpiredErrorName,
	} {
		t.Run(name, func(t *testing.T) {
			c, fake, space := stripeFixture(t)
			fake.acceptFailure = name
			pieces, _ := addStripe(t, c, space)

			_, err := c.StripeConclude(t.Context(), pieces)

			require.ErrorIs(t, err, ErrStripeNotAccepted)
			var named ucanerrors.Named
			require.True(t, ucanerrors.As(err, &named), "%v", err)
			require.Equal(t, name, named.Name())
		})
	}
}

func TestStripeConcludeFailsWhenTheReceiptCarriesNoLocationCommitmentForAPiece(t *testing.T) {
	c, fake, space := stripeFixture(t)
	fake.dropLocationOf = 1
	pieces, _ := addStripe(t, c, space)

	_, err := c.StripeConclude(t.Context(), pieces)

	require.ErrorContains(t, err, "missing the location commitment of slot 1")
}

func TestStripeRemoveInvokesStripeRemoveForTheStripe(t *testing.T) {
	c, fake, space := stripeFixture(t)
	s := randomCID(t)

	require.NoError(t, c.StripeRemove(t.Context(), space, s))

	require.Equal(t, []cid.Cid{s}, fake.removed)
}

func TestStripeRemoveStaysValidForTheReleasesTheUploadServiceQueues(t *testing.T) {
	c, fake, space := stripeFixture(t)
	sent := ucan.Now()

	require.NoError(t, c.StripeRemove(t.Context(), space, randomCID(t)))

	// The upload service shows the invocation to each piece's node when the
	// node's release runs, which can be long after the removal was answered.
	require.Len(t, fake.removeExpirations, 1)
	require.NotNil(t, fake.removeExpirations[0])
	require.GreaterOrEqual(t, *fake.removeExpirations[0], sent+ucan.UnixTimestamp(StripeRemoveValidity.Seconds()))
}

func TestStripeAddReportsARefusalThatOnlyAConfigurationChangeCures(t *testing.T) {
	for _, name := range []string{
		stripecmds.NoRoutingPolicyErrorName,
		stripecmds.InsufficientFailureDomainsErrorName,
	} {
		t.Run(name, func(t *testing.T) {
			c, fake, space := stripeFixture(t)
			fake.addFailure = name

			_, err := c.StripeAdd(t.Context(), space, anyRS, 5000)

			require.Error(t, err)
			require.True(t, IsStripeUnplaceable(err), "%v", err)
		})
	}
}

func TestStripeAddReportsNodesThatCannotTakeAPieceNowAsUnavailableNotUnplaceable(t *testing.T) {
	c, fake, space := stripeFixture(t)
	fake.addFailure = "CandidateUnavailable" // every candidate node is down for now

	_, err := c.StripeAdd(t.Context(), space, anyRS, 5000)

	require.Error(t, err)
	require.False(t, IsStripeUnplaceable(err), "%v", err)
	require.True(t, IsStripeCandidateUnavailable(err), "%v", err)
}

// putRecorder is a storage node's upload endpoint: it records the body of each
// PUT it is sent, by URL.
type putRecorder struct {
	mu     sync.Mutex
	bodies map[string][]byte
}

func (p *putRecorder) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.bodies[r.URL.String()] = body
}

func (p *putRecorder) client() *http.Client {
	return &http.Client{Transport: handlerTransport{p}}
}

// sumOf is the SHA2-256 digest of data.
func sumOf(t *testing.T, data []byte) multihash.Multihash {
	t.Helper()
	d, err := multihash.Sum(data, multihash.SHA2_256, -1)
	require.NoError(t, err)
	return d
}

func TestStoreCopiesPutsTheWholeDataToEachOfThreeSlotsAndConcludesThemTogether(t *testing.T) {
	c, fake, space := stripeFixture(t)
	nodes := &putRecorder{bodies: map[string][]byte{}}
	data := []byte("any catalog segment")
	digest := sumOf(t, data)

	accepted, err := c.StoreCopies(t.Context(), space, bytes.NewReader(data), digest, uint64(len(data)), 3, WithPutClient(nodes.client()))
	require.NoError(t, err)

	rec, err := stripecmds.RecordFor(stripecmds.Copies(3), uint64(len(data)), []multihash.Multihash{digest, digest, digest})
	require.NoError(t, err)
	s, err := rec.Link()
	require.NoError(t, err)
	require.Equal(t, s, accepted.Stripe)
	require.Equal(t, []multihash.Multihash{digest, digest, digest}, locatedDigests(t, accepted.Locations))
	require.Equal(t, []int{3}, fake.concludes)
	var sent [][]byte
	for _, body := range nodes.bodies {
		sent = append(sent, body)
	}
	require.Equal(t, [][]byte{data, data, data}, sent)
}

func TestStoreCopiesFailsWhenTheUploadServiceAcceptsAStripeOtherThanTheOneSent(t *testing.T) {
	c, fake, space := stripeFixture(t)
	fake.answerStripe = randomCID(t)
	nodes := &putRecorder{bodies: map[string][]byte{}}
	data := []byte("any catalog segment")

	_, err := c.StoreCopies(t.Context(), space, bytes.NewReader(data), sumOf(t, data), uint64(len(data)), 3, WithPutClient(nodes.client()))

	require.ErrorContains(t, err, "accepted stripe "+fake.answerStripe.String())
}

// heldPuts is a storage node that answers no PUT until want of them are
// waiting on it together, and fails one that has waited too long.
type heldPuts struct {
	want int

	mu      sync.Mutex
	waiting int
	all     chan struct{}
}

func (h *heldPuts) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	if h.waiting++; h.waiting == h.want {
		close(h.all)
	}
	h.mu.Unlock()
	select {
	case <-h.all:
	case <-time.After(5 * time.Second):
		http.Error(w, "the other copies' PUTs never arrived", http.StatusGatewayTimeout)
	}
}

func TestStoreCopiesHasThePutsOfAllCopiesInFlightTogether(t *testing.T) {
	c, _, space := stripeFixture(t)
	nodes := &heldPuts{want: 3, all: make(chan struct{})}
	data := []byte("any catalog segment")

	_, err := c.StoreCopies(t.Context(), space, bytes.NewReader(data), sumOf(t, data), uint64(len(data)), 3,
		WithPutClient(&http.Client{Transport: handlerTransport{nodes}}))

	require.NoError(t, err)
}
