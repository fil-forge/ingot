package forgeclient

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	assertcmds "github.com/fil-forge/libforge/commands/assert"
	blobcmds "github.com/fil-forge/libforge/commands/blob"
	stripecmds "github.com/fil-forge/libforge/commands/stripe"
	receipt_client "github.com/fil-forge/libforge/receipt"
	ucanlib "github.com/fil-forge/libforge/ucan"
	"github.com/fil-forge/ucantone/did"
	ucanerrors "github.com/fil-forge/ucantone/errors"
	edm "github.com/fil-forge/ucantone/errors/datamodel"
	"github.com/fil-forge/ucantone/execution"
	"github.com/fil-forge/ucantone/ucan"
	"github.com/fil-forge/ucantone/ucan/invocation"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
)

// StripeAdd invokes /stripe/add for a stripe that stores size bytes with
// scheme, and returns one streaming add for each slot, in slot order. The
// pieces are hashed with SHA2-256 as they are sent, so no slot names a
// digest. Each add's AddTask is the /stripe/add task link and its AcceptTask
// the one /stripe/accept task the add promises for the whole stripe: the
// upload service accepts no piece until every put is concluded
// ([Client.StripeConclude]). The invocation carries the random nonce Invoke
// gives it, which the upload service requires.
//
// The issuer needs a /stripe/add delegation proof over space. An add the
// upload service refuses because the space's routing policy cannot place the
// scheme fails with an error [IsStripeUnplaceable] reports.
func (c *Client) StripeAdd(ctx context.Context, space did.DID, scheme stripecmds.Scheme, size uint64, options ...BlobAddOption) ([]StreamingAdd, error) {
	cfg := NewBlobAddConfig(options...)
	proofStore := ucanlib.ProofStore(c.tokenStore)
	if cfg.ProofStore != nil {
		proofStore = cfg.ProofStore
	}
	proofs, proofLinks, err := proofStore.ProofChain(ctx, c.signer.DID(), stripecmds.Add.Command, space)
	if err != nil {
		return nil, fmt.Errorf("building proof chain: %w", err)
	}
	inv, err := stripecmds.Add.Invoke(
		c.signer, space,
		&stripecmds.AddArguments{Scheme: scheme, Size: size, DigestCode: multihash.SHA2_256},
		invocation.WithAudience(c.serviceID),
		invocation.WithProofs(proofLinks...),
	)
	if err != nil {
		return nil, fmt.Errorf("generating invocation: %w", err)
	}
	addOK, _, meta, err := Execute[*stripecmds.AddOK](ctx, c.ucanClient, inv, execution.WithDelegations(proofs...))
	if err != nil {
		return nil, fmt.Errorf("executing stripe add: %w", err)
	}

	// The accept task's arguments name each slot's /blob/accept, in slot
	// order, and each of those names the slot's put.
	accInv, err := findInvocation(addOK.Site.Task, meta.Invocations())
	if err != nil {
		return nil, fmt.Errorf("finding /stripe/accept invocation: %w", err)
	}
	var accArgs stripecmds.AcceptArguments
	if err := accArgs.UnmarshalCBOR(bytes.NewReader(accInv.ArgumentsBytes())); err != nil {
		return nil, fmt.Errorf("unmarshaling /stripe/accept arguments: %w", err)
	}
	adds := make([]StreamingAdd, len(accArgs.Accept))
	for slot, slotAccept := range accArgs.Accept {
		slotAccInv, err := findInvocation(slotAccept.Task, meta.Invocations())
		if err != nil {
			return nil, fmt.Errorf("slot %d: finding /blob/accept invocation: %w", slot, err)
		}
		var blobAccept blobcmds.AcceptArguments
		if err := blobAccept.UnmarshalCBOR(bytes.NewReader(slotAccInv.ArgumentsBytes())); err != nil {
			return nil, fmt.Errorf("slot %d: unmarshaling /blob/accept arguments: %w", slot, err)
		}
		added, err := readPut(blobAccept.Put.Task, meta)
		if err != nil {
			return nil, fmt.Errorf("slot %d: %w", slot, err)
		}
		// A slot is allocated by digest code, so its node always hands back
		// an address.
		if added.allocOK.Address == nil {
			return nil, fmt.Errorf("slot %d: allocation returned no upload address", slot)
		}
		adds[slot] = StreamingAdd{
			Size:          added.putArgs.Body.Size(),
			AddTask:       inv.Task().Link(),
			AcceptTask:    addOK.Site.Task,
			PutInvocation: added.putInv.Bytes(),
			address:       *added.allocOK.Address,
		}
	}
	return adds, nil
}

// AcceptedStripe is what a successful /stripe/accept receipt reports: S, the
// link of the stripe's record, and the /assert/location commitment of each
// piece, in slot order.
type AcceptedStripe struct {
	Stripe    cid.Cid
	Locations []ucan.Invocation
}

// ErrStripeNotAccepted is wrapped by the failure of a /stripe/accept task: the
// upload service has accepted none of the stripe's pieces and the space does
// not hold the stripe. The failure's name says why. Concluding the same puts
// again gets the same answer, so the stripe has to be added afresh.
var ErrStripeNotAccepted = errors.New("the upload service did not accept the stripe")

// StripeConclude delivers the /http/put receipts of all of a stripe's pieces
// in one /ucan/conclude, which makes the upload service run the stripe's
// /stripe/accept task, and returns what the task's receipt reports. pieces
// are the stripe's slots in order, each parked under the digest hashed as it
// was sent ([StreamingAdd.Parked]).
//
// The space holds the stripe only when this returns without error. The
// caller computes S from the digests it hashed and checks it against the one
// returned. When the space already holds S, the upload service accepts none
// of the new pieces, and the locations are those of the pieces it holds,
// which may be on other nodes than the ones the pieces were sent to.
func (c *Client) StripeConclude(ctx context.Context, pieces []AddedBlob) (AcceptedStripe, error) {
	if len(pieces) == 0 {
		return AcceptedStripe{}, fmt.Errorf("a stripe has at least one piece")
	}
	idx := make([]int, len(pieces))
	for i := range idx {
		idx[i] = i
	}
	meta, err := c.concludePuts(ctx, pieces, idx)
	if err != nil {
		return AcceptedStripe{}, err
	}
	acceptTask := pieces[0].AcceptTask
	index := indexAccepts(meta)
	rcpt, ok := index.rcptsByRan[acceptTask]
	if !ok {
		var accMeta ucan.Container
		rcpt, accMeta, err = c.receiptsClient.Poll(ctx, acceptTask, receipt_client.WithRetries(5))
		if err != nil {
			return AcceptedStripe{}, fmt.Errorf("polling /stripe/accept receipt: %w", err)
		}
		index = indexAccepts(accMeta)
	}
	o, x := rcpt.Out().Unpack()
	if rcpt.Out().IsErr() {
		var model edm.ErrorModel
		if err := model.UnmarshalCBOR(bytes.NewReader(x)); err != nil {
			return AcceptedStripe{}, fmt.Errorf("%w: unreadable failure in /stripe/accept receipt: %w", ErrStripeNotAccepted, err)
		}
		return AcceptedStripe{}, fmt.Errorf("%w: %w", ErrStripeNotAccepted, model)
	}
	var accOK stripecmds.AcceptOK
	if err := accOK.UnmarshalCBOR(bytes.NewReader(o)); err != nil {
		return AcceptedStripe{}, fmt.Errorf("unmarshaling /stripe/accept receipt output: %w", err)
	}
	if len(accOK.Site) != len(pieces) {
		return AcceptedStripe{}, fmt.Errorf("/stripe/accept receipt locates %d pieces of a stripe of %d", len(accOK.Site), len(pieces))
	}
	locations := make([]ucan.Invocation, len(accOK.Site))
	for slot, site := range accOK.Site {
		inv, ok := index.invsByLink[site]
		if !ok {
			return AcceptedStripe{}, fmt.Errorf("/stripe/accept receipt missing the location commitment of slot %d", slot)
		}
		if inv.Command() != assertcmds.Location.Command {
			return AcceptedStripe{}, fmt.Errorf("/stripe/accept receipt names a %s invocation as the location commitment of slot %d, want %s", inv.Command(), slot, assertcmds.Location.Command)
		}
		locations[slot] = inv
	}
	return AcceptedStripe{Stripe: accOK.Stripe, Locations: locations}, nil
}

// StoreCopies stores size bytes of content, whose SHA2-256 digest is digest,
// as a stripe of copies: one /stripe/add, the whole content sent to each
// slot, and one conclude. It fails unless the upload service accepts the
// stripe the record of copies of digest names, and returns what the
// /stripe/accept receipt reports. Each copy is stored under digest, so a
// copy is read as the blob it would be had it gone through /blob/add. The
// slots' PUTs run concurrently, each reading content through its own reader.
func (c *Client) StoreCopies(ctx context.Context, space did.DID, content io.ReaderAt, digest multihash.Multihash, size, copies uint64, options ...BlobAddOption) (AcceptedStripe, error) {
	scheme := stripecmds.Copies(copies)
	digests := make([]multihash.Multihash, copies)
	for i := range digests {
		digests[i] = digest
	}
	rec, err := stripecmds.RecordFor(scheme, size, digests)
	if err != nil {
		return AcceptedStripe{}, fmt.Errorf("building the stripe record: %w", err)
	}
	want, err := rec.Link()
	if err != nil {
		return AcceptedStripe{}, fmt.Errorf("linking the stripe record: %w", err)
	}
	adds, err := c.StripeAdd(ctx, space, scheme, size, options...)
	if err != nil {
		return AcceptedStripe{}, err
	}
	pieces := make([]AddedBlob, len(adds))
	putErrs := make([]error, len(adds))
	var puts sync.WaitGroup
	for slot, add := range adds {
		pieces[slot] = add.Parked(digest)
		puts.Go(func() {
			putErrs[slot] = c.PutStream(ctx, add, io.NewSectionReader(content, 0, int64(size)), options...)
		})
	}
	puts.Wait()
	for slot, err := range putErrs {
		if err != nil {
			return AcceptedStripe{}, fmt.Errorf("slot %d: %w", slot, err)
		}
	}
	accepted, err := c.StripeConclude(ctx, pieces)
	if err != nil {
		return AcceptedStripe{}, err
	}
	if accepted.Stripe != want {
		return AcceptedStripe{}, fmt.Errorf("the upload service accepted stripe %s, want %s", accepted.Stripe, want)
	}
	return accepted, nil
}

// IsStripeUnplaceable reports whether err is a /stripe/add the upload service
// refused because the space's routing policy cannot place the stripe's
// pieces: the space has no policy, or the policy's nodes span fewer failure
// domains than the stripe has pieces. Adding again gets the same answer
// until an operator changes the policy.
func IsStripeUnplaceable(err error) bool {
	var named ucanerrors.Named
	if !ucanerrors.As(err, &named) {
		return false
	}
	switch named.Name() {
	case stripecmds.NoRoutingPolicyErrorName, stripecmds.InsufficientFailureDomainsErrorName:
		return true
	}
	return false
}

// IsStripeCandidateUnavailable reports whether err is a /stripe/add the
// upload service refused because too few of the policy's nodes can take a
// piece now. Adding again later may succeed.
func IsStripeCandidateUnavailable(err error) bool {
	var named ucanerrors.Named
	// libforge names this error only in the upload service's own packages.
	return ucanerrors.As(err, &named) && named.Name() == "CandidateUnavailable"
}

// StripeRemoveValidity is how long a /stripe/remove invocation is valid for.
// The upload service answers it at once but releases each piece from a
// queue, showing every piece's node this invocation as the cause, and a node
// refuses one that has expired. ucantone's default of 30 seconds left the
// pieces claimed whenever that queue was further behind.
const StripeRemoveValidity = 24 * time.Hour

// StripeRemove invokes /stripe/remove, which ends the space's hold on the
// stripe s: the upload service drops the stripe's record and has each node
// release its piece. The space is the invocation subject. Removing a stripe
// the space does not hold succeeds.
func (c *Client) StripeRemove(ctx context.Context, space did.DID, s cid.Cid, options ...BlobAddOption) error {
	cfg := NewBlobAddConfig(options...)
	proofStore := ucanlib.ProofStore(c.tokenStore)
	if cfg.ProofStore != nil {
		proofStore = cfg.ProofStore
	}
	proofs, proofLinks, err := proofStore.ProofChain(ctx, c.signer.DID(), stripecmds.Remove.Command, space)
	if err != nil {
		return fmt.Errorf("building proof chain: %w", err)
	}
	inv, err := stripecmds.Remove.Invoke(c.signer, space,
		&stripecmds.RemoveArguments{Stripe: s},
		invocation.WithAudience(c.serviceID),
		invocation.WithProofs(proofLinks...),
		invocation.WithExpiration(ucan.Now()+ucan.UnixTimestamp(StripeRemoveValidity.Seconds())),
	)
	if err != nil {
		return fmt.Errorf("creating invocation: %w", err)
	}
	if _, _, _, err := Execute[*stripecmds.RemoveOK](ctx, c.ucanClient, inv, execution.WithDelegations(proofs...)); err != nil {
		return fmt.Errorf("executing invocation: %w", err)
	}
	return nil
}
