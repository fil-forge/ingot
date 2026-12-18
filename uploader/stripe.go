package uploader

import (
	"context"
	"errors"
	"fmt"

	stripecmds "github.com/fil-forge/libforge/commands/stripe"
	"github.com/fil-forge/ucantone/did"
	"github.com/ipfs/go-cid"
	"go.uber.org/zap"

	"github.com/fil-forge/ingot/forgeclient"
	"github.com/fil-forge/ingot/internal/cause"
	"github.com/fil-forge/ingot/internal/reqscope"
)

// StripeUploader stores and removes erasure coding stripes. A stripe's
// pieces are sent as blobs are streamed: StartStripe allocates a slot for
// each, the StreamingBodyUploader's PutBlob sends a piece's bytes, and
// ConcludeStripe concludes them all, which is when the space comes to hold
// the stripe.
type StripeUploader interface {
	// StartStripe invokes /stripe/add for a stripe that stores size bytes
	// with scheme, and returns each slot's allocation, in slot order. The
	// error wraps [ErrStripeUnplaceable] when the space's routing policy
	// cannot place the stripe, and [ErrStripeNoCandidate] when its nodes
	// cannot take the pieces now.
	StartStripe(ctx context.Context, space did.DID, scheme stripecmds.Scheme, size uint64) ([]StreamedBlob, error)
	// ConcludeStripe concludes the puts of a stripe's pieces, given in slot
	// order, and returns what the /stripe/accept receipt reports: S, and
	// where each piece is, in slot order. The caller checks S against the
	// one it computed. When the space already held the stripe, the pieces
	// located are the ones it held. The error wraps [ErrStripeNotAccepted]
	// when the receipt is a failure.
	ConcludeStripe(ctx context.Context, pieces []UploadedBlob) (cid.Cid, []BlobLocation, error)
	// RemoveStripe invokes /stripe/remove for the stripe s. Removing a
	// stripe the space does not hold succeeds.
	RemoveStripe(ctx context.Context, space did.DID, s cid.Cid) error
}

// ErrStripeUnplaceable reports a /stripe/add refused because the space's
// routing policy cannot place the stripe's pieces. It is a configuration
// error: adding again gets the same answer until the policy changes.
var ErrStripeUnplaceable = errors.New("uploader: the space's routing policy cannot place the stripe")

// ErrStripeNoCandidate reports a /stripe/add refused because too few of the
// policy's nodes can take a piece now. Adding again later may succeed.
var ErrStripeNoCandidate = errors.New("uploader: no storage node can take a piece of the stripe now")

// ErrStripeNotAccepted reports a stripe whose /stripe/accept task failed:
// the space does not hold it, and its bytes are sent again as a new stripe.
var ErrStripeNotAccepted = errors.New("uploader: the upload service did not accept the stripe")

// StartStripe runs on the request ctx, as StartBlob does, and fails before
// the invocation when the request holds no /stripe/add chain for the space.
func (u *Forge) StartStripe(ctx context.Context, space did.DID, scheme stripecmds.Scheme, size uint64) ([]StreamedBlob, error) {
	store, ok := reqscope.ProofStore(ctx)
	if !ok {
		return nil, fmt.Errorf("uploader: no request-scoped proof store for space %s (IAM layer did not attach one)", space)
	}
	u.captureShipProofs(ctx, space)
	if _, err := u.chainFor(ctx, store, space, stripecmds.Add.Command); err != nil {
		return nil, err
	}
	adds, err := u.client.StripeAdd(ctx, space, scheme, size, forgeclient.WithProofStore(store))
	if err != nil {
		if forgeclient.IsStripeUnplaceable(err) {
			return nil, cause.Tag(cause.BlobAllocate, fmt.Errorf("uploader: start stripe: %w: %w", ErrStripeUnplaceable, err))
		}
		if forgeclient.IsStripeCandidateUnavailable(err) {
			return nil, cause.Tag(cause.BlobAllocate, fmt.Errorf("uploader: start stripe: %w: %w", ErrStripeNoCandidate, err))
		}
		return nil, cause.Tag(cause.BlobAllocate, fmt.Errorf("uploader: start stripe: %w", err))
	}
	pieces := make([]StreamedBlob, len(adds))
	for i, add := range adds {
		pieces[i] = StreamedBlob{
			Size:          int64(add.Size),
			AddTask:       add.AddTask,
			AcceptTask:    add.AcceptTask,
			PutInvocation: add.PutInvocation,
			add:           add,
		}
	}
	return pieces, nil
}

func (u *Forge) ConcludeStripe(ctx context.Context, pieces []UploadedBlob) (cid.Cid, []BlobLocation, error) {
	req := make([]forgeclient.AddedBlob, len(pieces))
	for i, p := range pieces {
		req[i] = forgeclient.AddedBlob{
			Digest:        p.Digest,
			Size:          uint64(p.Size),
			AddTask:       p.AddTask,
			AcceptTask:    p.AcceptTask,
			PutInvocation: p.PutInvocation,
		}
	}
	accepted, err := u.client.StripeConclude(ctx, req)
	if err != nil {
		if errors.Is(err, forgeclient.ErrStripeNotAccepted) {
			return cid.Undef, nil, cause.Tag(cause.BlobAccept, fmt.Errorf("uploader: conclude stripe: %w: %w", ErrStripeNotAccepted, err))
		}
		return cid.Undef, nil, cause.Tag(cause.BlobAccept, fmt.Errorf("uploader: conclude stripe: %w", err))
	}
	locations := make([]BlobLocation, len(pieces))
	for i, claim := range accepted.Locations {
		req[i].Location = claim
		if locations[i], err = locationFromAdded(req[i]); err != nil {
			return cid.Undef, nil, err
		}
	}
	return accepted.Stripe, locations, nil
}

// RemoveStripe takes its authority as RemoveBlob does: the request's store,
// or the chains a queued release carries.
func (u *Forge) RemoveStripe(ctx context.Context, space did.DID, s cid.Cid) error {
	u.logger.Info("stripe remove", zap.Stringer("space", space), zap.Stringer("stripe", s))
	store, _, err := u.authorityFor(ctx, space, stripecmds.Remove.Command)
	if err != nil {
		return err
	}
	if err := u.client.StripeRemove(ctx, space, s, forgeclient.WithProofStore(store)); err != nil {
		u.logger.Error("stripe remove failed", zap.Stringer("space", space), zap.Stringer("stripe", s), zap.Error(err))
		return fmt.Errorf("uploader: removing stripe: %w", err)
	}
	return nil
}

var _ StripeUploader = (*Forge)(nil)
