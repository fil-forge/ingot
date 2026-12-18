package spacestripequeue

import (
	"bytes"
	"context"
	"fmt"
	"time"

	"github.com/fil-forge/ucantone/did"
	"github.com/multiformats/go-multihash"

	"github.com/fil-forge/ingot/queue/spacequeuelib"
	"github.com/fil-forge/ingot/registry"
	"github.com/fil-forge/libforge/taskrunner"
)

// Name is queue-space-stripe, the task queue of the tasks on one erasure
// coding stripe in one space: a write's add of it, the expiry of the
// reference the add took, its accept and its release. Its subject is the
// space and the multihash of S, the link of the stripe's record
// (spacequeuelib.Subject), so at most one task on a stripe in a space runs
// at a time.
const Name = "queue-space-stripe"

// AddTask is the arguments of a queue-space-stripe.add task.
type AddTask struct {
	// Park leaves the stripe's pieces parked, for the stripe's accept to
	// conclude, as the write of a multipart part does.
	Park bool
	// Pin takes the reference of a same-space copy to a stripe the space
	// holds, sending nothing.
	Pin bool
	// Bucket is the bucket the write is to, recorded with the stripe's
	// intent.
	Bucket string
	// Size is the byte count the stripe stores.
	Size int64
	// Release is the authority the release an expiry queues removes the
	// stripe with.
	Release ReleaseTask
}

// ReleaseTask is a stripe's release's arguments: the authority it removes
// the stripe with, captured from the request that left it unclaimed, since
// the release runs after that request has gone. It may be empty, and the
// release then borrows authority the space captured since.
type ReleaseTask struct {
	// Proofs is an encoded UCAN container holding the chain for
	// /stripe/remove on the space.
	Proofs []byte
}

// ReleaseFrom returns the chain of auth a stripe's release reads.
func ReleaseFrom(auth spacequeuelib.Authority) ReleaseTask {
	return ReleaseTask{Proofs: auth.StripeProofs}
}

// ReleaseSpec returns the task that releases the stripe whose record's
// multihash is s in space at notBefore, with release's authority. It is a
// replacement, so of two releases of one stripe pending, the later is kept:
// a reader of the version that dropped the claim keeps its grace.
func ReleaseSpec(space did.DID, s multihash.Multihash, notBefore time.Time, release ReleaseTask) (taskrunner.Spec, error) {
	var buf bytes.Buffer
	if err := release.MarshalCBOR(&buf); err != nil {
		return taskrunner.Spec{}, fmt.Errorf("spacestripequeue: encode release: %w", err)
	}
	return taskrunner.Spec{
		Queue:     Name,
		Subject:   spacequeuelib.Subject(space, s),
		Action:    spacequeuelib.ReleaseAction,
		Args:      buf.Bytes(),
		NotBefore: &notBefore,
		Replace:   true,
	}, nil
}

// releaseTaskFrom decodes a release task's arguments.
func releaseTaskFrom(t taskrunner.Task) (ReleaseTask, error) {
	var args ReleaseTask
	if len(t.Args) == 0 {
		return args, nil
	}
	if err := args.UnmarshalCBOR(bytes.NewReader(t.Args)); err != nil {
		return ReleaseTask{}, fmt.Errorf("spacestripequeue: decode release: %w", err)
	}
	return args, nil
}

// AcceptSpec returns the accept of the stripe whose record's multihash is s
// in space: a replacement due now, so a stripe has at most one pending,
// however many parts or uploads name it.
func AcceptSpec(space did.DID, s multihash.Multihash) taskrunner.Spec {
	now := registry.DueNow()
	return taskrunner.Spec{
		Queue:     Name,
		Subject:   spacequeuelib.Subject(space, s),
		Action:    spacequeuelib.AcceptAction,
		NotBefore: &now,
		Replace:   true,
	}
}

// QueueWrites queues, with the task ex runs, the releases of stripes w owes
// (w.StripeReleases), with the chain of auth a stripe's release reads, and
// cancels the expiries of the pending references to stripes w's claims take
// over (w.StripeExpiries). It applies none of w's own writes
// (registry.CommitWrites.Apply).
func QueueWrites(ctx context.Context, ex *taskrunner.Exec, w registry.CommitWrites, auth spacequeuelib.Authority) error {
	release := ReleaseFrom(auth)
	specs := make([]taskrunner.Spec, len(w.StripeReleases))
	for i, r := range w.StripeReleases {
		var err error
		if specs[i], err = ReleaseSpec(r.Space, r.Digest, r.At, release); err != nil {
			return err
		}
	}
	if _, err := ex.SubmitAll(ctx, specs); err != nil {
		return err
	}
	return ex.Cancel(ctx, Name, w.StripeExpiries...)
}
