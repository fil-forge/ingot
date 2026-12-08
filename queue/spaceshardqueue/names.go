package spaceshardqueue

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

// Name is queue-space-shard, the task queue of the tasks on one blob in one
// space: a write's add of it and the expiry of the reference the add took,
// its accept and its release. Its subject is the space and the digest
// (spacequeuelib.Subject), so at most one task on a blob in a space runs at
// a time, and a space's subjects share a prefix.
const Name = "queue-space-shard"

// ReleaseTask is a blob's release's arguments: the authority it removes the
// blob with, captured from the request that left it unclaimed, since the
// release runs after that request has gone. Either may be empty, and the
// release then borrows authority the space captured since.
type ReleaseTask struct {
	// RemoveProofs is an encoded UCAN container holding the chain for
	// /blob/remove on the space.
	RemoveProofs []byte
	// AbortProofs is the same for /blob/abort, for a blob still parked.
	AbortProofs []byte
}

// ReleaseFrom returns the chains of auth a blob's release reads.
func ReleaseFrom(auth spacequeuelib.Authority) ReleaseTask {
	return ReleaseTask{RemoveProofs: auth.RemoveProofs, AbortProofs: auth.AbortProofs}
}

// ReleaseSpec returns the task that releases the blob digest in space at
// notBefore, with release's authority. It is a replacement, so of two
// releases of one blob pending, the later is kept: a reader of the version
// that dropped the claim keeps its grace.
func ReleaseSpec(space did.DID, digest multihash.Multihash, notBefore time.Time, release ReleaseTask) (taskrunner.Spec, error) {
	var buf bytes.Buffer
	if err := release.MarshalCBOR(&buf); err != nil {
		return taskrunner.Spec{}, fmt.Errorf("spaceshardqueue: encode release: %w", err)
	}
	return taskrunner.Spec{
		Queue:     Name,
		Subject:   spacequeuelib.Subject(space, digest),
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
		return ReleaseTask{}, fmt.Errorf("spaceshardqueue: decode release: %w", err)
	}
	return args, nil
}

// AcceptSpec returns the accept of the blob digest in space an upload's
// accept queues: a replacement due now, so a blob has at most one pending,
// however many parts or uploads name it.
func AcceptSpec(space did.DID, digest multihash.Multihash) taskrunner.Spec {
	now := registry.DueNow()
	return taskrunner.Spec{
		Queue:     Name,
		Subject:   spacequeuelib.Subject(space, digest),
		Action:    spacequeuelib.AcceptAction,
		NotBefore: &now,
		Replace:   true,
	}
}

// QueueWrites queues, with the task ex runs, the releases of blobs w owes
// (w.Releases), with the chains of auth a blob's release reads, and cancels
// the expiries of the pending references to blobs w's claims take over
// (w.Expiries). It applies none of w's own writes
// (registry.CommitWrites.Apply).
func QueueWrites(ctx context.Context, ex *taskrunner.Exec, w registry.CommitWrites, auth spacequeuelib.Authority) error {
	release := ReleaseFrom(auth)
	specs := make([]taskrunner.Spec, len(w.Releases))
	for i, r := range w.Releases {
		var err error
		if specs[i], err = ReleaseSpec(r.Space, r.Digest, r.At, release); err != nil {
			return err
		}
	}
	if _, err := ex.SubmitAll(ctx, specs); err != nil {
		return err
	}
	return ex.Cancel(ctx, Name, w.Expiries...)
}
