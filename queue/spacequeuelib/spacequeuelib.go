// Package spacequeuelib is what queue-space-shard (queue/spaceshardqueue)
// and queue-space-stripe (queue/spacestripequeue) do the same way: the
// subject of the tasks on one digest in one space, the pending reference an
// add takes, the checks a release makes before it acts, the authority a
// request captures for the releases it leaves, and the action names, waits
// and retry policies the two queues share. Nothing here knows which of the
// two calls it; what differs between them is each queue's own.
package spacequeuelib

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/fil-forge/ucantone/did"
	"github.com/google/uuid"
	"github.com/multiformats/go-multihash"
	cbg "github.com/whyrusleeping/cbor-gen"

	"github.com/fil-forge/ingot/registry"
	"github.com/fil-forge/libforge/taskrunner"
)

// The actions of each queue. An add takes a write's pending reference to the
// digest, under the digest's subject, so it never overlaps a release; an
// expire drops the reference at its deadline if nothing took it over. An
// accept concludes what a part left parked on the upload service and marks
// accepted the parts it completes. A release removes from the space on the
// network what nothing in the space claims any more, and its local rows.
const (
	AddAction     = "add"
	ExpireAction  = "expire"
	AcceptAction  = "accept"
	ReleaseAction = "release"
	// FlushAction is a sync no-op: running it on a subject waits for the due
	// tasks before it to run, and leaves a pending one standing.
	FlushAction = "flush"
)

// ReleasedResult is a release's result once it has removed what its subject
// names; a release that found it claimed again returns none.
const ReleasedResult = "released"

// ErrBusy fails an add that waited DefaultAddWait for a release on the same
// subject.
var ErrBusy = errors.New("spacequeuelib: a release on the subject is still running")

// pendingRefTTL is how long a pending reference lasts unless the write takes
// it over: the provider expires an allocation that is never concluded within
// about the same time.
const pendingRefTTL = 24 * time.Hour

// DefaultAddWait bounds how long an add waits for a release on the same
// subject, running or waiting to retry; past it the add fails with ErrBusy,
// which the client is told to retry.
const DefaultAddWait = 30 * time.Second

// ExpireRetry retries an expiry that could not finish, with no attempt
// limit: dropping it would leave the digest referenced for good.
var ExpireRetry = taskrunner.RetryPolicy{First: time.Second, Max: 5 * time.Minute, Multiplier: 2}

// DefaultAttemptLimit bounds one release attempt's network calls.
const DefaultAttemptLimit = 2 * time.Minute

// DefaultReleaseRetry retries a release that could not finish, with no
// attempt limit: dropping it would leave on the network what nothing
// references. A retry holds the subject, so an add on it waits behind the
// release: a failed attempt may already have removed what the provider held,
// and the add must then find it gone rather than reuse it.
var DefaultReleaseRetry = taskrunner.RetryPolicy{
	First:        time.Second,
	Max:          5 * time.Minute,
	Multiplier:   2,
	HoldsSubject: true,
}

// ReleaseWaitLimit bounds how long an S3 verb spends running the releases it
// queued due at once, for the promptness it owes its caller: an Abort
// releases parked blobs on their providers before it returns. A release left
// when it passes runs in the background.
const ReleaseWaitLimit = 10 * time.Second

// ReleaseDrainTimeout is how long a bucket delete waits for its space's
// releases to finish before it fails, for the client to retry.
const ReleaseDrainTimeout = 30 * time.Second

// DefaultConcludeTimeout bounds one parked conclude. The Forge client sets
// no timeout of its own, so without it a conclude whose answer never came
// would hold the subject for good. A conclude that runs out fails the task,
// and the retry concludes it again, which the upload service treats as a
// repeat.
const DefaultConcludeTimeout = 2 * time.Minute

// AcceptRetry retries a failed accept with no attempt limit: nothing else
// queues the accept again once the client has sent its last part, and a part
// left parked is lost when the provider expires its allocation. The retries
// end when the conclude succeeds or the accept fails for good.
var AcceptRetry = taskrunner.RetryPolicy{First: 5 * time.Second, Max: 5 * time.Minute, Multiplier: 2}

// Authority is the authority a request captures for the releases it leaves,
// which run after the request has gone: for each command a release sends, an
// encoded UCAN container holding the chain for it on the space. Each queue's
// release task carries the chains its own release reads (ReleaseFrom in the
// queue's package). Any may be empty, and the release then borrows authority
// the space captured since.
type Authority struct {
	// RemoveProofs is the chain for /blob/remove.
	RemoveProofs []byte
	// AbortProofs is the chain for /blob/abort, for a blob still parked.
	AbortProofs []byte
	// StripeProofs is the chain for /stripe/remove.
	StripeProofs []byte
}

// Subject is the subject of the tasks on digest in space: a blob's digest on
// queue-space-shard, the multihash of S on queue-space-stripe.
func Subject(space did.DID, digest multihash.Multihash) string {
	return space.String() + "/" + hex.EncodeToString(digest)
}

// SpaceSubjects is the subject pattern matching every task in space, for
// taskrunner.Runner.Expedite.
func SpaceSubjects(space did.DID) string {
	return space.String() + "/*"
}

// ParseSubject returns the space and digest a subject names.
func ParseSubject(subject string) (did.DID, multihash.Multihash, error) {
	i := strings.LastIndexByte(subject, '/')
	if i < 0 {
		return did.Undef, nil, fmt.Errorf("spacequeuelib: subject %q has no digest", subject)
	}
	space, err := did.Parse(subject[:i])
	if err != nil {
		return did.Undef, nil, fmt.Errorf("spacequeuelib: subject space: %w", err)
	}
	digest, err := hex.DecodeString(subject[i+1:])
	if err != nil {
		return did.Undef, nil, fmt.Errorf("spacequeuelib: subject digest: %w", err)
	}
	return space, digest, nil
}

// Write lists statements for ex to commit.
func Write(ctx context.Context, ex *taskrunner.Exec, statements ...registry.Statement) error {
	for _, st := range statements {
		if err := ex.Write(ctx, st.SQL, st.Args...); err != nil {
			return err
		}
	}
	return nil
}

// TakePendingRef takes the pending reference of the add task to digest in
// space, due to expire at pendingRefTTL: it queues the reference's expiry
// beside the add, on its queue and subject, carrying release, the arguments
// of the release the expiry queues, and lists the reference's row.
func TakePendingRef(ctx context.Context, ex *taskrunner.Exec, add taskrunner.Task, space did.DID, digest multihash.Multihash, release cbg.CBORMarshaler) error {
	var args bytes.Buffer
	if err := release.MarshalCBOR(&args); err != nil {
		return fmt.Errorf("encode expiry: %w", err)
	}
	deadline := time.Now().Add(pendingRefTTL)
	expire, err := ex.Submit(ctx, taskrunner.Spec{
		Queue:     add.Queue,
		Subject:   add.Subject,
		Action:    ExpireAction,
		Args:      args.Bytes(),
		NotBefore: &deadline,
	})
	if err != nil {
		return err
	}
	return Write(ctx, ex, registry.PendingRef(add.ID, expire, space, digest, deadline))
}

// NeedsRelease reports whether a release of digest in space has anything to
// do: nothing in the space references the digest, and its upload intent,
// which only a release's commit removes, still stands. A release that finds
// otherwise is stale.
func NeedsRelease(ctx context.Context, claims registry.BlobRefStore, intents registry.IntentStore, space did.DID, digest multihash.Multihash) (bool, error) {
	if n, err := claims.CountReferences(ctx, space, digest, uuid.Nil); err != nil {
		return false, fmt.Errorf("count references: %w", err)
	} else if n > 0 {
		return false, nil // referenced again since it was queued: stale
	}
	if _, err := intents.GetIntent(ctx, space, digest); errors.Is(err, registry.ErrNotFound) {
		return false, nil // released in full since it was queued: stale
	} else if err != nil {
		return false, fmt.Errorf("lookup intent: %w", err)
	}
	return true, nil
}

// ShredParams commits the crypto-shred of digest in space at a checkpoint,
// before the release's network step: what nothing references becomes
// unreadable at once, whether or not the remove lands.
func ShredParams(ctx context.Context, ex *taskrunner.Exec, space did.DID, digest multihash.Multihash) error {
	if err := Write(ctx, ex, registry.ShreddedEncryptionParams(space, digest)); err != nil {
		return err
	}
	return ex.Checkpoint(ctx)
}

// Intent is the space's upload intent in state for digest, of size stored
// bytes, written to bucket.
func Intent(space did.DID, digest multihash.Multihash, bucket string, size int64, state string) registry.UploadIntent {
	return registry.UploadIntent{
		Space:  space,
		Digest: digest,
		Size:   size,
		State:  state,
		Bucket: bucket,
	}
}
