// Package spacestripequeue is queue-space-stripe: the tasks on one erasure
// coding stripe in one space, on the subject of the space and the multihash
// of S, the link of the stripe's record (spacequeuelib.Subject).
//
// A write's queue-space-stripe.add of a stripe takes its pending reference
// and concludes its pieces' puts (Add), or leaves them parked for a
// queue-space-stripe.accept to conclude (Park). A queue-space-stripe.expire
// drops a reference nothing takes over, and a queue-space-stripe.release has
// the upload service remove the stripe. They run under the subject's lease,
// so a stripe's conclude and its removal never overlap, and a removal does
// nothing while a reference to S remains.
//
// What the queue does as queue-space-shard does (queue/spaceshardqueue) is
// in queue/spacequeuelib: the subject, the pending reference, the checks a
// release makes, the action names and the waits.
package spacestripequeue

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/fil-forge/ucantone/did"
	"github.com/multiformats/go-multihash"
	"go.uber.org/zap"

	"github.com/fil-forge/ingot/internal/authority"
	"github.com/fil-forge/ingot/queue/spacequeuelib"
	"github.com/fil-forge/ingot/registry"
	"github.com/fil-forge/ingot/uploader"
	"github.com/fil-forge/libforge/taskrunner"
)

// ErrStripeGone fails a same-space copy whose source stripe the space no
// longer holds.
var ErrStripeGone = errors.New("spacestripequeue: the space no longer holds the stripe")

// Deps is what the queue's handlers need.
type Deps struct {
	Intents registry.IntentStore
	Claims  registry.BlobRefStore
	// Stripes concludes and removes stripes.
	Stripes uploader.StripeUploader
	// Pieces reads a stripe's piece rows and its park.
	Pieces registry.StripeStore
	// Authority finds the authority a release is sent with.
	Authority *authority.Resolver
	// Concluded, when set, is told the outcome of each parked stripe's
	// conclude.
	Concluded func(ctx context.Context, err error)
	// Logger is optional; defaults to zap.NewNop().
	Logger *zap.Logger
}

// Queue runs queue-space-stripe.
type Queue struct {
	tasks     *taskrunner.Runner
	intents   registry.IntentStore
	claims    registry.BlobRefStore
	stripes   uploader.StripeUploader
	pieces    registry.StripeStore
	proofs    *authority.Resolver
	concluded func(ctx context.Context, err error)
	logger    *zap.Logger
}

// New registers the queue-space-stripe handlers with r: a write's add and
// its expiry, the release, a parked stripe's accept, and the no-op flush.
// Call it before r starts.
func New(r *taskrunner.Runner, d Deps) (*Queue, error) {
	q := &Queue{
		tasks:     r,
		intents:   d.Intents,
		claims:    d.Claims,
		stripes:   d.Stripes,
		pieces:    d.Pieces,
		proofs:    d.Authority,
		concluded: d.Concluded,
		logger:    d.Logger,
	}
	if q.concluded == nil {
		q.concluded = func(context.Context, error) {}
	}
	if q.logger == nil {
		q.logger = zap.NewNop()
	}
	for _, h := range []struct {
		action string
		run    taskrunner.Handler
		opts   []taskrunner.HandleOption
	}{
		{spacequeuelib.AddAction, q.runAdd, nil},
		{spacequeuelib.ExpireAction, q.runExpire, []taskrunner.HandleOption{taskrunner.WithRetry(spacequeuelib.ExpireRetry)}},
		{spacequeuelib.ReleaseAction, q.runRelease, []taskrunner.HandleOption{taskrunner.WithRetry(spacequeuelib.DefaultReleaseRetry)}},
		{spacequeuelib.AcceptAction, q.runAccept, []taskrunner.HandleOption{taskrunner.WithRetry(spacequeuelib.AcceptRetry)}},
		{spacequeuelib.FlushAction, func(context.Context, *taskrunner.Exec, taskrunner.Task) ([]byte, error) { return nil, nil }, nil},
	} {
		if err := r.Handle(Name, h.action, h.run, h.opts...); err != nil {
			return nil, err
		}
	}
	return q, nil
}

// ExpediteAccepts makes the space's stripes' pending accepts due now, and
// stops their being replaced, returning them by subject.
func (q *Queue) ExpediteAccepts(ctx context.Context, space did.DID) (map[string][]taskrunner.TaskID, error) {
	return q.tasks.Expedite(ctx, Name, spacequeuelib.SpaceSubjects(space), spacequeuelib.AcceptAction)
}

// AcceptSpecs returns the accept (AcceptSpec) of each of stripes, the
// multihashes of stripes' records in space, that has none pending. A pending
// accept is left to do the work: one that has failed and waits to retry is
// not replaced by a new submission, so without this every part uploaded and
// every Complete sent while the upload service is failing would add another
// accept of each parked stripe, each retrying on its own. ExpediteAccepts
// brings a waiting one forward. Two submitters that both find none pending
// queue one each; the second to run finds the stripe located.
func (q *Queue) AcceptSpecs(ctx context.Context, space did.DID, stripes []multihash.Multihash) ([]taskrunner.Spec, error) {
	if len(stripes) == 0 {
		return nil, nil
	}
	subjects := make([]string, len(stripes))
	for i, s := range stripes {
		subjects[i] = spacequeuelib.Subject(space, s)
	}
	pending, err := q.tasks.Pending(ctx, Name, subjects, taskrunner.WithActions(spacequeuelib.AcceptAction))
	if err != nil {
		return nil, err
	}
	var specs []taskrunner.Spec
	for i, s := range stripes {
		if len(pending[subjects[i]]) == 0 {
			specs = append(specs, AcceptSpec(space, s))
		}
	}
	return specs, nil
}

// AwaitAccepts waits for the accepts of one stripe that ExpediteAccepts
// returned: until one of them has succeeded, or every one is over, having
// failed for good, expired, been cancelled or gone. It does not say which,
// since the stripe's piece rows do. An accept that failed and waits to retry
// is not over, but one beside it that succeeds ends the wait: a stripe has
// two when two submitters each found none pending (AcceptSpecs). The error
// is ctx's, or that of a failed read of a task.
func (q *Queue) AwaitAccepts(ctx context.Context, ids []taskrunner.TaskID) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	outcomes := make(chan error, len(ids))
	for _, id := range ids {
		go func() {
			_, err := q.tasks.Wait(ctx, Name, id)
			outcomes <- err
		}()
	}
	var failed *taskrunner.HandlerError
	for range ids {
		select {
		case err := <-outcomes:
			switch {
			case err == nil:
				return nil
			case errors.As(err, &failed), errors.Is(err, taskrunner.ErrExpired),
				errors.Is(err, taskrunner.ErrCancelled), errors.Is(err, taskrunner.ErrNotFound):
			default:
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// ReleaseNow waits, best effort and within spacequeuelib.ReleaseWaitLimit,
// for the queue's workers to run the releases of stripes, the multihashes of
// stripes' records in space, that are due now: a sync no-op on each subject
// runs once the due tasks before it, the release among them, have run. A
// release not yet due, as one a commit queued after its reader grace, stays
// for its time.
func (q *Queue) ReleaseNow(ctx context.Context, space did.DID, stripes []multihash.Multihash) {
	if len(stripes) == 0 {
		return
	}
	expires := time.Now().Add(spacequeuelib.ReleaseWaitLimit)
	for _, s := range stripes {
		if err := q.Flush(ctx, spacequeuelib.Subject(space, s), expires); err != nil {
			return // the rest run in the background
		}
	}
}

// Flush runs the queue's no-op on subject, a stripe's, which waits for the
// due tasks before it to run on the queue's workers, until expires.
func (q *Queue) Flush(ctx context.Context, subject string, expires time.Time) error {
	ctx, cancel := context.WithDeadline(ctx, expires)
	defer cancel()
	_, err := q.tasks.Run(ctx, taskrunner.Spec{Queue: Name, Subject: subject, Action: spacequeuelib.FlushAction, Expires: &expires})
	return err
}

// DrainSpace runs a space's stripes' pending releases now, whatever their
// grace: DeleteBucket calls it before asking hilt to delete the space, which
// refuses while stripes remain registered. No reader grace is owed: the
// bucket is provably empty at that point and its deletion is the operator's
// explicit intent. The reference recheck still applies, and a release that
// still waits fails the delete for the client to retry.
func (q *Queue) DrainSpace(ctx context.Context, space did.DID) error {
	due, err := q.tasks.Expedite(ctx, Name, spacequeuelib.SpaceSubjects(space), spacequeuelib.ReleaseAction)
	if err != nil {
		return fmt.Errorf("expedite the space's stripes' releases: %w", err)
	}
	if len(due) == 0 {
		return nil
	}
	expires := time.Now().Add(spacequeuelib.ReleaseDrainTimeout)
	subjects := make([]string, 0, len(due))
	for subject := range due {
		subjects = append(subjects, subject)
		if err := q.Flush(ctx, subject, expires); err != nil {
			if errors.Is(err, taskrunner.ErrExpired) || (errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil) {
				return fmt.Errorf("the space's stripes' releases did not finish in time; retry")
			}
			return fmt.Errorf("release the space's stripes: %w", err)
		}
	}
	left, err := q.tasks.Pending(ctx, Name, subjects, taskrunner.WithActions(spacequeuelib.ReleaseAction))
	if err != nil {
		return fmt.Errorf("check the space's stripes' releases: %w", err)
	}
	if len(left) > 0 {
		return fmt.Errorf("a release of the space's stripes still waits; retry")
	}
	return nil
}

// runExpire is queue-space-stripe.expire: it drops the pending reference
// whose expiry it is, unless the write has taken it over since, and queues
// the stripe's release, due at once, if nothing else in the space
// references it.
func (q *Queue) runExpire(ctx context.Context, ex *taskrunner.Exec, t taskrunner.Task) ([]byte, error) {
	space, digest, err := spacequeuelib.ParseSubject(t.Subject)
	if err != nil {
		return nil, taskrunner.Permanent(err)
	}
	args, err := releaseTaskFrom(t)
	if err != nil {
		return nil, taskrunner.Permanent(err)
	}
	add, err := q.claims.PendingRefByExpiry(ctx, t.ID)
	if errors.Is(err, registry.ErrNotFound) {
		return nil, nil // taken over
	}
	if err != nil {
		return nil, fmt.Errorf("lookup pending reference: %w", err)
	}
	if err := spacequeuelib.Write(ctx, ex, registry.DroppedPendingRef(t.ID)); err != nil {
		return nil, err
	}
	// A reference taken since this count is the release's to find: it counts
	// again under the same lease.
	n, err := q.claims.CountReferences(ctx, space, digest, add)
	if err != nil {
		return nil, fmt.Errorf("count references: %w", err)
	}
	if n > 0 {
		return nil, nil
	}
	spec, err := ReleaseSpec(space, digest, registry.DueNow(), args)
	if err != nil {
		return nil, err
	}
	_, err = ex.Submit(ctx, spec)
	return nil, err
}

// DropRefsNow expires refs, the write's pending references to stripes in
// space, at once, for a write that failed before anything took them over,
// and waits for the releases they leave due, best effort, as ReleaseNow
// does. It brings forward only these references' expiries: another write's
// references to the same stripes keep their deadlines.
func (q *Queue) DropRefsNow(ctx context.Context, space did.DID, refs []taskrunner.TaskID, stripes []multihash.Multihash) {
	expiries, err := q.claims.ExpiriesOf(ctx, refs)
	if err == nil {
		err = q.tasks.ExpediteTasks(ctx, Name, expiries...)
	}
	if err != nil {
		q.logger.Warn("expire a failed write's references; they expire at their deadline",
			zap.Stringer("space", space), zap.Error(err))
		return
	}
	// The first pass waits for the expiries, the second for the releases
	// they queue.
	q.ReleaseNow(ctx, space, stripes)
	q.ReleaseNow(ctx, space, stripes)
}
