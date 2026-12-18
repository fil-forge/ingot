package bucketqueue

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/fil-forge/ucantone/did"
	"github.com/ipfs/go-cid"
	"go.uber.org/zap"

	"github.com/fil-forge/ingot/blockstore"
	msbucket "github.com/fil-forge/ingot/bucket"
	"github.com/fil-forge/ingot/bucketauthority"
	"github.com/fil-forge/ingot/internal/reqscope"
	"github.com/fil-forge/ingot/mst"
	"github.com/fil-forge/ingot/registry"
	"github.com/fil-forge/libforge/taskrunner"
)

// deleteKey is the context key Delete marks its request's context with: the
// name of the bucket it deletes.
type deleteKey struct{}

// refuseNonEmpty refuses st's bucket when it holds any object. S3 forbids
// deleting non-empty buckets. It walks the MST until it sees any leaf, then
// bails. Any leaf counts — a versioned bucket holding only delete markers is
// still non-empty, and reports the versioned error ("you must delete all
// versions").
func (q *Queue) refuseNonEmpty(ctx context.Context, st *registry.State) error {
	if !st.Root.Defined() {
		return nil
	}
	t := mst.LoadMST(q.read, st.Space, st.Root)
	var seen bool
	if err := t.WalkLeavesFromNocache(ctx, "", func(string, cid.Cid) error {
		seen = true
		return mst.ErrStopWalk
	}); err != nil {
		return err
	}
	if !seen {
		return nil
	}
	if st.Versioning.Configured() {
		return ErrVersionedBucketNotEmpty
	}
	return ErrBucketNotEmpty
}

// runDeleteBucket is queue-bucket.delete, the last step of DeleteBucket,
// after queue-bucket.close and the aborts of the bucket's multipart uploads.
// It fails on a bucket that holds objects or an upload, which the close
// makes impossible. Hilt authorizes the delete with the
// signed S3 request itself, which reaches the task only through its caller's
// context, marked by Delete for this bucket (deleteKey): a
// delete run without that mark, resumed by a worker or by another request's
// task, fails without acting, and the client, whose request failed with it,
// retries with a freshly signed one. Every step before the Hilt call is safe
// to repeat. The bucket's rows change only with the task's commits: the root
// is emptied at a checkpoint before anything is released, the closing mark
// is cleared at one when Hilt refuses, and the row goes with the task.
func (q *Queue) runDeleteBucket(ctx context.Context, ex *taskrunner.Exec, t taskrunner.Task) ([]byte, error) {
	var args BucketTask
	if err := args.UnmarshalCBOR(bytes.NewReader(t.Args)); err != nil {
		return nil, taskrunner.Permanent(fmt.Errorf("decode delete: %w", err))
	}
	name := args.Name
	if _, ok := reqscope.Request(ctx); !ok || ctx.Value(deleteKey{}) != name {
		return nil, taskrunner.Permanent(errors.New("delete bucket: its request has gone"))
	}
	return nil, func() error {
		st, err := q.bucketOn(ctx, name, t.Subject)
		if err != nil {
			return err
		}

		if err := q.refuseNonEmpty(ctx, st); err != nil {
			return err
		}
		sessions, err := q.sessions.ListSessions(ctx, name, st.Space)
		if err != nil {
			return fmt.Errorf("delete bucket: list mp sessions: %w", err)
		}
		if len(sessions) > 0 {
			return fmt.Errorf("delete bucket: %d multipart uploads remain after the close: %w", len(sessions), ErrBucketClosing)
		}

		// Everything below releases blobs, and the catalog's own segments
		// among them. An empty bucket's catalog describes nothing it still
		// needs, so the empty tree is checkpointed first: the bucket then
		// reads no catalog block, and a delete that fails past this point
		// (hilt refusing, a release erroring) leaves a bucket that lists
		// empty and deletes on retry, not one whose root names released
		// blocks. The same writes clear forge_root_cid and drop the bucket's
		// journaled blocks: the quiesce below leaves the last segment
		// unshipped until the bucket's next write, and its rows would
		// otherwise wait with it.
		w := registry.RootEmptied(name, st.Root)
		if err := ex.Write(ctx, w.Lock.SQL, w.Lock.Args...); err != nil {
			return err
		}
		if err := ex.WriteConditional(ctx, w.Swap.SQL, w.Swap.Args...); err != nil {
			return err
		}
		if err := ex.Write(ctx, w.Journal.SQL, w.Journal.Args...); err != nil {
			return err
		}
		if err := ex.Checkpoint(ctx); err != nil {
			return fmt.Errorf("delete bucket: empty the root: %w", err)
		}

		// Shipped catalog segments registered blobs in the bucket's space
		// (each sealed CAR plus its sharded-dag-index blob, retired segments
		// included), and hilt refuses to delete a space that still holds
		// registrations — so release them first. The root is already empty,
		// so nothing the bucket reads goes with them. Quiescing the bucket's
		// log comes before the enumeration, so no segment seals after the
		// release pass has read the rows. A ship runs on this subject, so
		// none is in flight to register its blobs behind the pass. The
		// release is idempotent (removing an unregistered blob is a no-op),
		// so a retried DeleteBucket is safe; retired segments, which
		// accumulate for the bucket's life, drop their rows as they are
		// released, so a retry doesn't release them again.
		if log, ok := q.log.(SegmentDigestLister); ok {
			if err := log.QuiesceBucketLog(ctx, name); err != nil {
				return fmt.Errorf("delete bucket: %w", err)
			}
			if err := log.ReleaseRetiredSegments(ctx, name, func(b blockstore.SegmentBlob) error {
				return q.releaseCatalogBlob(ctx, st.Space, b)
			}); err != nil {
				return fmt.Errorf("delete bucket: %w", err)
			}
			blobs, err := log.ShippedSegmentBlobs(ctx, name)
			if err != nil {
				return fmt.Errorf("delete bucket: %w", err)
			}
			for _, b := range blobs {
				if err := q.releaseCatalogBlob(ctx, st.Space, b); err != nil {
					return fmt.Errorf("delete bucket: release shipped segment: %w", err)
				}
			}
		}

		// Deleted objects' blobs and stripes may still be registered in the
		// space: their releases sit in their queues behind the reader grace, and
		// hilt refuses to delete a space that still holds registrations.
		// The bucket is provably empty here and its deletion explicit, so
		// no grace is owed — execute the space's pending releases now. The
		// workers that run them read this request's authority, lent for the
		// space while it waits: what the tasks captured may have lapsed.
		defer q.proofs.Lend(ctx, st.Space)()
		if err := q.blobs.DrainSpace(ctx, st.Space); err != nil {
			return fmt.Errorf("delete bucket: %w", err)
		}
		if err := q.stripes.DrainSpace(ctx, st.Space); err != nil {
			return fmt.Errorf("delete bucket: %w", err)
		}

		req, ok := reqscope.Request(ctx)
		if !ok {
			return errors.New("delete bucket: no request in context")
		}
		// Only an answer that the bucket stands reopens it. Not found means
		// an earlier delete removed the space, so this one finishes the job
		// here. A call that failed on its way may have deleted the space all
		// the same, so the bucket stays closing until a retry settles it.
		// The reopening is checkpointed: the task fails with the refusal,
		// and a failed task's writes are dropped.
		if err := q.buckets.DeleteBucket(ctx, req); err != nil && !errors.Is(err, bucketauthority.ErrNotFound) {
			if errors.Is(err, bucketauthority.ErrNotEmpty) || errors.Is(err, bucketauthority.ErrRefused) {
				w := registry.ClosingCleared(name)
				if cerr := ex.WriteConditional(ctx, w.SQL, w.Args...); cerr != nil {
					return cerr
				}
				if cerr := ex.Checkpoint(ctx); cerr != nil {
					return fmt.Errorf("delete bucket: reopen after the refusal: %w", cerr)
				}
			}
			if errors.Is(err, bucketauthority.ErrNotEmpty) {
				return ErrBucketNotEmpty
			}
			return err
		}

		// The bucket's segment history dies with it, while the row still
		// holds the name: the log is the name's, and a bucket created under
		// the name once the row goes runs under its own space, apart from
		// this task, and writes a log this must not remove. Best-effort: Hilt
		// has deleted the space, so a cleanup failure must not fail the API
		// call, and a create under the name removes a log left behind.
		if remover, ok := q.log.(bucketLogRemover); ok {
			if rerr := remover.RemoveBucketLog(ctx, name); rerr != nil {
				q.logger.Warn("bucket log cleanup failed",
					zap.String("bucket", name), zap.Error(rerr))
			}
		}

		// The bucket's object totals go with its row. The hourly counts
		// under its space stay, for the reporter to send the last of them.
		// The row goes with the task's commit; one gone by then fails the
		// commit, and the run again finds no bucket.
		w2 := registry.Deleted(name, st.Space)
		return ex.WriteConditional(ctx, w2.SQL, w2.Args...)
	}()
}

// releaseCatalogBlob releases one blob a catalog segment's ship stored in
// space, a segment's CAR or its index, with one remove: /stripe/remove of the
// stripe its segment's row names, or /blob/remove of its digest when the row
// names none. The row says how the blob was stored, whatever the region's
// scheme setting. Either succeeds when the space holds nothing. A removed
// stripe's piece rows, where its copies were, go with it.
func (q *Queue) releaseCatalogBlob(ctx context.Context, space did.DID, b blockstore.SegmentBlob) error {
	if len(b.Stripe) == 0 {
		return q.remover.RemoveBlob(ctx, space, b.Digest)
	}
	s := msbucket.StripeLink(b.Stripe)
	if q.catalogStripes == nil {
		return fmt.Errorf("a catalog blob is stored as stripe %s and no stripe remover is wired", s)
	}
	if err := q.catalogStripes.RemoveStripe(ctx, space, s); err != nil {
		return err
	}
	if q.catalogPieces == nil {
		return nil
	}
	return q.catalogPieces.DeleteStripePieces(ctx, space, b.Stripe)
}

// SegmentDigestLister is the slice of the catalog log DeleteBucket needs to
// release shipped-segment blob registrations: quiesce the bucket's log, then
// release every blob its retired segments registered and enumerate the ones
// its other segments did. It is matched by a runtime type assertion (the log is
// a blockstore.Log), which fails SILENTLY on a signature drift — the
// compile-time assertion in the root package pins *logstore.Manager to this
// shape so a drift is a build error instead.
type SegmentDigestLister interface {
	QuiesceBucketLog(ctx context.Context, bucket string) error
	ReleaseRetiredSegments(ctx context.Context, bucket string, release func(blockstore.SegmentBlob) error) error
	ShippedSegmentBlobs(ctx context.Context, bucket string) ([]blockstore.SegmentBlob, error)
}
