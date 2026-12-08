package multipartqueue

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/fil-forge/ucantone/did"
	mh "github.com/multiformats/go-multihash"
	"go.uber.org/zap"

	"github.com/fil-forge/ingot/queue/spaceshardqueue"
	"github.com/fil-forge/ingot/registry"
	"github.com/fil-forge/libforge/taskrunner"
)

// A multipart upload's blobs are accepted on Forge while the client is still
// uploading, so Complete has only the last few parts left to accept. The part
// rows are the queue: UploadPart records a part 'parked', its blobs parked
// before the row, and queues the upload's queue-multipart-upload.accept in the
// same transaction. That accept, which runs on the upload's subject in turn
// with its other changes, queues a queue-space-shard.accept for each blob of
// the upload's parked parts, which concludes the blob and marks accepted the
// parts it completes. The blob's accept runs under the blob's own subject,
// the one its releases and a write's adds run under, so it never overlaps
// them: a release of the blob runs before the conclude, and the accept finds
// the park gone, or after it, and removes the accepted blob. A part stored
// as stripes names stripes, and each is accepted the same way by a
// queue-space-stripe.accept under the stripe's subject (partQueue).

// errAcceptWaitExpired is a wait for a blob's or a stripe's accept that ran
// out of the accept wait.
var errAcceptWaitExpired = errors.New("multipartqueue: the parts' accepts did not finish in time")

// runAccept is queue-multipart-upload.accept: it queues, with its commit, a
// queue-space-shard.accept for each blob of the upload's parked parts and a
// queue-space-stripe.accept for each stripe of those stored as stripes
// (partAccepts), and marks a part with no blobs accepted. A session that is
// gone or completed has nothing to accept: an abort released its parts, and
// a Complete accepted them all. Its result is the number of accepts it
// queued.
func (q *Queue) runAccept(ctx context.Context, ex *taskrunner.Exec, t taskrunner.Task) ([]byte, error) {
	uploadID := t.Subject
	sess, err := q.multipart.GetSession(ctx, uploadID)
	if errors.Is(err, registry.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get session: %w", err)
	}
	if sess.State != registry.SessionOpen {
		return nil, nil
	}

	var parked []registry.MultipartPart
	after := 0
	for {
		parts, err := q.multipart.ListParkedParts(ctx, uploadID, after, acceptListPage)
		if err != nil {
			return nil, fmt.Errorf("list parked parts: %w", err)
		}
		if len(parts) == 0 {
			break
		}
		parked = append(parked, parts...)
		after = parts[len(parts)-1].PartNumber
	}
	for _, p := range parked {
		if len(p.BlobDigests) == 0 {
			st := registry.AcceptedEmptyPart(p)
			if err := ex.Write(ctx, st.SQL, st.Args...); err != nil {
				return nil, err
			}
		}
	}
	specs, err := q.partAccepts(ctx, sess.Space, parked)
	if err != nil {
		return nil, err
	}
	if _, err := ex.SubmitAll(ctx, specs); err != nil {
		return nil, err
	}
	return []byte(strconv.Itoa(len(specs))), nil
}

// acceptQueues are the queues a part's accepts run on, in the order the
// runner has them.
var acceptQueues = []string{spaceshardqueue.Name, spaceshardqueue.StripeName}

// partQueue is the queue the accepts of p's digests run on:
// queue-space-stripe for a part stored as stripes, whose digests name
// stripes, and queue-space-shard for a part of blobs.
func partQueue(p registry.MultipartPart) string {
	if len(p.StripeRecords) > 0 {
		return spaceshardqueue.StripeName
	}
	return spaceshardqueue.Name
}

// partDigests returns the digests parts name, by the queue their accepts run
// on (partQueue), each once: parts can share a blob or a stripe.
func partDigests(parts []registry.MultipartPart) map[string][]mh.Multihash {
	seen := map[string]bool{}
	digests := map[string][]mh.Multihash{}
	for _, p := range parts {
		queue := partQueue(p)
		for _, d := range p.BlobDigests {
			if k := queue + "/" + string(d); !seen[k] {
				seen[k] = true
				digests[queue] = append(digests[queue], d)
			}
		}
	}
	return digests
}

// partAccepts returns the accept of each blob and each stripe of parts in
// space that has none pending, on the queue of its kind.
func (q *Queue) partAccepts(ctx context.Context, space did.DID, parts []registry.MultipartPart) ([]taskrunner.Spec, error) {
	digests := partDigests(parts)
	var specs []taskrunner.Spec
	for _, queue := range acceptQueues {
		pending, err := q.blobs.AcceptSpecs(ctx, queue, space, digests[queue])
		if err != nil {
			return nil, fmt.Errorf("%s subjects with no accept pending: %w", queue, err)
		}
		specs = append(specs, pending...)
	}
	return specs, nil
}

// acceptRequested makes sure every part Complete names has its blobs, or
// its stripes, accepted on Forge. The upload's accept has been queueing its parts' blobs
// for acceptance while the client uploaded them; Complete queues the accept
// of each blob of the parts it names that are still parked and have none
// pending, after the
// response's headers have gone out, and then waits for each of those blobs'
// accepts, brought forward from any retry's backoff. It queues them and waits
// outside its own commit: the accepts' writes commit before Complete reads
// the parts again, and before the object's tree is assembled, which reads
// accepted blobs back through their locations.
// Parts the upload holds and Complete omits are left out: they are orphans of
// this completion. Then every named part must be accepted. One with a blob
// released since the request validated it is no longer the part the client
// named, and Complete fails with ErrInvalidPart; the client uploads it again.
// One whose accept failed for good fails the request, which clients retry.
// A part stored as stripes follows the same rules: one whose stripe the
// upload service did not accept has no park left, and is ErrInvalidPart.
// Accepts that do not finish within the accept wait, one waiting to retry
// among them, fail with ErrInProgress rather than hold the request past the
// client's read timeout.
func (q *Queue) acceptRequested(ctx context.Context, uploadID string, space did.DID, requested []registry.MultipartPart) error {
	expires := time.Now().Add(q.limits.AcceptWait)
	err := q.acceptAndWait(ctx, space, requested, expires)
	if errors.Is(err, taskrunner.ErrExpired) || errors.Is(err, errAcceptWaitExpired) ||
		(errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil) {
		q.completeDeferred.Add(ctx, 1)
		q.logger.Info("multipart completion deferred: the parts' accepts did not finish in time",
			zap.String("upload_id", uploadID))
		return ErrInProgress
	} else if err != nil {
		return fmt.Errorf("multipartqueue: accept parts: %w", err)
	}
	current, err := q.multipart.ListParts(ctx, uploadID)
	if err != nil {
		return fmt.Errorf("multipartqueue: list parts: %w", err)
	}
	byNum := make(map[int]registry.MultipartPart, len(current))
	for _, p := range current {
		byNum[p.PartNumber] = p
	}
	for _, rp := range requested {
		cur, ok := byNum[rp.PartNumber]
		if !ok || !sameDigests(cur.BlobDigests, rp.BlobDigests) {
			return ErrInvalidPart
		}
		if cur.State == registry.PartAccepted || len(cur.BlobDigests) == 0 {
			continue
		}
		parked, err := q.anyParked(ctx, space, cur)
		if err != nil {
			return err
		}
		if parked {
			return fmt.Errorf("multipartqueue: part %d is not accepted yet; retry", cur.PartNumber)
		}
		return ErrInvalidPart
	}
	return nil
}

// acceptAndWait queues the accept of each blob and each stripe of the parts
// Complete names that are still parked, committed at once, and waits for
// them, every step bounded by expires.
func (q *Queue) acceptAndWait(ctx context.Context, space did.DID, requested []registry.MultipartPart, expires time.Time) error {
	ctx, cancel := context.WithDeadline(ctx, expires)
	defer cancel()
	var parked []registry.MultipartPart
	for _, p := range requested {
		if p.State == registry.PartParked {
			parked = append(parked, p)
		}
	}
	specs, err := q.partAccepts(ctx, space, parked)
	if err != nil {
		return err
	}
	if _, err := q.runner.SubmitAll(ctx, specs); err != nil {
		return err
	}
	return q.awaitBlobAccepts(ctx, space, requested, expires)
}

// awaitBlobAccepts waits, until expires, for the pending accepts of the
// blobs and the stripes of parts in space to be over, making each due now
// first, on the queue of its kind. The space's accepts on a queue are
// brought forward by their subjects in one statement, which returns them
// and stops their being replaced, so each keeps its ID whatever another
// upload submits meanwhile. Other uploads' accepts in the
// space are due now already, so bringing them forward too changes nothing
// for them. An accept that fails and waits to retry is waited for through
// its retries: Complete succeeds if one of them does within the wait. A blob
// with two accepts, queued by two submitters that each found none pending,
// is waited for until either succeeds.
func (q *Queue) awaitBlobAccepts(ctx context.Context, space did.DID, parts []registry.MultipartPart, expires time.Time) error {
	type accepts struct {
		queue string
		ids   []taskrunner.TaskID
	}
	var waiting []accepts
	digests := partDigests(parts)
	for _, queue := range acceptQueues {
		if len(digests[queue]) == 0 {
			continue
		}
		due, err := q.blobs.ExpediteAccepts(ctx, queue, space)
		if err != nil {
			return fmt.Errorf("bring the %s accepts forward: %w", queue, err)
		}
		for _, d := range digests[queue] {
			if ids := due[spaceshardqueue.Subject(space, d)]; len(ids) > 0 {
				waiting = append(waiting, accepts{queue, ids})
			}
		}
	}

	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		first error
		slots = make(chan struct{}, acceptWaits)
	)
	for _, w := range waiting {
		slots <- struct{}{}
		wg.Add(1)
		go func() {
			defer func() { <-slots; wg.Done() }()
			err := q.blobs.AwaitAccepts(ctx, w.queue, w.ids)
			if errors.Is(err, context.DeadlineExceeded) && !time.Now().Before(expires) {
				err = errAcceptWaitExpired
			}
			if err != nil {
				mu.Lock()
				if first == nil {
					first = err
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return first
}

// anyParked reports whether any blob of p, or any stripe of a part stored
// as stripes, is still parked in space, its accept yet to succeed. A stripe
// is parked while its piece rows hold their put state.
func (q *Queue) anyParked(ctx context.Context, space did.DID, p registry.MultipartPart) (bool, error) {
	for _, d := range p.BlobDigests {
		if partQueue(p) == spaceshardqueue.StripeName {
			if q.pieces == nil {
				return false, errors.New("multipartqueue: a part stored as stripes, and no stripe store")
			}
			parks, err := q.pieces.ParkedStripe(ctx, space, d)
			if err != nil {
				return false, fmt.Errorf("multipartqueue: lookup stripe park: %w", err)
			}
			if len(parks) > 0 {
				return true, nil
			}
			continue
		}
		_, err := q.parks.GetPark(ctx, space, d)
		if err == nil {
			return true, nil
		}
		if !errors.Is(err, registry.ErrNotFound) {
			return false, fmt.Errorf("multipartqueue: lookup park: %w", err)
		}
	}
	return false, nil
}

// sameDigests reports whether a and b list the same digests in order.
func sameDigests(a, b []mh.Multihash) bool {
	return slices.EqualFunc(a, b, func(x, y mh.Multihash) bool { return bytes.Equal(x, y) })
}
