// Package bucketqueue runs the changes to a bucket's objects, as tasks on the
// bucket's subject, one at a time. A request's commit is a
// queue-bucket.commit-batch task it queues and waits for, which a worker
// lands together with the bucket's other queued commits; a task's own commit
// (a multipart Complete's) is a queue-bucket.commit sync child, run alone.
//
// What a write does depends on the bucket's state (its versioning decides
// the new version's id and what it supersedes), and every write rewrites
// the bucket's one root. A commit applies its changes to one transaction in
// turn, appends the catalog blocks to the bucket's log in one fsynced batch,
// and writes the root's advance and the rows it owes with the task. A change
// that fails on its own terms (a precondition, a missing version) fails only
// itself, with a *ChangeError in its result; the rest still apply. The slow
// part of a write, streaming its body and taking its references, happens in
// the request beforehand.
package bucketqueue

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/fil-forge/ucantone/did"
	"github.com/ipfs/go-cid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/zap"

	"github.com/fil-forge/ingot/blockstore"
	msbucket "github.com/fil-forge/ingot/bucket"
	"github.com/fil-forge/ingot/bucketauthority"
	"github.com/fil-forge/ingot/bucketop"
	"github.com/fil-forge/ingot/internal/authority"
	"github.com/fil-forge/ingot/internal/tracing"
	"github.com/fil-forge/ingot/mst"
	"github.com/fil-forge/ingot/queue/spacequeuelib"
	"github.com/fil-forge/ingot/queue/spaceshardqueue"
	"github.com/fil-forge/ingot/queue/spacestripequeue"
	"github.com/fil-forge/ingot/registry"
	"github.com/fil-forge/ingot/uploader"
	"github.com/fil-forge/libforge/taskrunner"
)

// Deps are what a Queue's tasks need.
type Deps struct {
	// Registry holds the buckets' state, their version seqs and the
	// writes' pending references.
	Registry registry.Registry
	// Txns opens a commit's transaction on a bucket's catalog.
	Txns *bucketop.Coordinator
	// Read reads the buckets' catalogs, for a close's and a delete's check
	// that the bucket is empty.
	Read blockstore.ReadStore
	// Log is the catalog log, which ships each bucket's sealed segments;
	// a delete releases them and removes the bucket's log.
	Log blockstore.Log
	// Sessions lists a bucket's multipart uploads, which a delete refuses.
	Sessions SessionLister
	// Remover releases a deleted bucket's catalog segments from its space.
	Remover uploader.BlobRemover
	// CatalogStripes removes the stripes a deleted bucket's catalog segments
	// and index blobs are stored as, each named on its segment's row. It is
	// wired whether or not the region codes, since rows written while it
	// coded name stripes. Nil fails the delete of a bucket whose rows name
	// any.
	CatalogStripes uploader.StripeUploader
	// CatalogPieces forgets the pieces of a catalog stripe once it is
	// removed. Optional.
	CatalogPieces registry.StripeStore
	// Buckets deletes a bucket's space.
	Buckets bucketauthority.BucketAuthority
	// Authority lends a delete's request authority to the tasks it drains.
	Authority *authority.Resolver
	// Blobs drains a deleted bucket's space of its blobs' releases.
	Blobs *spaceshardqueue.Queue
	// Stripes drains it of its stripes' releases.
	Stripes *spacestripequeue.Queue
	// ReleaseGrace is how long after a commit a blob it drops the last
	// claim on is released.
	ReleaseGrace time.Duration
	// BlobList is the sizes of the blob lists commits write; the zero value
	// for the default.
	BlobList msbucket.BlobListSizes
	// BatchCommits queues a commit that finds its bucket busy for a worker
	// to land with the bucket's other queued commits (Commit). It pays when
	// a commit's time is mostly its append, which a batch shares, and costs
	// when it is mostly the applying of its changes, which a batch does once
	// per commit and in turn. The worker is registered either way, to land
	// commits an instance that batched left queued.
	BatchCommits bool
	// Meter reports ingot.bucket.commit.duration. Optional.
	Meter metric.Meter
	// ShipRetryFirst is the first wait before a ship that could not be
	// queued is queued again; zero for a second.
	ShipRetryFirst time.Duration
	// ShipRetryMax bounds the doubling waits after it; zero for a minute.
	ShipRetryMax time.Duration
	// Logger defaults to a no-op logger.
	Logger *zap.Logger
}

// SessionLister lists a bucket's multipart uploads.
type SessionLister interface {
	ListSessions(ctx context.Context, bucket string, space did.DID) ([]registry.MultipartSession, error)
}

// Queue is the queue-bucket queue: every change to a bucket, its objects,
// its settings and its life, one at a time on the bucket's subject.
type Queue struct {
	runner         *taskrunner.Runner
	reg            registry.Registry
	txns           *bucketop.Coordinator
	read           blockstore.ReadStore
	log            blockstore.Log
	sessions       SessionLister
	remover        uploader.BlobRemover
	catalogStripes uploader.StripeUploader
	catalogPieces  registry.StripeStore
	buckets        bucketauthority.BucketAuthority
	proofs         *authority.Resolver
	blobs          *spaceshardqueue.Queue
	stripes        *spacestripequeue.Queue
	releaseGrace   time.Duration
	blobList       msbucket.BlobListSizes
	batchCommits   bool
	commitDuration metric.Float64Histogram
	logger         *zap.Logger
	ships          ships
	commits        inFlight
}

// inFlight counts, by bucket subject, the requests of this process that are
// in Commit. It is a hint for choosing how a commit runs and orders nothing:
// the bucket's lease does that, here and across processes.
type inFlight struct {
	mu sync.Mutex
	n  map[string]int
}

// enter counts one more commit on subject until done is called, and reports
// whether it found none there.
func (f *inFlight) enter(subject string) (alone bool, done func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.n == nil {
		f.n = map[string]int{}
	}
	alone = f.n[subject] == 0
	f.n[subject]++
	return alone, func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.n[subject]--; f.n[subject] == 0 {
			delete(f.n, subject)
		}
	}
}

// New returns the queue and registers the queue-bucket handlers with r.
// Call it before r starts.
func New(r *taskrunner.Runner, d Deps) (*Queue, error) {
	if d.Txns == nil {
		return nil, errors.New("bucketqueue: no catalog transactions")
	}
	q := &Queue{
		runner:         r,
		reg:            d.Registry,
		txns:           d.Txns,
		read:           d.Read,
		log:            d.Log,
		sessions:       d.Sessions,
		remover:        d.Remover,
		catalogStripes: d.CatalogStripes,
		catalogPieces:  d.CatalogPieces,
		buckets:        d.Buckets,
		proofs:         d.Authority,
		blobs:          d.Blobs,
		stripes:        d.Stripes,
		releaseGrace:   d.ReleaseGrace,
		blobList:       d.BlobList,
		batchCommits:   d.BatchCommits,
		commitDuration: newCommitDuration(d.Meter, d.Logger),
		logger:         d.Logger,
		ships:          ships{retryFirst: d.ShipRetryFirst, retryMax: d.ShipRetryMax},
	}
	if q.logger == nil {
		q.logger = zap.NewNop()
	}
	if q.ships.retryFirst == 0 {
		q.ships.retryFirst = defaultShipRetryFirst
	}
	if q.ships.retryMax == 0 {
		q.ships.retryMax = defaultShipRetryMax
	}
	if err := r.Handle(Name, CommitAction, q.runCommit); err != nil {
		return nil, err
	}
	// No retry policy: a commit that fails goes back to the request waiting
	// on it, which answers its client, and is never run again behind it.
	if err := r.HandleBatch(Name, CommitBatchAction, commitBatchLimit, q.runCommitBatch); err != nil {
		return nil, err
	}
	if err := q.registerAdmin(r); err != nil {
		return nil, err
	}
	if seals, ok := q.log.(SealReporter); ok {
		seals.OnSealed(q.QueueShip)
	}
	return q, nil
}

// Authority is what the tasks a commit spawns run with, captured from the
// request that queued it.
type Authority struct {
	// Release is the authority the releases of dropped claims remove their
	// blobs and stripes with.
	Release spacequeuelib.Authority
}

// Outcome is what a commit reports to the request that ran it.
type Outcome struct {
	// Versioning is the bucket's versioning state under the commit, which
	// decided its versions' ids: response shaping gates on it rather than
	// on the request's earlier read.
	Versioning registry.VersioningState
	// Results are the changes' outcomes, in order. A change that failed on
	// its own terms has its Err set.
	Results []ChangeResult
}

// commitBatchLimit is the most commits one transaction lands. A bucket's
// queue deeper than it drains in several.
const commitBatchLimit = 64

// Commit runs a queue-bucket.commit of changes to st's bucket in the request,
// in its turn among the bucket's tasks, and waits for it.
//
// With Deps.BatchCommits it instead queues a queue-bucket.commit-batch and
// waits for that: a worker lands it in one transaction with the bucket's
// other commits queued around it, each with its own result. Two kinds of
// commit still run alone in the request: one that stages many catalog blocks
// (batches), and one that finds no other request of this process committing
// to the bucket, which has nothing to share a transaction with and would
// only pay for the queue.
//
// The commit fails as a
// whole only for a reason that is not one change's: the bucket gone
// (bucketop.ErrBucketNotFound) or closing (ErrBucketClosing), or a storage
// error. A put whose reference expired as the commit wrote fails alone
// (registry.ErrReferenceExpired in its result).
//
// The worker reads catalog blocks that are only on the network with the
// authority of a request waiting on one of the batch's commits, which each
// lends for the space while it waits. A request whose store may not be
// borrowed (reqscope.Borrowable) lends none.
//
// A ctx with a deadline is the latest the commit may start
// (taskrunner.ErrExpired). If ctx ends first the commit is cancelled, unless a
// worker has started it, when it may still land.
func (q *Queue) Commit(ctx context.Context, st *registry.State, auth Authority, changes ...KeyChange) (_ Outcome, err error) {
	// The time a request spends on its commit, its wait for the bucket
	// included, measured the same whichever way the commit runs.
	start, path := time.Now(), commitInRequest
	defer func() {
		q.commitDuration.Record(context.WithoutCancel(ctx), time.Since(start).Seconds(), path)
	}()
	if !q.batchCommits {
		return q.commitWith(ctx, q.runner, st, auth, changes...)
	}
	alone, done := q.commits.enter(Subject(st.Space))
	defer done()
	if alone || !batches(changes) {
		return q.commitWith(ctx, q.runner, st, auth, changes...)
	}
	path = commitInBatch
	// The span covers the commit's wait for its turn as well as its run.
	ctx, span := tracing.Start(ctx, "bucket.commit")
	defer func() { tracing.End(span, err) }()
	raw, err := encodeCommit(ctx, st, auth, changes)
	if err != nil {
		return Outcome{}, err
	}
	// The worker's ctx carries no request for the append to capture the
	// ship's authority from.
	q.txns.CaptureShipAuthority(ctx, st.Space)
	// Nor any to read with the catalog blocks that are only on the network:
	// the worker borrows this request's while it waits.
	defer q.proofs.Lend(ctx, st.Space)()
	spec := q.bucketSpec(st.Space, CommitBatchAction, raw)
	if d, ok := ctx.Deadline(); ok {
		spec.Expires = &d
	}
	id, err := q.runner.Submit(ctx, spec)
	if err != nil {
		return Outcome{}, err
	}
	out, err := q.runner.Wait(ctx, Name, id)
	if err != nil {
		if ctx.Err() != nil {
			q.abandon(ctx, id)
		}
		return Outcome{}, err
	}
	return decodeCommit(ctx, out)
}

// The ways a request's commit runs, as ingot.bucket.commit.duration's path.
var (
	commitInRequest = metric.WithAttributes(attribute.String("path", "request"))
	commitInBatch   = metric.WithAttributes(attribute.String("path", "batch"))
)

// commitDurationBounds are the upper bounds, in seconds, of
// ingot.bucket.commit.duration: a commit on an idle bucket takes tens of
// milliseconds to about a second, and one that waits behind others many.
var commitDurationBounds = []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60}

// newCommitDuration returns the commit histogram on meter, or one that
// records nothing when meter is nil or refuses it.
func newCommitDuration(meter metric.Meter, logger *zap.Logger) metric.Float64Histogram {
	if meter == nil {
		return noop.Float64Histogram{}
	}
	h, err := meter.Float64Histogram("ingot.bucket.commit.duration", metric.WithUnit("s"),
		metric.WithDescription("Time a request spends on its commit to a bucket, from asking until it has landed or failed, its wait for the bucket's turn included"),
		metric.WithExplicitBucketBoundaries(commitDurationBounds...))
	if err != nil {
		if logger != nil {
			logger.Warn("commit duration metric not created", zap.Error(err))
		}
		return noop.Float64Histogram{}
	}
	return h
}

// abandon cancels a queued commit whose request has stopped waiting for it.
// The request's lend ends with its wait, so a worker reaching the commit
// later would have no authority to read a catalog block that is only on the
// network, and nobody is left to answer. A commit a worker has already
// started is not cancelled and may still land. The cancel is best effort,
// on a short time of its own since ctx has ended: a commit it misses runs
// and lands or fails on its own.
func (q *Queue) abandon(ctx context.Context, id taskrunner.TaskID) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), abandonTimeout)
	defer cancel()
	_ = q.runner.Cancel(ctx, Name, id)
}

// abandonTimeout bounds the cancel of a commit whose request has gone.
const abandonTimeout = 5 * time.Second

// CommitChild is Commit run as a child of the task ex runs, so the commit's
// writes land with the parent's.
func (q *Queue) CommitChild(ctx context.Context, ex *taskrunner.Exec, st *registry.State, auth Authority, changes ...KeyChange) (Outcome, error) {
	return q.commitWith(ctx, ex, st, auth, changes...)
}

// syncRunner runs a sync task: the runner, for a request, or a task's Exec,
// for a child.
type syncRunner interface {
	Run(ctx context.Context, s taskrunner.Spec) ([]byte, error)
}

// commitWith runs the commit through run and decodes its result.
func (q *Queue) commitWith(ctx context.Context, run syncRunner, st *registry.State, auth Authority, changes ...KeyChange) (Outcome, error) {
	raw, err := encodeCommit(ctx, st, auth, changes)
	if err != nil {
		return Outcome{}, err
	}
	out, err := run.Run(ctx, q.bucketSpec(st.Space, CommitAction, raw))
	if err != nil {
		return Outcome{}, err
	}
	return decodeCommit(ctx, out)
}

// encodeCommit encodes a commit task's arguments, with ctx's span for a
// worker to continue.
func encodeCommit(ctx context.Context, st *registry.State, auth Authority, changes []KeyChange) ([]byte, error) {
	args := BucketCommitTask{Bucket: st.Name, Changes: changes, Release: auth.Release, Trace: tracing.Carry(ctx)}
	var buf bytes.Buffer
	if err := args.MarshalCBOR(&buf); err != nil {
		return nil, fmt.Errorf("bucketqueue: encode commit: %w", err)
	}
	return buf.Bytes(), nil
}

// decodeCommit decodes a commit task's result, or returns the error the
// commit failed with as a whole (BucketCommitResult.Fail). The reads a worker
// made for the commit count as ctx's request's.
func decodeCommit(ctx context.Context, out []byte) (Outcome, error) {
	var res BucketCommitResult
	if err := res.UnmarshalCBOR(bytes.NewReader(out)); err != nil {
		return Outcome{}, fmt.Errorf("bucketqueue: decode commit result: %w", err)
	}
	tracing.AddReads(ctx, res.Reads)
	if res.Fail != "" {
		if err, ok := failErrors[res.Fail]; ok {
			return Outcome{}, err
		}
		return Outcome{}, fmt.Errorf("bucketqueue: commit failed: %s", res.Fail)
	}
	return Outcome{Versioning: registry.VersioningState(res.Versioning), Results: res.Results}, nil
}

// commitScope is one commit's state while its changes apply.
type commitScope struct {
	tx   *bucketop.Tx
	args *BucketCommitTask
}

// runCommit is queue-bucket.commit.
func (q *Queue) runCommit(ctx context.Context, ex *taskrunner.Exec, t taskrunner.Task) (_ []byte, err error) {
	var args BucketCommitTask
	if err := args.UnmarshalCBOR(bytes.NewReader(t.Args)); err != nil {
		return nil, taskrunner.Permanent(fmt.Errorf("decode commit: %w", err))
	}
	ctx, span := tracing.Start(ctx, "bucket.commit")
	defer func() { tracing.End(span, err) }()

	tx, err := q.txns.Begin(ctx, args.Bucket)
	if err != nil {
		if errors.Is(err, bucketop.ErrBucketNotFound) {
			return nil, taskrunner.Permanent(err)
		}
		return nil, err
	}
	defer tx.Discard()
	// A bucket recreated under the name lives in another space, and is not
	// the bucket the commit was queued for (bucketOn).
	if tx.State().Space.String() != t.Subject {
		return nil, taskrunner.Permanent(bucketop.ErrBucketNotFound)
	}
	if tx.State().Closing {
		return nil, ErrBucketClosing
	}
	res, err := q.applyAlone(ctx, &commitScope{tx: tx, args: &args})
	if err != nil {
		return nil, err
	}
	err = q.land(ctx, ex, tx, func(w registry.CommitWrites) error {
		if err := spaceshardqueue.QueueWrites(ctx, ex, w, args.Release); err != nil {
			return err
		}
		return spacestripequeue.QueueWrites(ctx, ex, w, args.Release)
	})
	if err != nil {
		return nil, err
	}
	return encodeResult(res)
}

// applyAlone applies the changes of a commit that runs alone, under a span
// named as a batched commit's is (applyTask), so the time a commit spends
// applying its changes reads the same on either path, apart from its append.
func (q *Queue) applyAlone(ctx context.Context, sc *commitScope) (_ BucketCommitResult, err error) {
	ctx, span := tracing.Start(ctx, "bucket.commit.apply")
	defer func() { tracing.End(span, err) }()
	return q.applyChanges(ctx, sc)
}

// applyChanges applies sc's commit's changes to its transaction in turn. A
// change that fails on its own terms leaves the transaction as it found it
// and reports in its result. Any other error fails the commit, and leaves
// the transaction wherever the failed change left it.
func (q *Queue) applyChanges(ctx context.Context, sc *commitScope) (BucketCommitResult, error) {
	tx := sc.tx
	res := BucketCommitResult{Versioning: string(tx.State().Versioning), Results: make([]ChangeResult, len(sc.args.Changes))}
	for i, ch := range sc.args.Changes {
		mark := tx.Mark()
		r, root, err := q.applyChange(ctx, sc, ch)
		if err != nil {
			ce, ok := changeError(err)
			if !ok {
				return BucketCommitResult{}, err
			}
			tx.Restore(mark)
			res.Results[i] = ChangeResult{Err: ce}
			continue
		}
		if root.Defined() {
			tx.Advance(root)
		}
		res.Results[i] = r
	}
	return res, nil
}

// land appends tx's blocks to the bucket's log and writes, with the task ex
// runs, the root's advance and the rows the commit owes. queue queues what
// the writes owe the space queues: the releases of the claims the commit
// dropped, and the cancels of the expiries its claims take over. A
// transaction that changed nothing lands nothing.
func (q *Queue) land(ctx context.Context, ex *taskrunner.Exec, tx *bucketop.Tx, queue func(registry.CommitWrites) error) error {
	appended, ok, err := tx.Append(ctx)
	if err != nil || !ok {
		return err
	}
	w, err := q.reg.RootCommitWrites(ctx, tx.State().Name, appended.Expect, appended.Next, appended.Commit, appended.GC)
	if err != nil {
		return err
	}
	// The writes list what they owe by kind, and each kind's queue
	// queues its own.
	if err := w.Apply(ctx, ex); err != nil {
		return err
	}
	if err := queue(w); err != nil {
		return err
	}
	return q.queueAwaitedShip(ctx, ex, tx.State())
}

// encodeResult encodes a commit task's result.
func encodeResult(res BucketCommitResult) ([]byte, error) {
	var buf bytes.Buffer
	if err := res.MarshalCBOR(&buf); err != nil {
		return nil, fmt.Errorf("encode commit result: %w", err)
	}
	return buf.Bytes(), nil
}

// runCommitBatch is queue-bucket.commit-batch: the bucket's queued commits,
// oldest first, landed as one. It applies each task's changes in turn to one
// transaction, then appends and advances the root once, so the batch costs
// one fsync and one set of writes however many commits it holds. Each task
// gets its own result, as if it had run alone after the ones before it.
//
// A task that fails, fails alone: the transaction returns to where the task
// found it and the rest still land. The batch fails as a whole when nothing
// can land: the transaction cannot open, or the append or its writes fail.
func (q *Queue) runCommitBatch(ctx context.Context, ex *taskrunner.Exec, tasks []taskrunner.Task) (_ []taskrunner.Outcome, err error) {
	ctx, span := tracing.Start(ctx, "bucket.commit_batch")
	defer func() { tracing.End(span, err) }()

	out := make([]taskrunner.Outcome, len(tasks))
	args := make([]*BucketCommitTask, len(tasks))
	bucket := ""
	for i, t := range tasks {
		var a BucketCommitTask
		if err := a.UnmarshalCBOR(bytes.NewReader(t.Args)); err != nil {
			out[i].Err = taskrunner.Permanent(fmt.Errorf("decode commit: %w", err))
			continue
		}
		if bucket == "" {
			bucket = a.Bucket
		}
		// A subject is one bucket's space, so its commits name one bucket.
		if a.Bucket != bucket {
			out[i].Err = taskrunner.Permanent(fmt.Errorf("commit of bucket %q queued with %q's", a.Bucket, bucket))
			continue
		}
		args[i] = &a
	}
	// failAll answers every commit with the reason none of them can run.
	failAll := func(fail string) ([]taskrunner.Outcome, error) {
		raw, err := encodeResult(BucketCommitResult{Fail: fail})
		if err != nil {
			return nil, err
		}
		for i := range out {
			if args[i] != nil {
				out[i].Result = raw
			}
		}
		return out, nil
	}
	if bucket == "" {
		return out, nil
	}

	// A reference that expires between a put's check of it and the batch's
	// writes fails the writes for every commit. The batch runs again from
	// the start, and the put's check then fails that put alone. Nothing of
	// the failed round is left but catalog blocks no root names. Each round
	// that fails this way leaves one put fewer whose reference can expire
	// under the next, so a round for each commit and one more always ends
	// with the others landed.
	for round := 1; ; round++ {
		err := q.landBatch(ctx, ex, tasks, args, out, failAll)
		if round <= len(tasks) && errors.Is(err, registry.ErrReferenceExpired) && ctx.Err() == nil {
			continue
		}
		if err != nil {
			return nil, err
		}
		return out, nil
	}
}

// commitBatchMaxBlobs is the most blobs a put's body lists for its commit to
// land in a batch. A commit stages a block for each stripe's record and for
// each extent of the blob list, so one of this size stages at most twice as
// many, and commitBatchLimit of them stay well inside what one append to the
// catalog log holds (logstore.ErrBatchTooLarge).
const commitBatchMaxBlobs = 512

// batches reports whether a commit of changes lands in a batch with the
// bucket's other queued commits. One that stages many catalog blocks runs
// alone instead, as it did before commits were batched: a commit of several
// changes (a DeleteObjects names up to a thousand keys), and a put of a body
// of more than commitBatchMaxBlobs blobs. A batch of those would outgrow one
// append, which would fail every commit in it.
func batches(changes []KeyChange) bool {
	if len(changes) != 1 {
		return false
	}
	put := changes[0].Put
	return put == nil || len(put.Blobs) <= commitBatchMaxBlobs
}

// landBatch applies the commits of tasks that decoded (args) to one
// transaction and lands it, setting each one's outcome in out.
func (q *Queue) landBatch(ctx context.Context, ex *taskrunner.Exec, tasks []taskrunner.Task, args []*BucketCommitTask, out []taskrunner.Outcome, failAll func(string) ([]taskrunner.Outcome, error)) error {
	tx, err := q.txns.Begin(ctx, args[firstCommit(args)].Bucket)
	if err != nil {
		if errors.Is(err, bucketop.ErrBucketNotFound) {
			_, err = failAll(FailBucketNotFound)
		}
		return err
	}
	defer tx.Discard()
	// A bucket recreated under the name lives in another space, and is not
	// the bucket the commits were queued for (bucketOn).
	if tx.State().Space.String() != tasks[0].Subject {
		_, err := failAll(FailBucketNotFound)
		return err
	}
	if tx.State().Closing {
		_, err := failAll(FailBucketClosing)
		return err
	}
	// A catalog block that is only on the network is read with the authority
	// of a request waiting on one of the commits, lent for the space.
	if ctx, err = q.proofs.WithProofs(ctx, tx.State().Space); err != nil {
		return err
	}

	// dropped is where each task's drops end in the transaction's list, which
	// decides whose authority each release runs with.
	dropped := make([]int, len(tasks))
	for i := range tasks {
		dropped[i] = len(tx.Drops())
		if args[i] == nil {
			continue
		}
		mark := tx.Mark()
		raw, err := q.applyTask(ctx, tx, args[i])
		if err != nil {
			// A worker that lost its lease stops, rather than fail every
			// commit left in turn.
			if ctx.Err() != nil {
				return err
			}
			tx.Restore(mark)
			out[i] = taskrunner.Outcome{Err: err}
			continue
		}
		out[i] = taskrunner.Outcome{Result: raw}
		dropped[i] = len(tx.Drops())
	}

	return q.land(ctx, ex, tx, func(w registry.CommitWrites) error {
		return queueBatchWrites(ctx, ex, w, tx.Drops(), dropped, args)
	})
}

// firstCommit is the index of the first commit that decoded.
func firstCommit(args []*BucketCommitTask) int {
	for i, a := range args {
		if a != nil {
			return i
		}
	}
	return 0
}

// applyTask applies one commit of a batch to the batch's transaction and
// returns its result. Its span continues the request's that queued it, and
// links to the batch's, where the append is; its reads are counted for the
// request.
func (q *Queue) applyTask(ctx context.Context, tx *bucketop.Tx, args *BucketCommitTask) (_ []byte, err error) {
	ctx, span := tracing.StartLinked(tracing.WithReadCounts(tracing.Resume(ctx, args.Trace)), "bucket.commit.apply", ctx)
	defer func() { tracing.End(span, err) }()
	res, err := q.applyChanges(ctx, &commitScope{tx: tx, args: args})
	if err != nil {
		return nil, err
	}
	res.Reads = tracing.ReadCounts(ctx)
	return encodeResult(res)
}

// queueBatchWrites queues what a batch's writes owe the space queues. Each
// release runs with the authority of the commit that dropped the claim: of
// drops, task i dropped those from where task i-1's end to dropped[i]. When
// several commits dropped claims on one blob, the last of them left it
// unclaimed, and its release is that commit's. The cancels of the expiries
// the batch's claims take over need no authority and are queued once.
func queueBatchWrites(ctx context.Context, ex *taskrunner.Exec, w registry.CommitWrites, drops []registry.ClaimDrop, dropped []int, args []*BucketCommitTask) error {
	key := func(space did.DID, digest []byte) string { return space.String() + "\x00" + string(digest) }
	owner := map[string]int{}
	from := 0
	for i, to := range dropped {
		for _, d := range drops[from:to] {
			owner[key(d.Space, d.Digest)] = i
		}
		from = to
	}
	owed := make([]registry.CommitWrites, len(args))
	for _, r := range w.Releases {
		i, ok := owner[key(r.Space, r.Digest)]
		if !ok {
			return fmt.Errorf("release of %x in %s follows from no commit's drop", []byte(r.Digest), r.Space)
		}
		owed[i].Releases = append(owed[i].Releases, r)
	}
	for _, r := range w.StripeReleases {
		i, ok := owner[key(r.Space, r.Digest)]
		if !ok {
			return fmt.Errorf("release of stripe %x in %s follows from no commit's drop", []byte(r.Digest), r.Space)
		}
		owed[i].StripeReleases = append(owed[i].StripeReleases, r)
	}
	for i, o := range owed {
		if len(o.Releases) == 0 && len(o.StripeReleases) == 0 {
			continue
		}
		if err := spaceshardqueue.QueueWrites(ctx, ex, o, args[i].Release); err != nil {
			return err
		}
		if err := spacestripequeue.QueueWrites(ctx, ex, o, args[i].Release); err != nil {
			return err
		}
	}
	cancels := registry.CommitWrites{Expiries: w.Expiries, StripeExpiries: w.StripeExpiries}
	if err := spaceshardqueue.QueueWrites(ctx, ex, cancels, spacequeuelib.Authority{}); err != nil {
		return err
	}
	return spacestripequeue.QueueWrites(ctx, ex, cancels, spacequeuelib.Authority{})
}

// applyChange applies one change to the commit's transaction and returns its
// result and the root it leaves, or cid.Undef when it changed nothing.
func (q *Queue) applyChange(ctx context.Context, sc *commitScope, ch KeyChange) (ChangeResult, cid.Cid, error) {
	switch {
	case ch.Put != nil:
		return q.applyPut(ctx, sc, ch.Key, ch.Put)
	case ch.Delete != nil:
		return q.applyDelete(ctx, sc, ch.Key, ch.Delete)
	case ch.SetAttributes != nil:
		root, err := q.applySetAttributes(ctx, sc, ch.Key, ch.SetAttributes)
		return ChangeResult{}, root, err
	}
	return ChangeResult{}, cid.Undef, taskrunner.Permanent(fmt.Errorf("change to %q sets nothing", ch.Key))
}

// applyDelete removes the version d names, or the key's current one as the
// bucket's versioning state says: a delete marker when versioning is
// configured, the key when it is not.
func (q *Queue) applyDelete(ctx context.Context, sc *commitScope, key string, d *DeleteChange) (ChangeResult, cid.Cid, error) {
	if d.HasETag {
		etag, exists, err := q.currentETagIn(ctx, sc.tx, key)
		if err != nil {
			return ChangeResult{}, cid.Undef, err
		}
		if !exists || !etagsEqual(d.ETag, etag) {
			return ChangeResult{}, cid.Undef, preconditionFailed("")
		}
	}
	if d.VersionID != "" {
		return q.applyDeleteVersion(ctx, sc, key, d.VersionID, d.Pre)
	}
	if !sc.tx.State().Versioning.Configured() {
		root, err := q.applyDeleteKey(ctx, sc, key, d.Pre)
		return ChangeResult{}, root, err
	}
	marker := &PutChange{
		Manifest:  deleteMarkerManifest(key),
		DeletePre: d.Pre,
	}
	r, root, err := q.applyPut(ctx, sc, key, marker)
	r.DeleteMarker = true
	return r, root, err
}

// putPreCheck returns the check a put runs against the version it would
// supersede (nil when the key is new): a delete marker's delete
// preconditions, a Complete's If-Match and If-None-Match, or a PutObject's.
func (q *Queue) putPreCheck(_ context.Context, p *PutChange) (func(superseded *msbucket.ObjectManifest) error, error) {
	return func(superseded *msbucket.ObjectManifest) error {
		// A delete-marker current means "no object" for precondition
		// purposes.
		oldETag, oldExists := "", false
		if superseded != nil && !superseded.DeleteMarker {
			oldETag, oldExists = superseded.QuotedETag(), true
		}
		switch {
		case p.DeletePre != nil:
			if !oldExists {
				return nil
			}
			return p.DeletePre.check(superseded)
		case p.Completes:
			if p.HasIfMatch {
				if !oldExists {
					return errNoSuchKey
				}
				if !etagsEqual(p.IfMatch, oldETag) {
					return preconditionFailed("")
				}
			}
			if p.HasIfNoneMatch && oldExists {
				return preconditionFailed("")
			}
			return nil
		}
		// A PutObject's If-None-Match is "*", and it carries at most one of
		// the two; the request checked both.
		switch {
		case p.HasIfNoneMatch && oldExists:
			return preconditionFailed(ConditionIfNoneMatch)
		case p.HasIfMatch && !oldExists:
			return errNoSuchKey
		case p.HasIfMatch && p.IfMatch != strings.Trim(oldETag, `"`):
			return preconditionFailed(ConditionIfMatch)
		}
		return nil
	}, nil
}

// deleteMarkerManifest is the manifest of a delete marker for key: no body,
// and no claims.
func deleteMarkerManifest(key string) *msbucket.ObjectManifest {
	return &msbucket.ObjectManifest{Key: key, Created: time.Now().Unix(), DeleteMarker: true}
}

// currentETagIn returns the ETag of key's current version as the commit's
// transaction sees it, and whether there is one: a delete marker current is
// none.
func (q *Queue) currentETagIn(ctx context.Context, tx *bucketop.Tx, key string) (string, bool, error) {
	st := tx.State()
	if !st.Root.Defined() {
		return "", false, nil
	}
	valCid, err := tx.LoadTree().Get(ctx, key)
	if errors.Is(err, mst.ErrNotFound) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("mst get: %w", err)
	}
	var val msbucket.ObjectValue
	if err := tx.Get(ctx, st.Space, valCid, &val); err != nil {
		return "", false, fmt.Errorf("load value: %w", err)
	}
	mf := val.Manifest
	if val.Leaf != nil {
		var em msbucket.EnvelopedManifest
		if err := tx.Get(ctx, st.Space, val.Leaf.Current.Manifest, &em); err != nil {
			return "", false, fmt.Errorf("load manifest: %w", err)
		}
		mf = em.Manifest
	}
	if mf.DeleteMarker {
		return "", false, nil
	}
	return mf.QuotedETag(), true, nil
}
