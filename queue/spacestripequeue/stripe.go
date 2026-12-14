package spacestripequeue

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/fil-forge/ucantone/did"
	"github.com/google/uuid"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
	"go.opentelemetry.io/otel/attribute"
	"go.uber.org/zap"

	msbucket "github.com/fil-forge/ingot/bucket"
	"github.com/fil-forge/ingot/internal/tracing"
	"github.com/fil-forge/ingot/queue/spacequeuelib"
	"github.com/fil-forge/ingot/registry"
	"github.com/fil-forge/ingot/uploader"
	"github.com/fil-forge/libforge/taskrunner"
)

// addPiecesKey carries a stripe's parked pieces to its add, which runs in
// the caller's goroutine. A piece's put invocation embeds derived signer
// keys, so it is never stored in the task's arguments.
type addPiecesKey struct{}

// Add runs a queue-space-stripe.add for the stripe s of a write to
// bucket in space, and returns the reference it took. pieces are the
// stripe's pieces in slot order, each sent to its node and parked under the
// digest hashed on the way, and s is the link of the record those digests
// give. size is the byte count the stripe stores.
//
// The add takes the reference to s before it concludes the pieces' puts, and
// succeeds only when the /stripe/accept receipt is a success that names s.
// Each piece is then recorded where the receipt locates it. When the space
// already held s, those are the pieces it held, and the ones this write sent
// expire on their nodes. A failed add may have taken its reference and sent
// the stripe's conclude: the reference is dropped at once rather than at its
// deadline, and the release that follows removes whatever the upload service
// holds of the stripe.
func (q *Queue) Add(ctx context.Context, space did.DID, bucket string, s cid.Cid, size int64, pieces []uploader.UploadedBlob, release ReleaseTask) (taskrunner.TaskID, error) {
	return q.add(ctx, space, s.Hash(), pieces, AddTask{Bucket: bucket, Size: size, Release: release})
}

// Park runs a queue-space-stripe.add for the stripe s of a multipart part
// written to bucket in space, and returns the reference it took. It is Add
// with the pieces left parked: the add concludes nothing and stores each
// piece's put state, for the stripe's queue-space-stripe.accept to conclude
// (AcceptSpec). When the space already holds s or has it parked, what it has
// stands, and the pieces this write sent expire on their nodes: a stripe has
// no abort.
func (q *Queue) Park(ctx context.Context, space did.DID, bucket string, s cid.Cid, size int64, pieces []uploader.UploadedBlob, release ReleaseTask) (taskrunner.TaskID, error) {
	return q.add(ctx, space, s.Hash(), pieces, AddTask{Park: true, Bucket: bucket, Size: size, Release: release})
}

// Pin runs a queue-space-stripe.add for a same-space copy of a body that
// lists the stripe s, written to bucket in space, and returns the reference
// it took. The copy sends nothing: the add takes the reference while the
// stripe's pieces are located, and fails with ErrStripeGone when they are
// not. It runs on the stripe's subject, so a release of s either runs first,
// and the copy finds it gone, or finds the copy's reference and leaves it.
func (q *Queue) Pin(ctx context.Context, space did.DID, bucket string, s cid.Cid, release ReleaseTask) (taskrunner.TaskID, error) {
	return q.add(ctx, space, s.Hash(), nil, AddTask{Pin: true, Bucket: bucket, Release: release})
}

// add runs the add task args of the stripe whose record's multihash is
// digest, and returns the reference the add took, which is its task's ID. An
// add that waited spacequeuelib.DefaultAddWait for a release of the stripe
// fails with spacequeuelib.ErrBusy.
func (q *Queue) add(ctx context.Context, space did.DID, digest multihash.Multihash, pieces []uploader.UploadedBlob, args AddTask) (taskrunner.TaskID, error) {
	var buf bytes.Buffer
	if err := args.MarshalCBOR(&buf); err != nil {
		return uuid.Nil, fmt.Errorf("encode add: %w", err)
	}
	expires := time.Now().Add(spacequeuelib.DefaultAddWait)
	id, _, err := q.tasks.RunTask(context.WithValue(ctx, addPiecesKey{}, pieces), taskrunner.Spec{
		Queue:   Name,
		Subject: spacequeuelib.Subject(space, digest),
		Action:  spacequeuelib.AddAction,
		Args:    buf.Bytes(),
		Expires: &expires,
	})
	if err != nil {
		q.DropRefsNow(ctx, space, []taskrunner.TaskID{id}, []multihash.Multihash{digest})
		if errors.Is(err, taskrunner.ErrExpired) {
			// A release of the stripe ran, or waited to retry, past the limit.
			return uuid.Nil, spacequeuelib.ErrBusy
		}
		return uuid.Nil, err
	}
	return id, nil
}

// runAdd is queue-space-stripe.add: it takes the write's pending reference
// to the stripe (spacequeuelib.TakePendingRef) and concludes the stripe, whose
// pieces went to their nodes as the body arrived, traced as a stripe.upload
// span, listing where the receipt locates each piece. The intent and the
// piece rows commit, with the write's reference and its expiry, at a
// checkpoint before the conclude is sent, so the release that follows a
// failed add removes the stripe. A stripe the space holds already is
// concluded all the same: the upload service accepts none of the new pieces
// and the receipt locates the ones it holds. An add that parks takes the
// reference and parks the stripe instead (park), and one that pins takes it
// on a stripe the space holds (Pin).
func (q *Queue) runAdd(ctx context.Context, ex *taskrunner.Exec, t taskrunner.Task) (_ []byte, err error) {
	space, digest, err := spacequeuelib.ParseSubject(t.Subject)
	if err != nil {
		return nil, taskrunner.Permanent(err)
	}
	var args AddTask
	if err := args.UnmarshalCBOR(bytes.NewReader(t.Args)); err != nil {
		return nil, taskrunner.Permanent(fmt.Errorf("decode add: %w", err))
	}
	if args.Pin {
		return nil, q.pin(ctx, ex, t, space, digest, args)
	}
	pieces, _ := ctx.Value(addPiecesKey{}).([]uploader.UploadedBlob)
	if len(pieces) == 0 {
		// The caller that held the pieces has gone.
		return nil, taskrunner.Permanent(fmt.Errorf("add of stripe %x: no pieces", digest))
	}
	if q.stripes == nil {
		return nil, taskrunner.Permanent(fmt.Errorf("add of stripe %x: no stripe uploader", digest))
	}
	if err := spacequeuelib.TakePendingRef(ctx, ex, t, space, digest, &args.Release); err != nil {
		return nil, err
	}
	if args.Park {
		return nil, q.park(ctx, ex, space, digest, args, pieces)
	}
	ctx, span := tracing.Start(ctx, "stripe.upload",
		attribute.Int("ingot.stripe.pieces", len(pieces)),
		attribute.Int64("ingot.stripe.bytes", args.Size),
	)
	defer func() { tracing.End(span, err) }()
	digests := make([]multihash.Multihash, len(pieces))
	for slot, p := range pieces {
		digests[slot] = p.Digest
	}
	if err := spacequeuelib.Write(ctx, ex, registry.StripeStarted(spacequeuelib.Intent(space, digest, args.Bucket, args.Size, registry.IntentUploading), digests)...); err != nil {
		return nil, err
	}
	if err := ex.Checkpoint(ctx); err != nil {
		return nil, err
	}
	s, locations, err := q.stripes.ConcludeStripe(ctx, pieces)
	if err != nil {
		return nil, fmt.Errorf("conclude stripe: %w", err)
	}
	located, err := locatedPieces(digest, pieces, s, locations)
	if err != nil {
		return nil, err
	}
	return nil, spacequeuelib.Write(ctx, ex, registry.StripeAccepted(space, digest, located)...)
}

// locatedPieces checks the /stripe/accept receipt of a conclude of pieces,
// the pieces of the stripe whose record's multihash is digest. The receipt
// names the stripe s and gives locations: it must name the stripe that was
// concluded and locate every piece. locatedPieces returns each piece where
// the receipt locates it.
func locatedPieces(digest multihash.Multihash, pieces []uploader.UploadedBlob, s cid.Cid, locations []uploader.BlobLocation) ([]registry.StripePiece, error) {
	if want := msbucket.StripeLink(digest); s != want {
		return nil, fmt.Errorf("conclude stripe %s: the receipt names stripe %s", want, s)
	}
	if len(locations) != len(pieces) {
		return nil, fmt.Errorf("conclude stripe %s: the receipt locates %d of %d pieces", s, len(locations), len(pieces))
	}
	located := make([]registry.StripePiece, len(pieces))
	for slot, loc := range locations {
		located[slot] = registry.StripePiece{Slot: slot, Digest: pieces[slot].Digest, Provider: loc.Provider, URL: loc.URL}
	}
	return located, nil
}

// runAccept is queue-space-stripe.accept: it concludes the stripe its
// subject names, if it is still parked, from the put state its park stored,
// and marks accepted, with its commit, the parts of the space's open
// sessions the stripe completes. A stripe whose pieces are all located needs
// nothing concluded. One with no park has been released, or its accept has
// failed for good, and its parts are left parked. So is a parked stripe
// nothing in the space references any more: its release removes it instead.
//
// A stripe the upload service does not accept (uploader.ErrStripeNotAccepted)
// never will be: concluding again gets the same answer. The accept clears
// the park's put state, outside its commit, and fails for good. The stripe's
// parts stay parked with no park behind them, for the part uploaded again to
// park its own pieces over the rows. The stripe's intent and rows stay for
// the release that follows. Any other failure is retried
// (spacequeuelib.AcceptRetry).
func (q *Queue) runAccept(ctx context.Context, ex *taskrunner.Exec, t taskrunner.Task) (_ []byte, err error) {
	space, digest, err := spacequeuelib.ParseSubject(t.Subject)
	if err != nil {
		return nil, taskrunner.Permanent(err)
	}
	if q.stripes == nil || q.pieces == nil {
		return nil, taskrunner.Permanent(fmt.Errorf("accept of stripe %x: no stripe uploader or no stripe store", digest))
	}
	ctx, span := tracing.Start(ctx, "stripe.conclude")
	defer func() { tracing.End(span, err) }()

	var writes []registry.Statement
	if held, err := q.pieces.StripePieces(ctx, space, digest); err != nil {
		return nil, fmt.Errorf("lookup stripe pieces: %w", err)
	} else if !stripeLocated(held) {
		parks, err := q.pieces.ParkedStripe(ctx, space, digest)
		if err != nil {
			return nil, fmt.Errorf("lookup stripe park: %w", err)
		}
		if len(parks) == 0 {
			return nil, nil
		}
		if n, err := q.claims.CountReferences(ctx, space, digest, uuid.Nil); err != nil {
			return nil, fmt.Errorf("count references: %w", err)
		} else if n == 0 {
			return nil, nil
		}
		pieces, err := parkedPieces(parks)
		if err != nil {
			return nil, err
		}
		cctx, cancel := context.WithTimeout(ctx, spacequeuelib.DefaultConcludeTimeout)
		s, locations, err := q.stripes.ConcludeStripe(cctx, pieces)
		cancel()
		q.concluded(ctx, err)
		if errors.Is(err, uploader.ErrStripeNotAccepted) {
			// Only the park this attempt concluded: were the attempt to
			// outlive its lease, a part uploaded again meanwhile has parked
			// pieces of its own, which stay. The task fails, so the drop
			// commits at a checkpoint.
			addTasks := make([][]byte, len(parks))
			for i, park := range parks {
				addTasks[i] = park.AddTask
			}
			if werr := spacequeuelib.Write(ctx, ex, registry.StripeParkDropped(space, digest, addTasks)); werr != nil {
				return nil, werr
			}
			if cerr := ex.Checkpoint(ctx); cerr != nil {
				return nil, cerr
			}
			q.logger.Warn("parked stripe lost: the upload service did not accept it; its parts must be uploaded again",
				zap.Stringer("space", space), zap.String("stripe", hex.EncodeToString(digest)), zap.Error(err))
			return nil, taskrunner.Permanent(fmt.Errorf("conclude stripe: %w", err))
		}
		if err != nil {
			return nil, fmt.Errorf("conclude stripe: %w", err)
		}
		located, err := locatedPieces(digest, pieces, s, locations)
		if err != nil {
			return nil, err
		}
		span.SetAttributes(attribute.Int("ingot.stripe.pieces", len(pieces)))
		writes = registry.StripeAccepted(space, digest, located)
	}
	return nil, spacequeuelib.Write(ctx, ex, append(writes, registry.AcceptedStripeParts(space, digest)...)...)
}

// parkedPieces are the pieces a stripe's park left on their nodes, in slot
// order, ready to conclude.
func parkedPieces(parks []registry.StripePark) ([]uploader.UploadedBlob, error) {
	pieces := make([]uploader.UploadedBlob, len(parks))
	for i, park := range parks {
		addTask, err := cid.Cast(park.AddTask)
		if err != nil {
			return nil, fmt.Errorf("decode stripe park add task: %w", err)
		}
		acceptTask, err := cid.Cast(park.AcceptTask)
		if err != nil {
			return nil, fmt.Errorf("decode stripe park accept task: %w", err)
		}
		pieces[i] = uploader.UploadedBlob{
			Digest:        park.Digest,
			Size:          park.Size,
			AddTask:       addTask,
			AcceptTask:    acceptTask,
			PutInvocation: park.PutInvocation,
		}
	}
	return pieces, nil
}

// park records a part's stripe for its accept to conclude, with no
// network call, so its rows all commit with the add. A stripe the space
// holds needs no park, and one it has parked keeps the park it has: either
// way only the intent is written, and the pieces this write sent are left to
// expire on their nodes, since a stripe has no abort. Otherwise each piece's
// put state is listed, traced as a stripe.park span. The add runs under the
// stripe's subject, so no other write parks the same stripe meanwhile.
func (q *Queue) park(ctx context.Context, ex *taskrunner.Exec, space did.DID, digest multihash.Multihash, args AddTask, pieces []uploader.UploadedBlob) (err error) {
	if q.pieces == nil {
		return taskrunner.Permanent(fmt.Errorf("park of stripe %x: no stripe store", digest))
	}
	held, err := q.pieces.StripePieces(ctx, space, digest)
	if err != nil {
		return fmt.Errorf("lookup stripe pieces: %w", err)
	}
	if stripeLocated(held) {
		return spacequeuelib.Write(ctx, ex, registry.IntentPut(spacequeuelib.Intent(space, digest, args.Bucket, args.Size, registry.IntentAccepted)))
	}
	standing, err := q.pieces.ParkedStripe(ctx, space, digest)
	if err != nil {
		return fmt.Errorf("lookup stripe park: %w", err)
	}
	if len(standing) > 0 {
		return spacequeuelib.Write(ctx, ex, registry.IntentPut(spacequeuelib.Intent(space, digest, args.Bucket, args.Size, registry.IntentParked)))
	}
	ctx, span := tracing.Start(ctx, "stripe.park",
		attribute.Int("ingot.stripe.pieces", len(pieces)),
		attribute.Int64("ingot.stripe.bytes", args.Size),
	)
	defer func() { tracing.End(span, err) }()
	parks := make([]registry.StripePark, len(pieces))
	for slot, p := range pieces {
		parks[slot] = registry.StripePark{
			Slot:          slot,
			Digest:        p.Digest,
			Size:          p.Size,
			AddTask:       p.AddTask.Bytes(),
			AcceptTask:    p.AcceptTask.Bytes(),
			PutInvocation: p.PutInvocation,
		}
	}
	return spacequeuelib.Write(ctx, ex, registry.StripeParked(spacequeuelib.Intent(space, digest, args.Bucket, args.Size, registry.IntentParked), parks)...)
}

// pin takes the pending reference of the pin t to a stripe the space holds.
func (q *Queue) pin(ctx context.Context, ex *taskrunner.Exec, t taskrunner.Task, space did.DID, digest multihash.Multihash, args AddTask) error {
	pieces, err := q.pieces.StripePieces(ctx, space, digest)
	if err != nil {
		return fmt.Errorf("lookup stripe pieces: %w", err)
	}
	if !stripeLocated(pieces) {
		return ErrStripeGone
	}
	return spacequeuelib.TakePendingRef(ctx, ex, t, space, digest, &args.Release)
}

// stripeLocated reports whether a stripe's piece rows say the space holds
// it: there are rows, and a receipt has located every one.
func stripeLocated(pieces []registry.StripePiece) bool {
	for _, p := range pieces {
		if p.URL == "" {
			return false
		}
	}
	return len(pieces) > 0
}

// runRelease is queue-space-stripe.release: it has the upload service
// remove one stripe from one space, unless something in the space still
// references it or an earlier release has removed it
// (spacequeuelib.NeedsRelease). The crypto-shred goes first
// (spacequeuelib.ShredParams), so a stripe nothing references becomes
// unreadable at once.
//
// The upload service drops the record and has each node release its piece.
// It answers a stripe it does not hold with success, so a stripe whose
// conclude never arrived or failed is released the same way, and its
// allocations expire on their nodes. So is a parked stripe. A stripe has no
// location or cached copy, and its park is on its piece rows, so those rows
// and its intent are all that go with the task's commit.
func (q *Queue) runRelease(ctx context.Context, ex *taskrunner.Exec, t taskrunner.Task) ([]byte, error) {
	space, digest, err := spacequeuelib.ParseSubject(t.Subject)
	if err != nil {
		return nil, taskrunner.Permanent(err)
	}
	args, err := releaseTaskFrom(t)
	if err != nil {
		return nil, taskrunner.Permanent(err)
	}
	if q.stripes == nil {
		return nil, taskrunner.Permanent(fmt.Errorf("release of stripe %x: no stripe uploader", digest))
	}
	if needed, err := spacequeuelib.NeedsRelease(ctx, q.claims, q.intents, space, digest); err != nil || !needed {
		return nil, err
	}
	netCtx, err := q.proofs.WithProofs(ctx, space, args.Proofs)
	if err != nil {
		return nil, taskrunner.Permanent(err)
	}
	// A stalled upload service would otherwise hold a release worker for
	// good; a call cut short fails the attempt, which retries.
	netCtx, cancel := context.WithTimeout(netCtx, spacequeuelib.DefaultAttemptLimit)
	defer cancel()

	if err := spacequeuelib.ShredParams(ctx, ex, space, digest); err != nil {
		return nil, err
	}
	if err := q.stripes.RemoveStripe(netCtx, space, msbucket.StripeLink(digest)); err != nil {
		return nil, fmt.Errorf("network remove of a stripe: %w", err)
	}
	return []byte(spacequeuelib.ReleasedResult), spacequeuelib.Write(ctx, ex, registry.ReleasedStripe(space, digest), registry.ReleasedIntent(space, digest))
}
