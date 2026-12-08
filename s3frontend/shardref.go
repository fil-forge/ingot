package s3frontend

import (
	"context"
	"errors"

	"github.com/fil-forge/ucantone/did"
	"github.com/fil-forge/versitygw/s3err"
	"github.com/multiformats/go-multihash"
	"go.uber.org/zap"

	msbucket "github.com/fil-forge/ingot/bucket"
	"github.com/fil-forge/ingot/queue/spacequeuelib"
	"github.com/fil-forge/ingot/queue/spaceshardqueue"
	"github.com/fil-forge/ingot/queue/spacestripequeue"
	"github.com/fil-forge/ingot/uploader"
	"github.com/fil-forge/libforge/taskrunner"
)

// addBlob takes a write's pending reference to a blob through
// spaceshardqueue.Queue.Add, answering S3's SlowDown, which the client
// retries, when a release of the same blob keeps the add waiting. auth is
// the authority the request captured for the releases it leaves.
func (b *Backend) addBlob(ctx context.Context, space did.DID, bucket string, digest multihash.Multihash, size int64, mode string, sb *uploader.StreamedBlob, auth spacequeuelib.Authority) (taskrunner.TaskID, error) {
	ref, err := b.blobs.Add(ctx, space, bucket, digest, size, mode, sb, spaceshardqueue.ReleaseFrom(auth))
	if errors.Is(err, spacequeuelib.ErrBusy) {
		return ref, s3err.GetAPIError(s3err.ErrSlowDown)
	}
	return ref, err
}

// addStripe takes a write's pending reference to a stripe, named by the
// multihash of S, through spacestripequeue.Queue.Add, which concludes the
// puts of its pieces. A stripe the upload service did not accept is one the
// client sends again, as is an add that found a release of the stripe still
// running.
func (b *Backend) addStripe(ctx context.Context, space did.DID, bucket string, digest multihash.Multihash, size int64, pieces []uploader.UploadedBlob, auth spacequeuelib.Authority) (taskrunner.TaskID, error) {
	ref, err := b.stripes.Add(ctx, space, bucket, msbucket.StripeLink(digest), size, pieces, spacestripequeue.ReleaseFrom(auth))
	if errors.Is(err, spacequeuelib.ErrBusy) || errors.Is(err, uploader.ErrStripeNotAccepted) {
		b.logger.Warn("stripe not added; the client is told to retry", zap.Stringer("space", space), zap.Error(err))
		return ref, s3err.GetAPIError(s3err.ErrSlowDown)
	}
	return ref, err
}

// parkStripe is addStripe for a stripe of a multipart part: the add takes
// the reference and leaves the pieces parked, for the stripe's accept to
// conclude (spacestripequeue.Queue.Park). It concludes nothing, so the
// one answer the client retries is an add that found a release of the stripe
// still running.
func (b *Backend) parkStripe(ctx context.Context, space did.DID, bucket string, digest multihash.Multihash, size int64, pieces []uploader.UploadedBlob, auth spacequeuelib.Authority) (taskrunner.TaskID, error) {
	ref, err := b.stripes.Park(ctx, space, bucket, msbucket.StripeLink(digest), size, pieces, spacestripequeue.ReleaseFrom(auth))
	if errors.Is(err, spacequeuelib.ErrBusy) {
		b.logger.Warn("stripe not parked; the client is told to retry", zap.Stringer("space", space), zap.Error(err))
		return ref, s3err.GetAPIError(s3err.ErrSlowDown)
	}
	return ref, err
}
