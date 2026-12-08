package s3frontend

import (
	"context"
	"errors"

	"github.com/fil-forge/ucantone/did"
	"github.com/fil-forge/versitygw/s3err"
	"github.com/multiformats/go-multihash"
	"go.uber.org/zap"

	msbucket "github.com/fil-forge/ingot/bucket"
	"github.com/fil-forge/ingot/queue/spaceshardqueue"
	"github.com/fil-forge/ingot/uploader"
	"github.com/fil-forge/libforge/taskrunner"
)

// addBlob takes a write's pending reference to a blob through
// spaceshardqueue.Queue.Add, answering S3's SlowDown, which the client
// retries, when a release of the same blob keeps the add waiting.
func (b *Backend) addBlob(ctx context.Context, space did.DID, bucket string, digest multihash.Multihash, size int64, mode string, sb *uploader.StreamedBlob, release spaceshardqueue.ReleaseTask) (taskrunner.TaskID, error) {
	ref, err := b.blobs.Add(ctx, space, bucket, digest, size, mode, sb, release)
	if errors.Is(err, spaceshardqueue.ErrBusy) {
		return ref, s3err.GetAPIError(s3err.ErrSlowDown)
	}
	return ref, err
}

// addStripe is addBlob for a stripe, named by the multihash of S: the add
// concludes the puts of its pieces. A stripe the upload service did not
// accept is one the client sends again, as is an add that found a release
// of the stripe still running.
func (b *Backend) addStripe(ctx context.Context, space did.DID, bucket string, digest multihash.Multihash, size int64, pieces []uploader.UploadedBlob, release spaceshardqueue.ReleaseTask) (taskrunner.TaskID, error) {
	ref, err := b.blobs.AddStripe(ctx, space, bucket, msbucket.StripeLink(digest), size, pieces, release)
	if errors.Is(err, spaceshardqueue.ErrBusy) || errors.Is(err, uploader.ErrStripeNotAccepted) {
		b.logger.Warn("stripe not added; the client is told to retry", zap.Stringer("space", space), zap.Error(err))
		return ref, s3err.GetAPIError(s3err.ErrSlowDown)
	}
	return ref, err
}

// parkStripe is addStripe for a stripe of a multipart part: the add takes
// the reference and leaves the pieces parked, for the stripe's accept to
// conclude (spaceshardqueue.Queue.ParkStripe). It concludes nothing, so the
// one answer the client retries is an add that found a release of the stripe
// still running.
func (b *Backend) parkStripe(ctx context.Context, space did.DID, bucket string, digest multihash.Multihash, size int64, pieces []uploader.UploadedBlob, release spaceshardqueue.ReleaseTask) (taskrunner.TaskID, error) {
	ref, err := b.blobs.ParkStripe(ctx, space, bucket, msbucket.StripeLink(digest), size, pieces, release)
	if errors.Is(err, spaceshardqueue.ErrBusy) {
		b.logger.Warn("stripe not parked; the client is told to retry", zap.Stringer("space", space), zap.Error(err))
		return ref, s3err.GetAPIError(s3err.ErrSlowDown)
	}
	return ref, err
}
