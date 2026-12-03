package s3frontend

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fil-forge/ucantone/did"
	"github.com/fil-forge/versitygw/s3response"
	"github.com/google/uuid"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"

	"github.com/fil-forge/ingot/queue/spaceshardqueue"
	"github.com/fil-forge/ingot/registry"
	"github.com/fil-forge/ingot/uploader"
)

// failingConcluder concludes like the parking uploader until fail is set,
// then answers every conclude with an error and no location, as the upload
// service does while a proxy in front of it serves error pages. With
// acceptThenFail set, it answers with the locations and an error, as a
// batch the upload service accepted and then failed does.
type failingConcluder struct {
	parkingUploader
	fail           atomic.Bool
	acceptThenFail atomic.Bool
}

func (f *failingConcluder) ConcludeBlobs(ctx context.Context, space did.DID, parked []uploader.UploadedBlob) ([]*uploader.BlobLocation, error) {
	if f.fail.Load() {
		return make([]*uploader.BlobLocation, len(parked)), errors.New(`decoding response: invalid content type "text/html"`)
	}
	locations, err := f.parkingUploader.ConcludeBlobs(ctx, space, parked)
	if err == nil && f.acceptThenFail.Load() {
		err = errors.New("conclude batch failed after its accept")
	}
	return locations, err
}

// newFailingConcludeBackend returns a backend whose "bk" stores bodies as
// received, so a body's one blob has the body's digest, over a
// failingConcluder, with the remover its releases call.
func newFailingConcludeBackend(t *testing.T, mods ...func(*Deps)) (*Backend, *testStore, *failingConcluder, *recordingRemover) {
	t.Helper()
	fc := &failingConcluder{}
	rm := &recordingRemover{}
	b, mem := newDeferredBackend(t, fc, append([]func(*Deps){func(d *Deps) { d.Remover = rm }}, mods...)...)
	setNone(t, b)
	return b, mem, fc, rm
}

// putWithFailedConclude writes data to bk/key while every conclude fails,
// and returns the digest of the body's one blob.
func putWithFailedConclude(t *testing.T, b *Backend, fc *failingConcluder, key string, data []byte) multihash.Multihash {
	t.Helper()
	fc.fail.Store(true)
	defer fc.fail.Store(false)
	return putWithError(t, b, key, data)
}

// releaseOutcome is what a blob's release left: whether its upload intent
// is gone, and how many times it was removed from the network.
type releaseOutcome struct {
	IntentGone bool
	Removes    int
}

func outcomeOf(t *testing.T, mem *testStore, rm *recordingRemover, d multihash.Multihash) releaseOutcome {
	t.Helper()
	_, err := mem.IntentByDigest(context.Background(), d)
	if err != nil && !errors.Is(err, registry.ErrNotFound) {
		require.NoError(t, err, "lookup intent")
	}
	return releaseOutcome{IntentGone: errors.Is(err, registry.ErrNotFound), Removes: rm.removedDigests()[string(d)]}
}

// A PUT whose conclude fails leaves its blob's intent uploading, and the
// pending reference the add took before it concluded. The failed add brings
// the reference's expiry forward, which drops the reference and queues the
// blob's release: that removes the blob from the network (the upload service
// may have accepted the conclude whose answer failed) and drops the intent.
func TestFailedConcludeReleasesItsBlob(t *testing.T) {
	b, mem, fc, rm := newFailingConcludeBackend(t)
	d := putWithFailedConclude(t, b, fc, "k", testBody(8<<10))

	drainReleases(t, b)

	require.Equal(t, releaseOutcome{IntentGone: true, Removes: 1}, outcomeOf(t, mem, rm, d))
}

// A PUT whose conclude the upload service accepted, but whose batch then
// failed, leaves its blob's intent accepted. Its reference expires just the
// same, and the release removes the accepted blob.
func TestFailedAddAfterAcceptanceReleasesItsBlob(t *testing.T) {
	b, mem, fc, rm := newFailingConcludeBackend(t)
	fc.acceptThenFail.Store(true)
	d := putWithError(t, b, "k", testBody(8<<10))

	drainReleases(t, b)

	require.Equal(t, releaseOutcome{IntentGone: true, Removes: 1}, outcomeOf(t, mem, rm, d))
}

// A failed add of a blob whose release is queued for later, as one a commit
// queued after its reader grace, leaves that release due in its time: the
// release its expiry queues replaces it and keeps the later due time.
func TestFailedAddKeepsAPendingRelease(t *testing.T) {
	b, mem, fc, rm := newFailingConcludeBackend(t)
	data := testBody(8 << 10)
	d := mustSum(data)
	require.NoError(t, mem.EnqueueRelease(context.Background(), mem.bk(), d, time.Now().Add(time.Hour)), "EnqueueRelease")
	fc.acceptThenFail.Store(true)
	putWithError(t, b, "k", data)

	drainReleases(t, b)

	require.Equal(t, releaseOutcome{IntentGone: false, Removes: 0}, outcomeOf(t, mem, rm, d))
}

// An add records the write's pending reference and the reference's expiry
// before it concludes the blob, so a failure or a crash from then on leaves a
// reference the expiry drops, with the blob's release behind it.
func TestAddTakesItsReferenceBeforeConcluding(t *testing.T) {
	g := newGatedConcluder()
	b, mem := newDeferredBackend(t, g)
	setNone(t, b)
	// The PUT below waits on the gate; a failed assertion opens it, before
	// the backend's own cleanup waits for the PUT, so the test ends.
	var opened sync.Once
	open := func() { opened.Do(func() { close(g.open) }) }
	t.Cleanup(open)
	ctx := context.Background()
	data := testBody(8 << 10)
	d := mustSum(data)
	bucket, key := "bk", "k"
	done := make(chan error, 1)
	go func() {
		_, err := b.PutObject(ctx, s3response.PutObjectInput{Bucket: &bucket, Key: &key, Body: bytes.NewReader(data), ContentLength: byteLen(data)})
		done <- err
	}()
	<-g.entered

	refs, err := mem.CountReferences(ctx, mem.bk(), d, uuid.Nil)
	require.NoError(t, err, "CountReferences")
	require.Equal(t, 1, refs, "references held while the conclude runs")
	expiries, err := mem.PendingExpiries(ctx, mem.bk(), d)
	require.NoError(t, err, "PendingExpiries")
	require.Len(t, expiries, 1, "expiries pending while the conclude runs")

	open()
	require.NoError(t, <-done, "PutObject")
	require.Equal(t, data, getFrom(t, b, bucket, key))
}

// putWithError writes data to bk/key, expecting the PUT to fail, and returns
// the digest of the body's one blob.
func putWithError(t *testing.T, b *Backend, key string, data []byte) multihash.Multihash {
	t.Helper()
	bucket := "bk"
	_, err := b.PutObject(context.Background(), s3response.PutObjectInput{Bucket: &bucket, Key: &key, Body: bytes.NewReader(data), ContentLength: byteLen(data)})
	require.Error(t, err, "PutObject")
	return mustSum(data)
}

// Once the failed PUT's release has run, the same bytes written again
// conclude a stream of their own and read back.
func TestFailedConcludeLeavesTheSameBytesWritable(t *testing.T) {
	b, _, fc, _ := newFailingConcludeBackend(t)
	data := testBody(8 << 10)
	putWithFailedConclude(t, b, fc, "k", data)
	drainReleases(t, b)

	putIn(t, b, "bk", "k", data)

	require.Equal(t, data, getFrom(t, b, "bk", "k"))
}

// stalledIntent records an uploading intent for body in bk's space, its
// state last changed age ago, as a PUT whose conclude failed left one before
// adds took their reference ahead of the conclude.
func stalledIntent(t *testing.T, mem *testStore, body string, age time.Duration) multihash.Multihash {
	t.Helper()
	d := mustSum([]byte(body))
	require.NoError(t, mem.PutIntent(context.Background(), registry.UploadIntent{
		Space: mem.bk(), Digest: d, Size: int64(len(body)), State: registry.IntentUploading, Bucket: "bk",
	}))
	mem.AgeIntent(d, age)
	return d
}

func TestReleaseStalledQueuesReleases(t *testing.T) {
	cases := []struct {
		name       string
		age        time.Duration
		pending    bool
		wantQueued int
	}{
		{name: "an upload stalled for over an hour", age: 2 * time.Hour, wantQueued: 1},
		{name: "an upload whose state changed within the hour", age: 0, wantQueued: 0},
		{name: "a stalled upload with a release pending", age: 2 * time.Hour, pending: true, wantQueued: 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b, mem, _, _ := newFailingConcludeBackend(t)
			ctx := context.Background()
			d := stalledIntent(t, mem, "stalled body", tc.age)
			if tc.pending {
				require.NoError(t, mem.EnqueueRelease(ctx, mem.bk(), d, time.Now().Add(time.Hour)))
			}

			queued, err := b.blobs.ReleaseStalled(ctx, time.Now().Add(-time.Hour))
			require.NoError(t, err)

			require.Equal(t, tc.wantQueued, queued)
		})
	}
}

// A pass pages past stalled uploads whose releases are pending, as ones
// that keep retrying for want of authority are, to the uploads stalled
// after them.
func TestReleaseStalledPagesPastPendingReleases(t *testing.T) {
	b, mem, _, _ := newFailingConcludeBackend(t, func(d *Deps) {
		d.tuneBlobs = func(bd *spaceshardqueue.Deps) { bd.StalledPage = 2 }
	})
	ctx := context.Background()
	for i, age := range []time.Duration{4 * time.Hour, 3 * time.Hour} {
		d := stalledIntent(t, mem, fmt.Sprintf("retrying body %d", i), age)
		require.NoError(t, mem.EnqueueRelease(ctx, mem.bk(), d, time.Now().Add(time.Hour)), "EnqueueRelease")
	}
	stalledIntent(t, mem, "newer body", 2*time.Hour)

	queued, err := b.blobs.ReleaseStalled(ctx, time.Now().Add(-time.Hour))
	require.NoError(t, err)

	require.Equal(t, 1, queued)
}

// The local blob sweeper releases a stalled upload: the blob is removed from
// the network and its intent dropped, so the stalled_bytes gauge falls.
func TestSweepReleasesAStalledUpload(t *testing.T) {
	b, mem, _, rm := newFailingConcludeBackend(t)
	d := stalledIntent(t, mem, "stalled body", 2*time.Hour)
	_, err := b.SweepLocalBlobs(context.Background())
	require.NoError(t, err)

	drainReleases(t, b)

	require.Equal(t, releaseOutcome{IntentGone: true, Removes: 1}, outcomeOf(t, mem, rm, d))
}
