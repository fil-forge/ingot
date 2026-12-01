package s3frontend

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fil-forge/ucantone/did"
	"github.com/fil-forge/versitygw/s3response"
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

// A PUT whose conclude fails leaves its blob's intent uploading, with no
// pending reference to expire: the failed add discarded it. The add queues
// the blob's release itself, which removes the blob from the network (the
// upload service may have accepted the conclude whose answer failed) and
// drops the intent.
func TestFailedConcludeReleasesItsBlob(t *testing.T) {
	b, mem, fc, rm := newFailingConcludeBackend(t)
	d := putWithFailedConclude(t, b, fc, "k", testBody(8<<10))

	drainReleases(t, b)

	require.Equal(t, releaseOutcome{IntentGone: true, Removes: 1}, outcomeOf(t, mem, rm, d))
}

// A PUT whose conclude the upload service accepted, but whose batch then
// failed, leaves its blob's intent accepted with no reference. The add
// queues the blob's release just the same.
func TestFailedAddAfterAcceptanceReleasesItsBlob(t *testing.T) {
	b, mem, fc, rm := newFailingConcludeBackend(t)
	fc.acceptThenFail.Store(true)
	d := putWithError(t, b, "k", testBody(8<<10))

	drainReleases(t, b)

	require.Equal(t, releaseOutcome{IntentGone: true, Removes: 1}, outcomeOf(t, mem, rm, d))
}

// A failed add of a blob whose release is queued for later, as one a commit
// queued after its reader grace, leaves that release due in its time: the
// add's release replaces it and keeps the later due time.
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
// state last changed age ago, as a PUT whose conclude failed before
// releaseStranded existed left one.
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

// failingGetIntent is an intent store whose GetIntent fails while fail is
// set, as a registry that drops its connection does.
type failingGetIntent struct {
	registry.IntentStore
	fail atomic.Bool
}

func (f *failingGetIntent) GetIntent(ctx context.Context, space did.DID, digest multihash.Multihash) (*registry.UploadIntent, error) {
	if f.fail.Load() {
		return nil, errors.New("registry connection lost")
	}
	return f.IntentStore.GetIntent(ctx, space, digest)
}

// A PUT whose conclude the upload service accepted, and whose add then
// failed, leaves its blob accepted with no reference. When releaseStranded
// cannot read the intent, it queues no release; the hourly sweep releases
// the blob once its intent is an hour old.
func TestSweepReleasesAnAcceptedBlobAFailedAddLeft(t *testing.T) {
	intents := &failingGetIntent{}
	b, mem, fc, rm := newFailingConcludeBackend(t, func(d *Deps) {
		intents.IntentStore = d.Intents
		d.Intents = intents
	})
	fc.acceptThenFail.Store(true)
	intents.fail.Store(true)
	d := putWithError(t, b, "k", testBody(8<<10))
	intents.fail.Store(false)
	drainReleases(t, b)
	in, err := mem.GetIntent(context.Background(), mem.bk(), d)
	require.NoError(t, err, "the failed add left no intent")
	require.Equal(t, registry.IntentAccepted, in.State, "the failed add left the intent")
	mem.AgeIntent(d, 2*time.Hour)

	_, err = b.SweepLocalBlobs(context.Background())
	require.NoError(t, err)
	drainReleases(t, b)

	require.Equal(t, releaseOutcome{IntentGone: true, Removes: 1}, outcomeOf(t, mem, rm, d))
}

// acceptedIntent records an accepted intent and location for body in bk's
// space, its state last changed age ago, as a crash between recordAccepted
// and the add's commit leaves them.
func acceptedIntent(t *testing.T, mem *testStore, body string, age time.Duration) multihash.Multihash {
	t.Helper()
	ctx := context.Background()
	d := mustSum([]byte(body))
	require.NoError(t, mem.PutIntent(ctx, registry.UploadIntent{
		Space: mem.bk(), Digest: d, Size: int64(len(body)), State: registry.IntentAccepted, Bucket: "bk",
	}))
	require.NoError(t, mem.PutLocation(ctx, registry.BlobLocation{
		Space: mem.bk(), Digest: d, Provider: "did:key:p", URL: "http://p/blob", Size: int64(len(body)),
	}))
	mem.AgeIntent(d, age)
	return d
}

func TestReleaseUnreferencedQueuesReleases(t *testing.T) {
	cases := []struct {
		name       string
		setup      func(t *testing.T, b *Backend, mem *testStore)
		wantQueued int
	}{
		{
			name: "an accepted blob nothing has referenced for over an hour",
			setup: func(t *testing.T, b *Backend, mem *testStore) {
				acceptedIntent(t, mem, "orphan body", 2*time.Hour)
			},
			wantQueued: 1,
		},
		{
			name: "an unreferenced blob accepted within the hour",
			setup: func(t *testing.T, b *Backend, mem *testStore) {
				acceptedIntent(t, mem, "fresh body", 0)
			},
			wantQueued: 0,
		},
		{
			name: "an unreferenced accepted blob with a release pending",
			setup: func(t *testing.T, b *Backend, mem *testStore) {
				d := acceptedIntent(t, mem, "pending body", 2*time.Hour)
				require.NoError(t, mem.EnqueueRelease(context.Background(), mem.bk(), d, time.Now().Add(time.Hour)))
			},
			wantQueued: 0,
		},
		{
			name: "an accepted blob a write's pending reference holds",
			setup: func(t *testing.T, b *Backend, mem *testStore) {
				d := acceptedIntent(t, mem, "held body", 2*time.Hour)
				_, err := mem.pool.Exec(context.Background(),
					`INSERT INTO ingot.blob_pending_refs (add_task, expire_task, space, digest, deadline)
					 VALUES (gen_random_uuid(), gen_random_uuid(), $1, $2, now() + interval '1 day')`,
					mem.bk(), []byte(d))
				require.NoError(t, err, "insert pending reference")
			},
			wantQueued: 0,
		},
		{
			// An add of a blob the space holds already marks its intent
			// accepted again, published or not.
			name: "an accepted blob an object claims",
			setup: func(t *testing.T, b *Backend, mem *testStore) {
				data := testBody(8 << 10)
				putIn(t, b, "bk", "k", data)
				d := mustSum(data)
				require.NoError(t, mem.SetIntentState(context.Background(), mem.bk(), d, registry.IntentAccepted))
				mem.AgeIntent(d, 2*time.Hour)
			},
			wantQueued: 0,
		},
		{
			name: "an accepted part blob of an open multipart upload",
			setup: func(t *testing.T, b *Backend, mem *testStore) {
				uploadID := mpCreate(t, b, "mp", "", "")
				uploadDistinctParts(t, b, "mp", uploadID, 1)
				require.NoError(t, runAccepts(t, b, uploadID), "accept")
				for _, d := range hygienePartDigests(t, mem, uploadID, 1) {
					assertAcceptedAndUnparked(t, mem, d)
					mem.AgeIntent(d, 2*time.Hour)
				}
			},
			wantQueued: 0,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b, mem, _, _ := newFailingConcludeBackend(t)
			tc.setup(t, b, mem)

			queued, err := b.blobs.ReleaseUnreferenced(context.Background(), time.Now().Add(-time.Hour))
			require.NoError(t, err)

			require.Equal(t, tc.wantQueued, queued)
		})
	}
}

// A pass pages past unreferenced accepted blobs whose releases are pending,
// as ones that keep retrying for want of authority are, to the blobs after
// them.
func TestReleaseUnreferencedPagesPastPendingReleases(t *testing.T) {
	b, mem, _, _ := newFailingConcludeBackend(t, func(d *Deps) {
		d.tuneBlobs = func(bd *spaceshardqueue.Deps) { bd.StalledPage = 2 }
	})
	ctx := context.Background()
	for i, age := range []time.Duration{4 * time.Hour, 3 * time.Hour} {
		d := acceptedIntent(t, mem, fmt.Sprintf("retrying body %d", i), age)
		require.NoError(t, mem.EnqueueRelease(ctx, mem.bk(), d, time.Now().Add(time.Hour)), "EnqueueRelease")
	}
	acceptedIntent(t, mem, "newer body", 2*time.Hour)

	queued, err := b.blobs.ReleaseUnreferenced(ctx, time.Now().Add(-time.Hour))
	require.NoError(t, err)

	require.Equal(t, 1, queued)
}
