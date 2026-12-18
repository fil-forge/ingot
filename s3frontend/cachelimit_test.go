package s3frontend

import (
	"bufio"
	"bytes"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.uber.org/zap"

	"github.com/fil-forge/ingot/blockstore"
)

// fakeClock is a clock that moves only when a test advances it.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// A limiter starts with its burst, takes a blob's bytes only when it holds
// all of them, and refills at its rate up to the burst.
func TestCacheWriteLimiterAdmitsAndRefills(t *testing.T) {
	clock := newFakeClock()
	l := newCacheWriteLimiter(10, 100, clock.now)

	require.True(t, l.admit(60), "a full bucket admits")
	require.False(t, l.admit(60), "40 left does not admit 60")
	require.Equal(t, int64(40), l.tokens(), "a refused blob takes nothing")

	clock.advance(time.Second)
	require.Equal(t, int64(50), l.tokens(), "a second refills the rate")
	require.True(t, l.admit(50))
	require.Zero(t, l.tokens())

	clock.advance(time.Hour)
	require.Equal(t, int64(100), l.tokens(), "the refill stops at the burst")
	require.True(t, l.admit(100))
	require.False(t, l.admit(1))

	clock.advance(time.Hour)
	require.False(t, l.admit(101), "a blob over the burst is never admitted")
}

// Concurrent writes share one bucket: with the clock still, exactly the
// burst is admitted.
func TestCacheWriteLimiterConcurrent(t *testing.T) {
	clock := newFakeClock()
	l := newCacheWriteLimiter(1, 100, clock.now)
	var admitted atomic.Int64
	var wg sync.WaitGroup
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 10 {
				if l.admit(1) {
					admitted.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	require.Equal(t, int64(100), admitted.Load())
}

// With no rate the limiter is off and admits every blob.
func TestCacheWriteLimiterOff(t *testing.T) {
	l := newCacheWriteLimiter(0, 100, newFakeClock().now)
	require.Nil(t, l)
	require.True(t, l.admit(1<<40), "an off limiter admits anything")
}

// A copy reaches its file in large writes: what is written stays in memory
// until kept flushes it, and the file then holds every byte.
func TestLocalCopyFlushesWhenKept(t *testing.T) {
	cache, err := blockstore.NewBlobCache(t.TempDir())
	require.NoError(t, err)
	tmp, err := cache.CreateTemp()
	require.NoError(t, err)
	l := newLocalCopy(tmp, 1000, zap.NewNop(), nil)
	data := testBody(1000)

	_, err = l.Write(data)
	require.NoError(t, err)
	require.Zero(t, cache.InFlight(), "the bytes are buffered, not yet in the file")

	kept := l.kept()
	require.NotNil(t, kept)
	require.Equal(t, int64(len(data)), cache.InFlight(), "kept flushed the buffer to the file")
	digest, err := multihash.Sum(data, multihash.SHA2_256, -1)
	require.NoError(t, err)
	_, err = cache.Adopt(kept, digest)
	require.NoError(t, err)
	got, err := os.ReadFile(cache.Path(digest))
	require.NoError(t, err)
	require.Equal(t, data, got)
}

// A discarded copy drops its buffer: nothing buffered reaches the file.
func TestLocalCopyDiscardDoesNotFlush(t *testing.T) {
	cache, err := blockstore.NewBlobCache(t.TempDir())
	require.NoError(t, err)
	tmp, err := cache.CreateTemp()
	require.NoError(t, err)
	l := newLocalCopy(tmp, 1000, zap.NewNop(), nil)
	var file bytes.Buffer
	l.buf = bufio.NewWriterSize(&file, copyBufferSize)

	_, err = l.Write(testBody(1000))
	require.NoError(t, err)
	l.discard()
	require.Zero(t, file.Len(), "nothing was flushed")
	require.Nil(t, l.kept(), "a discarded copy is not kept")
	entries, err := os.ReadDir(cache.Path(nil))
	require.NoError(t, err)
	require.Empty(t, entries, "the temporary file is gone")
}

// failingWriter fails every write.
type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("disk full") }

// A copy whose buffered bytes cannot be flushed is discarded, not kept: a
// short file never reaches the cache under the blob's digest.
func TestLocalCopyFlushFailureDiscards(t *testing.T) {
	cache, err := blockstore.NewBlobCache(t.TempDir())
	require.NoError(t, err)
	tmp, err := cache.CreateTemp()
	require.NoError(t, err)
	var outcomes []string
	l := newLocalCopy(tmp, 1000, zap.NewNop(), func(outcome string, n int64) {
		outcomes = append(outcomes, outcome)
		require.Equal(t, int64(1000), n)
	})
	l.buf = bufio.NewWriterSize(failingWriter{}, copyBufferSize)

	_, err = l.Write(testBody(1000))
	require.NoError(t, err)
	require.Nil(t, l.kept(), "a copy that failed to flush is not kept")
	require.Equal(t, []string{copyDiscarded}, outcomes)
	require.Zero(t, cache.InFlight())
	entries, err := os.ReadDir(cache.Path(nil))
	require.NoError(t, err)
	require.Empty(t, entries, "the temporary file is gone")
}

// cacheLimitedBackend is a streaming backend whose cache copies are limited
// to rate bytes a second and burst bytes, on clock.
func cacheLimitedBackend(t *testing.T, su *streamingUploader, rate, burst int64, clock *fakeClock, mods ...func(*Deps)) *Backend {
	t.Helper()
	b, _ := newStreamingBackend(t, su, append([]func(*Deps){func(d *Deps) {
		d.CacheWriteRate, d.CacheWriteBurst = rate, burst
		d.cacheWriteClock = clock.now
	}}, mods...)...)
	return b
}

// cachedDigests splits an object's blobs into those with a local copy and
// those without.
func cachedDigests(t *testing.T, b *Backend, key string) (cachedN, uncachedN int) {
	t.Helper()
	for _, d := range blobDigestsOf(t, b, key, "") {
		if fileExists(localPath(b, d)) {
			cachedN++
		} else {
			uncachedN++
		}
	}
	return cachedN, uncachedN
}

// A blob the bucket cannot cover keeps no copy, and its PUT succeeds and
// reads back from the network tier. Tokens refill over time, and a later
// PUT's blob is cached again.
func TestStreamedPutObjectSkipsCopiesOverTheRate(t *testing.T) {
	su := newStreamingUploader()
	clock := newFakeClock()
	reader := sdkmetric.NewManualReader()
	// Room for one blob of at most streamBlobCeiling and its envelope, not two.
	burst := int64(streamBlobCeiling + 64<<10)
	b := cacheLimitedBackend(t, su, 1<<10, burst, clock, meteredBackend(reader))
	data := testBody(700 << 10) // 3 blobs

	require.NoError(t, putSized(t, b, "k", data, int64(len(data))))
	require.Len(t, su.concluded, 3, "every blob was accepted")
	c, u := cachedDigests(t, b, "k")
	require.Equal(t, 1, c, "the first blob fits the burst")
	require.Equal(t, 2, u, "the rest are skipped")
	require.Equal(t, data, getRange(t, b, "k", ""), "skipped blobs read from the network tier")

	got := collectLocalBlobMetrics(t, reader)
	require.Equal(t, int64(1), got["ingot.local_blobs.copies/kept"])
	require.Equal(t, int64(2), got["ingot.local_blobs.copies/skipped"])
	require.Zero(t, got["ingot.local_blobs.copies/discarded"])
	require.Equal(t, 1<<10, int(got["ingot.local_blobs.copy_rate"]), "the configured rate is reported")
	require.Equal(t, burst, got["ingot.local_blobs.copy_burst"], "the configured burst is reported")

	clock.advance(time.Hour) // the bucket is full again
	other := testBody(200 << 10)
	require.NoError(t, putSized(t, b, "k2", other, int64(len(other))))
	c, u = cachedDigests(t, b, "k2")
	require.Equal(t, 1, c, "a refilled bucket admits again")
	require.Zero(t, u)
}

// With no rate configured every blob is copied.
func TestStreamedPutObjectCopiesEveryBlobByDefault(t *testing.T) {
	su := newStreamingUploader()
	reader := sdkmetric.NewManualReader()
	b, _ := newStreamingBackend(t, su, meteredBackend(reader))
	data := testBody(700 << 10) // 3 blobs

	require.NoError(t, putSized(t, b, "k", data, int64(len(data))))
	c, u := cachedDigests(t, b, "k")
	require.Equal(t, 3, c)
	require.Zero(t, u)

	got := collectLocalBlobMetrics(t, reader)
	require.Equal(t, int64(3), got["ingot.local_blobs.copies/kept"])
	require.Zero(t, got["ingot.local_blobs.copies/skipped"])
	_, reported := got["ingot.local_blobs.copy_rate"]
	require.False(t, reported, "no rate is reported while the limiter is off")
}

// A copy whose file cannot be written is counted discarded.
func TestStreamedPutObjectCountsDiscardedCopies(t *testing.T) {
	su := newStreamingUploader()
	reader := sdkmetric.NewManualReader()
	b, _ := newStreamingBackend(t, su, meteredBackend(reader))
	data := testBody(400 << 10) // 2 blobs
	require.NoError(t, os.RemoveAll(b.cache.Path(nil)))

	require.NoError(t, putSized(t, b, "k", data, int64(len(data))))
	got := collectLocalBlobMetrics(t, reader)
	require.Equal(t, int64(2), got["ingot.local_blobs.copies/discarded"])
	require.Zero(t, got["ingot.local_blobs.copies/kept"])
}
