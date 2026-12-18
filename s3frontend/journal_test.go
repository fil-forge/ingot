package s3frontend

import (
	"bytes"
	"context"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fil-forge/ucantone/did"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	"github.com/fil-forge/ingot/blockstore"
	"github.com/fil-forge/ingot/internal/testfakes"
	"github.com/fil-forge/ingot/logstore"
	"github.com/fil-forge/ingot/registry"
)

// newJournalingBackend is a backend whose log ships: a segment seals once it
// is 200ms old, and its ship waits until the test calls the returned release
// func, so the test can read the journal before the ship and after it. The
// waiting ship holds the bucket, so until the release no other task of the
// bucket runs. Each opt adjusts the Deps before the Backend is built.
func newJournalingBackend(t *testing.T, opts ...func(*Deps)) (*Backend, *testStore, *logstore.Store, func()) {
	t.Helper()
	return newJournalingBackendSealing(t, 200*time.Millisecond, opts...)
}

// newUnsealedJournalingBackend is newJournalingBackend whose segments never
// grow old enough to seal, so nothing ships, the journal keeps every block
// and the bucket stays free for the test's own requests.
func newUnsealedJournalingBackend(t *testing.T, opts ...func(*Deps)) (*Backend, *testStore) {
	t.Helper()
	b, mem, _, _ := newJournalingBackendSealing(t, time.Hour, opts...)
	return b, mem
}

// newJournalingBackendSealing is newJournalingBackend with a segment sealing
// once it is sealAge old.
func newJournalingBackendSealing(t *testing.T, sealAge time.Duration, opts ...func(*Deps)) (*Backend, *testStore, *logstore.Store, func()) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	mem := newTestStore(t)
	cache, err := blockstore.NewBlobCache(filepath.Join(dir, "cache"))
	require.NoError(t, err)
	gate := make(chan struct{})
	// The log's seals queue ships on the backend, built after it.
	var backend atomic.Pointer[Backend]
	log, err := logstore.Open(ctx, logstore.Config{
		Dir:    filepath.Join(dir, "segments"),
		Bucket: "bk",
		Meta:   mem,
		Catalog: logstore.PlaneConfig{
			Ship: true, SealBytes: 1 << 30, SealAge: sealAge, Retain: 6,
			Flush: func(ctx context.Context, _ *logstore.Segment) (multihash.Multihash, error) {
				select {
				case <-gate:
					return nil, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			},
			OnSealed: func() {
				if b := backend.Load(); b != nil {
					b.buckets.QueueShip("bk")
				}
			},
		},
		Logger: zaptest.NewLogger(t),
	})
	require.NoError(t, err)
	var once sync.Once
	release := func() { once.Do(func() { close(gate) }) }
	t.Cleanup(func() {
		release()
		_ = log.Close(ctx)
	})

	deps := Deps{
		Authority:  mem,
		Registry:   mem,
		Intents:    mem,
		Locations:  mem,
		Multipart:  mem,
		Parks:      mem,
		Reads:      blockstore.NewLayered(cache, log, testfakes.NopBaseReader{}),
		Log:        log,
		Cache:      cache,
		Deferred:   testfakes.NopUploader{},
		Remover:    &recordingRemover{},
		Capturer:   testfakes.NopUploader{},
		EncParams:  mem,
		RegionKeys: testRegionKeys(t),
		TenantKeys: testTenantKeys(),
		Claims:     mem,
	}
	withStreaming(t, &deps, dir)
	for _, opt := range opts {
		opt(&deps)
	}
	b := mem.newBackend(t, deps)
	backend.Store(b)
	require.NoError(t, mem.Create(ctx, "bk", did.Undef, registry.CreateState{}))
	return b, mem, log, release
}

// TestCommitJournalsItsCatalogBlocks: a PUT journals the catalog blocks it
// appended to the log, byte for byte, under the segment it appended them to,
// and shipping that segment clears them.
func TestCommitJournalsItsCatalogBlocks(t *testing.T) {
	ctx := context.Background()
	b, mem, log, release := newJournalingBackend(t)

	putObjV(t, b, "a", []byte("hello"))

	segs, err := mem.ListSegments(ctx, blockstore.PlaneCatalog, "bk")
	require.NoError(t, err)
	require.Len(t, segs, 1, "the PUT opened one segment")
	rows := mem.JournaledBlocks(segs[0].Seq)

	st, err := mem.Get(ctx, "bk")
	require.NoError(t, err)
	for _, c := range []cid.Cid{st.Root, currentManifestCID(t, b, "a")} {
		require.Contains(t, rows, string(c.Bytes()), "the new root and the manifest are journaled")
	}
	for k, data := range rows {
		c, err := cid.Cast([]byte(k))
		require.NoError(t, err)
		blk, err := log.Get(ctx, c)
		require.NoError(t, err, "every journaled block is one the log holds")
		require.True(t, bytes.Equal(blk.RawData(), data), "journaled bytes match the log's for %s", c)
	}

	// Let the segment ship.
	release()
	require.Eventually(t, func() bool {
		stats, err := mem.CatalogJournalStats(ctx)
		return err == nil && stats.Blocks == 0
	}, 5*time.Second, 20*time.Millisecond, "shipping the segment clears its journal")
}
