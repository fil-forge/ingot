package logstore

import (
	"context"
	"os"
	"testing"
	"time"

	block "github.com/ipfs/go-block-format"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	"github.com/fil-forge/ingot/blockstore"
)

// While an append waits on its fsync, a read of the log does not wait with
// it: a block already in the log is returned, and a block the log does not
// hold is reported missing. A read of another bucket's block probes this
// log on its way to its own, so a wait here is a wait for every bucket.
func TestAReadDoesNotWaitOnAnAppendsFsync(t *testing.T) {
	ctx := context.Background()
	s, err := Open(ctx, Config{
		Dir:     t.TempDir(),
		Meta:    newFakeMeta(),
		Catalog: PlaneConfig{Ship: false},
		Logger:  zaptest.NewLogger(t),
	})
	require.NoError(t, err, "Open")
	t.Cleanup(func() { _ = s.Close(ctx) })

	first := makeBlock(t, []byte("landed before the slow append"))
	_, err = s.AppendBatch(ctx, []block.Block{first}, blockstore.OpRoot{Bucket: "bk", Root: first.Cid()})
	require.NoError(t, err, "first AppendBatch")

	syncing, letGo := make(chan struct{}), make(chan struct{})
	syncAll = func(files ...*os.File) error {
		close(syncing)
		<-letGo
		return fsyncAll(files...)
	}
	t.Cleanup(func() { syncAll = fsyncAll })

	second := makeBlock(t, []byte("in the slow append"))
	appended := make(chan error, 1)
	go func() {
		_, err := s.AppendBatch(ctx, []block.Block{second}, blockstore.OpRoot{Bucket: "bk", Root: second.Cid()})
		appended <- err
	}()
	<-syncing

	read := make(chan error, 2)
	go func() {
		_, err := s.Get(ctx, first.Cid())
		read <- err
	}()
	go func() {
		_, err := s.Get(ctx, makeBlock(t, []byte("in no log")).Cid())
		if err == blockstore.ErrNotFound {
			err = nil
		}
		read <- err
	}()
	for range 2 {
		select {
		case err := <-read:
			require.NoError(t, err, "read during the append's fsync")
		case <-time.After(5 * time.Second):
			close(letGo)
			require.FailNow(t, "a read waited on the append's fsync")
		}
	}
	// The block being appended is not readable until it is durable.
	_, err = s.Get(ctx, second.Cid())
	require.ErrorIs(t, err, blockstore.ErrNotFound, "read of the block whose append has not synced")

	close(letGo)
	require.NoError(t, <-appended, "second AppendBatch")
	got, err := s.Get(ctx, second.Cid())
	require.NoError(t, err, "read of the appended block")
	require.Equal(t, second.RawData(), got.RawData(), "the appended block")
}
