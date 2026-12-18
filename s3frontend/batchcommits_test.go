package s3frontend

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// The package's tests run with commits batching, which no deployment does,
// so the batch worker stays covered: it still lands the commits an instance
// that batched left queued.
func init() { batchCommits = true }

// Without batching, as deployed, a commit that finds its bucket busy still
// runs in its request, in its turn, and nothing is queued for a worker.
func TestCommitsDoNotBatchUnlessSet(t *testing.T) {
	batchCommits = false
	t.Cleanup(func() { batchCommits = true })
	b, mem, _ := newRefTestBackend(t)
	aloneBefore, queuedBefore := commitsByPath(t, mem)
	release := holdBusyBucket(t, b, mem)

	keys := []string{"a", "b", "c"}
	done := make(chan struct{}, len(keys))
	for _, k := range keys {
		go func() {
			putObj(t, b, k, []byte("body of "+k))
			done <- struct{}{}
		}()
	}
	release()
	for range keys {
		<-done
	}
	for _, k := range keys {
		require.Equal(t, "body of "+k, string(getBody(t, b, k)), "object %q", k)
	}
	alone, queued := commitsByPath(t, mem)
	require.Equal(t, len(keys)+1, alone-aloneBefore, "commits run in their requests, the leading put's among them")
	require.Equal(t, 0, queued-queuedBefore, "commits queued for a worker")
}
