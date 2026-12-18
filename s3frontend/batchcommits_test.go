package s3frontend

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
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

// A commit's time is reported once, with its wait, under the path it took:
// request for one run in its request, batch for one a worker landed.
func TestACommitsTimeIsReportedByPath(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	mem := newTestStore(t)
	b, _, _ := newRefTestBackendOver(t, mem, newRetainedLog(t, mem), 0, func(d *Deps) { d.CommitMeter = meter })

	putObj(t, b, "alone", []byte("on an idle bucket"))
	release := holdBusyBucket(t, b, mem)
	done := make(chan struct{})
	go func() {
		putObj(t, b, "queued", []byte("on a busy bucket"))
		close(done)
	}()
	awaitPendingCommits(t, mem, 1)
	release()
	<-done

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm), "collect")
	counts := map[string]uint64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "ingot.bucket.commit.duration" {
				continue
			}
			h, ok := m.Data.(metricdata.Histogram[float64])
			require.True(t, ok, "a float histogram")
			require.Equal(t, "s", m.Unit, "unit")
			for _, dp := range h.DataPoints {
				path, _ := dp.Attributes.Value("path")
				counts[path.AsString()] += dp.Count
				require.Less(t, dp.Sum, 60.0, "recorded in seconds")
			}
		}
	}
	// The put on the idle bucket and the put that leads the held one ran in
	// their requests.
	require.Equal(t, map[string]uint64{"request": 2, "batch": 1}, counts, "commits by path")
}
