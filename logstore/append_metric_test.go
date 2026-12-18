package logstore

import (
	"context"
	"testing"

	block "github.com/ipfs/go-block-format"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/zap/zaptest"

	"github.com/fil-forge/ingot/blockstore"
)

// An append's write and fsync are timed once each, in seconds, and an
// append with nothing to write records nothing.
func TestEachAppendRecordsItsDuration(t *testing.T) {
	ctx := context.Background()
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	s, err := Open(ctx, Config{
		Dir:     t.TempDir(),
		Meta:    newFakeMeta(),
		Catalog: PlaneConfig{Ship: false, Meter: meter},
		Logger:  zaptest.NewLogger(t),
	})
	require.NoError(t, err, "Open")
	t.Cleanup(func() { _ = s.Close(ctx) })

	for _, body := range []string{"one", "two"} {
		blk := makeBlock(t, []byte(body))
		_, err := s.AppendBatch(ctx, []block.Block{blk}, blockstore.OpRoot{Bucket: "bk", Root: blk.Cid()})
		require.NoError(t, err, "AppendBatch")
	}
	_, err = s.catalog.Append(ctx, nil)
	require.NoError(t, err, "empty Append")

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(ctx, &rm), "collect")
	var got *metricdata.Histogram[float64]
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == "ingot.catalog.append.duration" {
				h, ok := m.Data.(metricdata.Histogram[float64])
				require.True(t, ok, "a float histogram")
				require.Equal(t, "s", m.Unit, "unit")
				got = &h
			}
		}
	}
	require.NotNil(t, got, "ingot.catalog.append.duration reported")
	require.Len(t, got.DataPoints, 1, "one series")
	dp := got.DataPoints[0]
	require.EqualValues(t, 2, dp.Count, "one observation per append that wrote")
	require.Less(t, dp.Sum, 10.0, "recorded in seconds")
	require.LessOrEqual(t, dp.Bounds[0], 0.001, "a bucket for a fast fsync")
}
