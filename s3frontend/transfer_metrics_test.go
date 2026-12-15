package s3frontend

import (
	"bytes"
	"context"
	"io"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/fil-forge/versitygw/backend"
	"github.com/fil-forge/versitygw/s3response"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// collectTransferMetrics reads the transfer counters by name, failing if one
// carries attributes: they are totals.
func collectTransferMetrics(t *testing.T, reader *sdkmetric.ManualReader) map[string]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm), "collect")
	got := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			d, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				continue
			}
			for _, dp := range d.DataPoints {
				if strings.HasPrefix(m.Name, "ingot.s3.") {
					require.Empty(t, dp.Attributes.ToSlice(), "%s carries attributes", m.Name)
				}
				got[m.Name] = dp.Value
			}
		}
	}
	return got
}

// TestTransferMetrics: PutObject and UploadPart count the bytes they receive;
// GetObject counts the bytes read from its body, once, on Close, whether the
// read was whole, ranged or abandoned part way.
func TestTransferMetrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	b, _ := newSweepBackend(t, meteredBackend(reader))
	ctx := t.Context()

	bucket, key := sweepBucket, "obj"
	body := bytes.Repeat([]byte{'a'}, 1000)
	_, err := b.PutObject(ctx, s3response.PutObjectInput{Bucket: &bucket, Key: &key, Body: bytes.NewReader(body), ContentLength: byteLen(body)})
	require.NoError(t, err, "PutObject")
	got := collectTransferMetrics(t, reader)
	require.Equal(t, int64(1000), got["ingot.s3.object_ingress_bytes"], "after PutObject: ingress")
	require.Zero(t, got["ingot.s3.object_egress_bytes"], "after PutObject: egress")

	var sent int64
	get := func(rng string, read int64) {
		t.Helper()
		out, err := b.GetObject(ctx, &s3.GetObjectInput{Bucket: &bucket, Key: &key, Range: backend.GetPtrFromString(rng)})
		require.NoError(t, err, "GetObject %q", rng)
		_, err = io.CopyN(io.Discard, out.Body, read)
		require.NoError(t, err, "read %q", rng)
		got := collectTransferMetrics(t, reader)["ingot.s3.object_egress_bytes"]
		require.Equal(t, sent, got, "egress before Close of %q", rng)
		sent += read
		require.NoError(t, out.Body.Close(), "close %q", rng)
		require.NoError(t, out.Body.Close(), "second close %q", rng)
	}

	get("", 1000)
	get("bytes=0-99", 100)
	get("", 10) // the client went away after 10 bytes
	got = collectTransferMetrics(t, reader)
	require.Equal(t, int64(1110), got["ingot.s3.object_egress_bytes"], "after GetObjects: egress")

	uploadID := mpCreate(t, b, "mp", "", "")
	uploadDistinctParts(t, b, "mp", uploadID, 1)
	got = collectTransferMetrics(t, reader)
	require.Equal(t, int64(1000+backend.MinPartSize), got["ingot.s3.object_ingress_bytes"], "after UploadPart: ingress")
}

// histogram is one size histogram data point: its bounds, count and sum.
type histogram struct {
	bounds []float64
	count  uint64
	sum    int64
}

// collectSizeHistograms reads the size histograms, keyed by name and upload
// attribute ("" for none).
func collectSizeHistograms(t *testing.T, reader *sdkmetric.ManualReader) map[[2]string]histogram {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm), "collect")
	got := map[[2]string]histogram{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			d, ok := m.Data.(metricdata.Histogram[int64])
			if !ok {
				continue
			}
			for _, dp := range d.DataPoints {
				upload, _ := dp.Attributes.Value("upload")
				got[[2]string{m.Name, upload.AsString()}] = histogram{bounds: dp.Bounds, count: dp.Count, sum: dp.Sum}
			}
		}
	}
	return got
}

// TestSizeHistograms: a committed PutObject records its object's size as a
// single upload and a committed CompleteMultipartUpload as a multipart one,
// each part UploadPart stores records its size, and a failed put, a copy and
// a repeated Complete record nothing.
func TestSizeHistograms(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	b, _ := newSweepBackend(t, meteredBackend(reader))
	ctx := t.Context()

	bucket, key := sweepBucket, "obj"
	body := bytes.Repeat([]byte{'a'}, 1000)
	_, err := b.PutObject(ctx, s3response.PutObjectInput{Bucket: &bucket, Key: &key, Body: bytes.NewReader(body), ContentLength: byteLen(body)})
	require.NoError(t, err, "PutObject")
	missing := "no-such-bucket"
	_, err = b.PutObject(ctx, s3response.PutObjectInput{Bucket: &missing, Key: &key, Body: bytes.NewReader(body), ContentLength: byteLen(body)})
	require.Error(t, err, "PutObject to a missing bucket")
	dst, src := "copy", bucket+"/"+key
	_, err = b.CopyObject(ctx, s3response.CopyObjectInput{Bucket: &bucket, Key: &dst, CopySource: &src})
	require.NoError(t, err, "CopyObject")

	uploadID := mpCreate(t, b, "mp", "", "")
	parts := uploadDistinctParts(t, b, "mp", uploadID, 2)
	_, err = mpComplete(t, b, "mp", uploadID, parts, nil)
	require.NoError(t, err, "CompleteMultipartUpload")
	_, err = mpComplete(t, b, "mp", uploadID, parts, nil)
	require.NoError(t, err, "repeated CompleteMultipartUpload")

	objectBounds := []float64{1 << 10, 1 << 12, 1 << 14, 1 << 16, 1 << 18, 1 << 20, 1 << 22, 1 << 24,
		1 << 26, 1 << 28, 1 << 30, 1 << 32, 1 << 34, 1 << 36, 1 << 38, 1 << 40}
	partBounds := []float64{1 << 20, 1 << 22, 1 << 24, 1 << 26, 1 << 28, 1 << 30, 1 << 32}
	require.Equal(t, map[[2]string]histogram{
		{"ingot.s3.object_size", "single"}:    {bounds: objectBounds, count: 1, sum: 1000},
		{"ingot.s3.object_size", "multipart"}: {bounds: objectBounds, count: 1, sum: 2 * backend.MinPartSize},
		{"ingot.multipart.part_size", ""}:     {bounds: partBounds, count: 2, sum: 2 * backend.MinPartSize},
	}, collectSizeHistograms(t, reader))
}
