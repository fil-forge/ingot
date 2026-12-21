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

	"github.com/fil-forge/ingot/internal/tracing"
)

// collectLatencies reads the latency histograms' counts, keyed by name and
// attributes.
func collectLatencies(t *testing.T, reader *sdkmetric.ManualReader) map[string]uint64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm), "collect")
	got := map[string]uint64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			d, ok := m.Data.(metricdata.Histogram[float64])
			if !ok || !strings.HasPrefix(m.Name, "ingot.s3.object_") {
				continue
			}
			for _, dp := range d.DataPoints {
				var attrs []string
				for _, kv := range dp.Attributes.ToSlice() {
					attrs = append(attrs, string(kv.Key)+"="+kv.Value.String())
				}
				got[m.Name+"{"+strings.Join(attrs, ",")+"}"] = dp.Count
			}
		}
	}
	return got
}

// readAll reads the object at bucket/key to the end and closes it.
func readAll(ctx context.Context, t *testing.T, b *Backend, bucket, key string) {
	t.Helper()
	out, err := b.GetObject(ctx, &s3.GetObjectInput{Bucket: &bucket, Key: &key})
	require.NoError(t, err, "GetObject")
	_, err = io.Copy(io.Discard, out.Body)
	require.NoError(t, err, "read body")
	require.NoError(t, out.Body.Close(), "close body")
}

// readLatencies are the two read histograms' entries for one read with attrs.
func readLatencies(attrs string) map[string]uint64 {
	return map[string]uint64{
		"ingot.s3.object_read.first_byte{" + attrs + "}": 1,
		"ingot.s3.object_read.duration{" + attrs + "}":   1,
	}
}

func TestAWholeReadIsTimedByHowItsBodyIsStored(t *testing.T) {
	for name, tc := range map[string]struct {
		stripes bool
		size    int
		attrs   string
	}{
		"a whole blob in a region that does not code": {size: 1000,
			attrs: "outcome=healthy,size_class=under_1MiB,storage=blob,tier=local"},
		"a stripe of copies, under 5 MiB": {stripes: true, size: 1000,
			attrs: "outcome=healthy,size_class=under_1MiB,storage=copies,tier=local"},
		"a coded stripe, from 5 MiB": {stripes: true, size: stripeMinCoded + 12345,
			attrs: "outcome=healthy,size_class=1MiB_16MiB,storage=coded,tier=local"},
	} {
		t.Run(name, func(t *testing.T) {
			reader := sdkmetric.NewManualReader()
			b, bucket := latencyBackend(t, tc.stripes, reader)
			putObject(t, b, bucket, "any-key", testBody(tc.size))

			readAll(t.Context(), t, b, bucket, "any-key")

			require.Equal(t, readLatencies(tc.attrs), readsOnly(collectLatencies(t, reader)))
		})
	}
}

func TestAReadThatGoesAroundALostPieceIsTimedAsDegraded(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	b, _, nodes := newStripeBackend(t, meteredBackend(reader))
	_, pieces := codedPieces(t, b, nodes)
	nodes.lose(pieces[1])

	readAll(t.Context(), t, b, "bk", "any-key")

	require.Equal(t, readLatencies("outcome=degraded,size_class=1MiB_16MiB,storage=coded,tier=local"),
		readsOnly(collectLatencies(t, reader)))
}

func TestAReadThatGoesAroundAPieceSendingWrongBytesIsTimedAsDegraded(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	b, _, nodes := newStripeBackend(t, meteredBackend(reader))
	_, pieces := codedPieces(t, b, nodes)
	nodes.sendWrong(pieces[1], 1)

	readAll(t.Context(), t, b, "bk", "any-key")

	require.Equal(t, readLatencies("outcome=degraded,size_class=1MiB_16MiB,storage=coded,tier=local"),
		readsOnly(collectLatencies(t, reader)))
}

func TestAReadIsTimedByTheTierItsBlobsCameFrom(t *testing.T) {
	for name, tc := range map[string]struct {
		fromNode bool
		tier     string
	}{
		"every blob from local disk": {tier: "local"},
		"a blob from a storage node": {fromNode: true, tier: "network"},
	} {
		t.Run(name, func(t *testing.T) {
			reader := sdkmetric.NewManualReader()
			b, bucket := latencyBackend(t, false, reader)
			putObject(t, b, bucket, "any-key", testBody(1000))
			// The request counts its reads, as the server's middleware sets
			// up; the body itself is served from ingot's cache.
			ctx := tracing.WithReadCounts(t.Context())
			if tc.fromNode {
				tracing.CountRead(ctx, tracing.BlobNetwork)
			}

			readAll(ctx, t, b, bucket, "any-key")

			require.Equal(t, readLatencies("outcome=healthy,size_class=under_1MiB,storage=blob,tier="+tc.tier),
				readsOnly(collectLatencies(t, reader)))
		})
	}
}

func TestAReadThatStopsAtTheDeclaredLengthIsTimed(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	b, bucket := latencyBackend(t, false, reader)
	putObject(t, b, bucket, "any-key", testBody(1000))
	key := "any-key"
	out, err := b.GetObject(t.Context(), &s3.GetObjectInput{Bucket: &bucket, Key: &key})
	require.NoError(t, err, "GetObject")
	// A reader that trusts ContentLength stops without reading EOF.
	_, err = io.CopyN(io.Discard, out.Body, *out.ContentLength)
	require.NoError(t, err, "read the declared length")

	require.NoError(t, out.Body.Close(), "close body")

	require.Equal(t, readLatencies("outcome=healthy,size_class=under_1MiB,storage=blob,tier=local"),
		readsOnly(collectLatencies(t, reader)))
}

func TestAReadTheClientAbandonsIsNotTimed(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	b, bucket := latencyBackend(t, false, reader)
	putObject(t, b, bucket, "any-key", testBody(1000))
	key := "any-key"
	out, err := b.GetObject(t.Context(), &s3.GetObjectInput{Bucket: &bucket, Key: &key})
	require.NoError(t, err, "GetObject")
	_, err = io.CopyN(io.Discard, out.Body, 10)
	require.NoError(t, err, "read part of the body")

	require.NoError(t, out.Body.Close(), "close body")

	require.Empty(t, readsOnly(collectLatencies(t, reader)))
}

func TestAPutIsTimedByHowItsBodyIsStored(t *testing.T) {
	for name, tc := range map[string]struct {
		stripes bool
		size    int
		attrs   string
	}{
		"a whole blob in a region that does not code": {size: 1000,
			attrs: "action=PutObject,size_class=under_1MiB,storage=blob"},
		"a stripe of copies, under 5 MiB": {stripes: true, size: 1000,
			attrs: "action=PutObject,size_class=under_1MiB,storage=copies"},
		"a coded stripe, from 5 MiB": {stripes: true, size: stripeMinCoded,
			attrs: "action=PutObject,size_class=1MiB_16MiB,storage=coded"},
	} {
		t.Run(name, func(t *testing.T) {
			reader := sdkmetric.NewManualReader()
			b, bucket := latencyBackend(t, tc.stripes, reader)

			putObject(t, b, bucket, "any-key", testBody(tc.size))

			require.Equal(t, map[string]uint64{"ingot.s3.object_write.duration{" + tc.attrs + "}": 1},
				collectLatencies(t, reader))
		})
	}
}

func TestAnUploadPartIsTimedAsAWrite(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	b, _ := newSweepBackend(t, meteredBackend(reader))
	uploadID := mpCreate(t, b, "mp", "", "")

	uploadDistinctParts(t, b, "mp", uploadID, 1)

	require.Equal(t, map[string]uint64{
		"ingot.s3.object_write.duration{action=UploadPart,size_class=1MiB_16MiB,storage=blob}": 1,
	}, collectLatencies(t, reader))
	require.Equal(t, int64(backend.MinPartSize), int64(5<<20), "the part's size_class assumes a 5 MiB part")
}

// latencyBackend returns a metered backend, coding when stripes is set, and
// the bucket it serves.
func latencyBackend(t *testing.T, stripes bool, reader *sdkmetric.ManualReader) (*Backend, string) {
	t.Helper()
	if stripes {
		b, _, _ := newStripeBackend(t, meteredBackend(reader))
		return b, "bk"
	}
	b, _ := newSweepBackend(t, meteredBackend(reader))
	return b, sweepBucket
}

// putObject stores data at bucket/key.
func putObject(t *testing.T, b *Backend, bucket, key string, data []byte) {
	t.Helper()
	_, err := b.PutObject(t.Context(), s3response.PutObjectInput{Bucket: &bucket, Key: &key, Body: bytes.NewReader(data), ContentLength: byteLen(data)})
	require.NoError(t, err, "PutObject")
}

// readsOnly keeps the read histograms' entries, leaving out the write the
// test made to have something to read.
func readsOnly(got map[string]uint64) map[string]uint64 {
	out := map[string]uint64{}
	for k, v := range got {
		if strings.HasPrefix(k, "ingot.s3.object_read.") {
			out[k] = v
		}
	}
	return out
}
