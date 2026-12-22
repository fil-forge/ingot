package s3frontend

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/zap"

	"github.com/fil-forge/ingot/internal/tracing"
)

// latencyMetrics times object reads and writes, labelled by how the body is
// stored and by its size, so a region's dashboards compare whole blobs,
// stripes of copies and coded stripes, healthy and degraded reads, and small
// objects with large ones.
type latencyMetrics struct {
	readFirstByte, readDuration, writeDuration metric.Float64Histogram
}

// latencyBounds are the latency histograms' bucket bounds, in seconds: from
// 5 ms, which a small object read from local disk takes, to 5 minutes, which
// a multi-GiB transfer can.
var latencyBounds = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300}

// The storage attribute: how an object's body is stored.
const (
	storageBlob   = "blob"   // whole blobs, in a region that does not code
	storageCopies = "copies" // stripes of full copies, for chunks under stripeMinCoded
	storageCoded  = "coded"  // erasure-coded stripes
)

// sizeClass names the band n bytes fall in, the size_class attribute. The
// bands are few, so latencies of objects of like size are compared without
// multiplying the series.
func sizeClass(n int64) string {
	switch {
	case n < 1<<20:
		return "under_1MiB"
	case n < 16<<20:
		return "1MiB_16MiB"
	case n < 256<<20:
		return "16MiB_256MiB"
	default:
		return "256MiB_up"
	}
}

// newLatencyMetrics creates the latency instruments from mp. A failure to
// create one is logged and leaves a no-op: metrics never stop the backend.
func newLatencyMetrics(mp metric.MeterProvider, logger *zap.Logger) latencyMetrics {
	meter := mp.Meter(meterName)
	histogram := func(name, desc string) metric.Float64Histogram {
		h, err := meter.Float64Histogram(name, metric.WithUnit("s"), metric.WithDescription(desc),
			metric.WithExplicitBucketBoundaries(latencyBounds...))
		if err != nil {
			logger.Warn("latency metric not created", zap.String("metric", name), zap.Error(err))
			return noop.Float64Histogram{}
		}
		return h
	}
	return latencyMetrics{
		readFirstByte: histogram("ingot.s3.object_read.first_byte",
			"Time from a GetObject reaching the backend to the first byte of its body, for reads sent whole, by storage, tier, outcome and size_class"),
		readDuration: histogram("ingot.s3.object_read.duration",
			"Time from a GetObject reaching the backend to the last byte of its body, for reads sent whole, by storage, tier, outcome and size_class"),
		writeDuration: histogram("ingot.s3.object_write.duration",
			"Time from a PutObject or UploadPart reaching the backend to its success, by action, storage and size_class"),
	}
}

// recordWrite records a successful write of size body bytes, begun at start.
// action is PutObject or UploadPart.
func (m latencyMetrics) recordWrite(ctx context.Context, action, storage string, size int64, start time.Time) {
	m.writeDuration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(
		attribute.String("action", action), attribute.String("storage", storage),
		attribute.String("size_class", sizeClass(size))))
}

// writeStorage is how the backend stores a write of size body bytes: as a
// whole blob in a region that does not code; otherwise as copies under
// stripeMinCoded and coded from it. A body's first chunk is the shorter of
// its size and the longest chunk, which is far above stripeMinCoded, so a
// body of stripeMinCoded or more has at least one coded stripe.
func (b *Backend) writeStorage(size int64) string {
	switch {
	case b.stripeK == 0:
		return storageBlob
	case size >= stripeMinCoded:
		return storageCoded
	default:
		return storageCopies
	}
}

// objectRead is one GetObject's body read, which the reads of its stripes
// report to: whether any was coded or of copies, and whether any was
// degraded.
type objectRead struct {
	coded, copies, degraded atomic.Bool
}

type objectReadKey struct{}

// withObjectRead returns ctx carrying a new objectRead, and the read.
func withObjectRead(ctx context.Context) (context.Context, *objectRead) {
	r := new(objectRead)
	return context.WithValue(ctx, objectReadKey{}, r), r
}

// objectReadFrom returns the objectRead ctx carries; nil outside a GetObject.
func objectReadFrom(ctx context.Context) *objectRead {
	r, _ := ctx.Value(objectReadKey{}).(*objectRead)
	return r
}

// storage is the storage attribute of the read: coded when any stripe it
// read was coded, copies when any was of copies, and blob otherwise.
func (r *objectRead) storage() string {
	switch {
	case r.coded.Load():
		return storageCoded
	case r.copies.Load():
		return storageCopies
	default:
		return storageBlob
	}
}

// timeRead wraps a GetObject body of length bytes, begun at start, so that
// once it is read to the end and closed its time to first and to last byte
// are recorded. A read the client abandons records nothing: its time says
// how long the client took, not the backend.
func (m latencyMetrics) timeRead(ctx context.Context, read *objectRead, start time.Time, length int64, body io.ReadCloser) io.ReadCloser {
	return &timedBody{ReadCloser: body, ctx: ctx, m: m, obj: read, start: start, length: length}
}

// timedBody times the reads of a GetObject body and records them once, on
// the first Close.
type timedBody struct {
	io.ReadCloser
	ctx    context.Context
	m      latencyMetrics
	obj    *objectRead
	start  time.Time
	length int64

	firstByte time.Duration
	started   bool
	// read is the body bytes returned so far.
	read     int64
	finished bool
	once     sync.Once
}

// Read passes reads through, noting the first byte and when the body is
// read to the end: at EOF, or once the declared length has been returned,
// since a reader that trusts the length need not read again for EOF.
func (t *timedBody) Read(p []byte) (int, error) {
	n, err := t.ReadCloser.Read(p)
	if !t.started && (n > 0 || err == io.EOF) {
		t.started, t.firstByte = true, time.Since(t.start)
	}
	t.read += int64(n)
	if errors.Is(err, io.EOF) || (err == nil && t.read >= t.length) {
		t.finished = true
	}
	return n, err
}

func (t *timedBody) Close() error {
	t.once.Do(func() {
		if !t.finished {
			return
		}
		outcome := "healthy"
		if t.obj.degraded.Load() {
			outcome = "degraded"
		}
		// A body with any byte from the network was read from the network;
		// one served wholly from local disk, or with no body, was not.
		tier := "local"
		if tracing.Reads(t.ctx, tracing.BlobNetwork) > 0 {
			tier = "network"
		}
		attrs := metric.WithAttributes(attribute.String("storage", t.obj.storage()),
			attribute.String("tier", tier), attribute.String("outcome", outcome),
			attribute.String("size_class", sizeClass(t.length)))
		t.m.readFirstByte.Record(t.ctx, t.firstByte.Seconds(), attrs)
		t.m.readDuration.Record(t.ctx, time.Since(t.start).Seconds(), attrs)
	})
	return t.ReadCloser.Close()
}
