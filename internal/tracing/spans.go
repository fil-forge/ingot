package tracing

import (
	"context"
	"errors"
	"sync/atomic"

	"github.com/fil-forge/versitygw/s3err"
	"github.com/valyala/fasthttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Start starts a span on ingot's tracer as a child of the span in ctx, or as
// the root of a new trace when ctx carries none (background work).
func Start(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	return Tracer().Start(ctx, name, trace.WithAttributes(attrs...))
}

// StartClient is Start for a call to another service made without the
// instrumented HTTP client.
func StartClient(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	return Tracer().Start(ctx, name, trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attrs...))
}

// Carry returns the span in ctx in a form a task's arguments can hold, for
// Resume to continue on the worker that runs the task; empty when ctx carries
// no span.
func Carry(ctx context.Context) string {
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	return carrier.Get(traceparent)
}

// Resume returns ctx with the span Carry carried as its span, so a span
// started in it joins that span's trace as its child. ctx is returned as it
// is when carried is empty or malformed.
func Resume(ctx context.Context, carried string) context.Context {
	if carried == "" {
		return ctx
	}
	return propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{traceparent: carried})
}

// StartLinked is Start with a link to the span in to, for a span whose work
// continues in another trace.
func StartLinked(ctx context.Context, name string, to context.Context) (context.Context, trace.Span) {
	return Tracer().Start(ctx, name, trace.WithLinks(trace.LinkFromContext(to)))
}

const traceparent = "traceparent"

// End records err on span and ends it. An [s3err.S3Error] (NoSuchKey and the
// rest of the S3 error table) is an outcome the response carries, so it does
// not mark the span as failed.
func End(span trace.Span, err error) {
	var s3e s3err.S3Error
	if err != nil && !errors.As(err, &s3e) {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
}

// ReadSource is the tier a read was served from.
type ReadSource int

const (
	// BlockLocal is a block read from local blob storage (the cache).
	BlockLocal ReadSource = iota
	// BlockLog is a catalog block read from the local log.
	BlockLog
	// BlockCache is a block read from the in-memory block cache.
	BlockCache
	// BlockNetwork is a block fetched from Forge.
	BlockNetwork
	// BlobLocal is a body blob streamed from local blob storage (the cache).
	BlobLocal
	// BlobNetwork is a body blob streamed from Forge.
	BlobNetwork
	numReadSources
)

var readSourceAttrs = [numReadSources]string{
	BlockLocal:   "ingot.reads.blocks.local",
	BlockLog:     "ingot.reads.blocks.log",
	BlockCache:   "ingot.reads.blocks.cache",
	BlockNetwork: "ingot.reads.blocks.network",
	BlobLocal:    "ingot.reads.blobs.local",
	BlobNetwork:  "ingot.reads.blobs.network",
}

// readCounts tallies one request's reads by source. Reads within a request
// can run concurrently, so the counters are atomic.
type readCounts [numReadSources]atomic.Int64

type readCountsKey struct{}

// CountRead records that a read in ctx's request was served from src. The
// counts land on the request's server span as ingot.reads.* attributes. A
// context outside any request (background work) counts nothing.
func CountRead(ctx context.Context, src ReadSource) {
	if rc, ok := ctx.Value(readCountsKey{}).(*readCounts); ok {
		rc[src].Add(1)
	}
}

// Reads returns how many reads in ctx's request so far were served from src;
// 0 for a context outside any request.
func Reads(ctx context.Context, src ReadSource) int64 {
	if rc, ok := ctx.Value(readCountsKey{}).(*readCounts); ok {
		return rc[src].Load()
	}
	return 0
}

// WithReadCounts returns ctx counting its reads apart from any request's, for
// work one request waits on that runs outside it.
func WithReadCounts(ctx context.Context) context.Context {
	return context.WithValue(ctx, readCountsKey{}, new(readCounts))
}

// ReadCounts returns the reads counted in ctx so far, by source, in a form a
// task's result can hold; nil when there were none.
func ReadCounts(ctx context.Context) []int64 {
	rc, ok := ctx.Value(readCountsKey{}).(*readCounts)
	if !ok {
		return nil
	}
	var out []int64
	for src := range numReadSources {
		if n := rc[src].Load(); n > 0 {
			if out == nil {
				out = make([]int64, numReadSources)
			}
			out[src] = n
		}
	}
	return out
}

// AddReads adds counts, as ReadCounts returned them, to the reads of ctx's
// request.
func AddReads(ctx context.Context, counts []int64) {
	rc, ok := ctx.Value(readCountsKey{}).(*readCounts)
	if !ok {
		return
	}
	for src, n := range counts {
		if src < int(numReadSources) {
			rc[src].Add(n)
		}
	}
}

func attachReadCounts(rc *fasthttp.RequestCtx) *readCounts {
	counts := new(readCounts)
	rc.SetUserValue(readCountsKey{}, counts)
	return counts
}

func (c *readCounts) attributes() []attribute.KeyValue {
	var attrs []attribute.KeyValue
	for src := range numReadSources {
		if n := c[src].Load(); n > 0 {
			attrs = append(attrs, attribute.Int64(readSourceAttrs[src], n))
		}
	}
	return attrs
}
