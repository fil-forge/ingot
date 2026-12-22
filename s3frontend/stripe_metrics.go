package s3frontend

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/fil-forge/ucantone/did"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/zap"

	"github.com/fil-forge/ingot/blockstore"
)

// stripeMetrics counts the reads of stripes by how they went, and the pieces
// that failed them. A degraded read succeeds, so the request metrics do not
// show it, and until repair exists it is the sign a node's data needs
// attention.
type stripeMetrics struct {
	reads, pieceFailures metric.Int64Counter
}

// newStripeMetrics creates the stripe read instruments. A failure to create
// one is logged and leaves a no-op: metrics never stop the backend.
func newStripeMetrics(mp metric.MeterProvider, logger *zap.Logger) *stripeMetrics {
	meter := mp.Meter(meterName)
	counter := func(name, unit, desc string) metric.Int64Counter {
		c, err := meter.Int64Counter(name, metric.WithUnit(unit), metric.WithDescription(desc))
		if err != nil {
			logger.Warn("stripe metric not created", zap.String("metric", name), zap.Error(err))
			return noop.Int64Counter{}
		}
		return c
	}
	return &stripeMetrics{
		reads: counter("ingot.stripes.reads", "{read}",
			"Reads of a stripe, by outcome: healthy, degraded (a piece or copy failed and the read went on without it) or unreadable"),
		pieceFailures: counter("ingot.stripes.piece_failures", "{failure}",
			"Pieces or copies of a stripe that failed a read, by reason (no_answer, stall, not_allocated, internal_error, wrong_bytes) and node"),
	}
}

// stripeRead is one read of a stripe, counted once when it ends.
type stripeRead struct {
	ctx      context.Context
	metrics  *stripeMetrics
	obj      *objectRead
	degraded atomic.Bool
	// unreadable is set by the reader's own goroutine.
	unreadable bool
	once       sync.Once
}

// startRead begins a read of a stripe: it returns the read, and ctx carrying
// the request's node memory (a new one when it has none) and a report of the
// read tier's failures, which count against the read.
func (m *stripeMetrics) startRead(ctx context.Context) (*stripeRead, context.Context) {
	r := &stripeRead{ctx: ctx, metrics: m, obj: objectReadFrom(ctx)}
	ctx = blockstore.WithFailureReport(blockstore.WithNodeMemory(ctx), func(node did.DID, f blockstore.Failure) {
		r.markDegraded()
		r.pieceFailure(string(f), node)
	})
	return r, ctx
}

// markDegraded records that the read went on without a piece or copy, and so
// did the object read it is part of.
func (r *stripeRead) markDegraded() {
	r.degraded.Store(true)
	if r.obj != nil {
		r.obj.degraded.Store(true)
	}
}

// pieceFailure counts a piece or copy that failed the read on node for
// reason.
func (r *stripeRead) pieceFailure(reason string, node did.DID) {
	if r.metrics == nil {
		return
	}
	r.metrics.pieceFailures.Add(r.ctx, 1, metric.WithAttributes(
		attribute.String("reason", reason), attribute.String("node", node.String())))
}

// done counts the read by its outcome, once.
func (r *stripeRead) done() {
	r.once.Do(func() {
		if r.metrics == nil {
			return
		}
		outcome := "healthy"
		switch {
		case r.unreadable:
			outcome = "unreadable"
		case r.degraded.Load():
			outcome = "degraded"
		}
		r.metrics.reads.Add(r.ctx, 1, metric.WithAttributes(attribute.String("outcome", outcome)))
	})
}
