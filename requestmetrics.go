package ingot

import (
	"context"
	"errors"
	"net/http"

	"github.com/fil-forge/versitygw/metrics"
	"github.com/fil-forge/versitygw/s3err"
	"github.com/gofiber/fiber/v3"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/zap"

	"github.com/fil-forge/ingot/internal/cause"
	"github.com/fil-forge/ingot/internal/tracing"
)

// requestMeterName is the instrumentation scope of the request counter.
const requestMeterName = "github.com/fil-forge/ingot"

// unknownAction is the action attribute of a request versitygw rejected
// before it knew the S3 operation: a failed URL decode, or the concurrency
// limit's SlowDown.
const unknownAction = "unknown"

// requestMetrics is the versitygw metrics.Manager: versitygw calls Send once
// per S3 request, with the request's S3 action and outcome, including the
// requests it rejects before routing. It counts them as ingot.s3.requests by
// action (PutObject, UploadPart, ...) and status class (2xx, 3xx, 4xx, 5xx),
// which Caddy's metrics cannot tell apart: several operations share an HTTP
// method. A 5xx also carries a reason (failureReason), so every server error
// is accounted for by cause without its log line. For a successful write
// that changes a bucket's catalog it also records how many catalog blocks
// (MST nodes and manifests) the request fetched from Forge, the round trips
// the write waited on: a block served from memory or local disk costs none.
//
// versitygw does not call Send for a request whose handler panics, which its
// recover middleware answers 500; countUnsent, one of Ingot's middlewares,
// counts those. Nothing counts the requests versitygw answers
// before any middleware runs: headers over its 8 KB limit (431), a request it
// cannot parse (400), and a declared body over the object size limit (413).
type requestMetrics struct {
	requests     metric.Int64Counter
	networkReads metric.Int64Histogram
}

// sentKey is the request user value Send sets, so countUnsent can tell a
// request already counted.
type sentKey struct{}

var _ metrics.Manager = requestMetrics{}

// catalogWrites are the actions whose writes change a bucket's catalog, the
// ones ingot.s3.catalog_network_reads records: the object writes, and the
// per-version tag and lock writes, which splice the MST from root to leaf
// the same way.
var catalogWrites = map[string]bool{
	metrics.ActionPutObject:               true,
	metrics.ActionCompleteMultipartUpload: true,
	metrics.ActionCopyObject:              true,
	metrics.ActionDeleteObject:            true,
	metrics.ActionDeleteObjects:           true,
	metrics.ActionPutObjectTagging:        true,
	metrics.ActionDeleteObjectTagging:     true,
	metrics.ActionPutObjectRetention:      true,
	metrics.ActionPutObjectLegalHold:      true,
}

// networkReadBounds are the catalog network read histogram's bucket bounds.
// A write walks one path from the MST's root to a leaf, so a cold one reads
// about as many blocks as the tree is deep.
var networkReadBounds = []float64{0, 1, 2, 3, 4, 6, 8, 12, 16, 32}

// newRequestMetrics creates the request instruments from mp. A failure to
// create one is logged and leaves it a no-op: metrics never stop the server.
func newRequestMetrics(mp metric.MeterProvider, logger *zap.Logger) requestMetrics {
	meter := mp.Meter(requestMeterName)
	m := requestMetrics{requests: noop.Int64Counter{}, networkReads: noop.Int64Histogram{}}
	if c, err := meter.Int64Counter("ingot.s3.requests", metric.WithUnit("{request}"),
		metric.WithDescription("S3 requests, by S3 action and response status class")); err == nil {
		m.requests = c
	} else {
		logger.Warn("request metric not created", zap.String("metric", "ingot.s3.requests"), zap.Error(err))
	}
	if h, err := meter.Int64Histogram("ingot.s3.catalog_network_reads", metric.WithUnit("{read}"),
		metric.WithDescription("Catalog blocks fetched from Forge by each successful write that changes a bucket's catalog, by S3 action"),
		metric.WithExplicitBucketBoundaries(networkReadBounds...)); err == nil {
		m.networkReads = h
	} else {
		logger.Warn("request metric not created", zap.String("metric", "ingot.s3.catalog_network_reads"), zap.Error(err))
	}
	return m
}

// Send counts one request, and records a successful catalog write's network
// reads. count (bytes or objects) is not used. status is the success status
// versitygw will send, 0 meaning 200; an error decides the status instead, as
// it does the response's. versitygw calls Send once the backend has answered,
// so the request's reads are all counted.
func (m requestMetrics) Send(ctx fiber.Ctx, err error, action string, _ int64, status int) {
	ctx.RequestCtx().SetUserValue(sentKey{}, true)
	name := actionName(action)
	m.count(ctx, name, statusClass(err, status), err)
	if err == nil && catalogWrites[action] {
		// The read counts live on the fasthttp request, not on fiber's
		// user context.
		reads := tracing.Reads(ctx.RequestCtx(), tracing.BlockNetwork)
		m.networkReads.Record(ctx.Context(), reads, metric.WithAttributes(attribute.String("action", name)))
	}
}

// countUnsent is a middleware that counts a request versitygw did not pass to
// Send because it panicked, or returned an error past versitygw's own
// handling. Both reach versitygw's global error handler, which answers 500,
// so the request counts as 5xx, with action unknownAction: versitygw does not
// report the action then. Its reason is panic, or the error's reason. A
// panic carries on to versitygw's recover middleware.
func (m requestMetrics) countUnsent(c fiber.Ctx) (err error) {
	defer func() {
		r := recover()
		if r == nil && err == nil {
			return
		}
		if c.RequestCtx().UserValue(sentKey{}) == nil {
			if r != nil {
				m.countPanic(c)
			} else {
				m.count(c, unknownAction, "5xx", err)
			}
		}
		if r != nil {
			panic(r)
		}
	}()
	return c.Next()
}

// count adds one request to the counter. A 5xx carries the reason err
// failed it; no other class has a reason attribute.
func (m requestMetrics) count(ctx fiber.Ctx, action, class string, err error) {
	if class != "5xx" {
		m.requests.Add(ctx.Context(), 1, metric.WithAttributes(
			attribute.String("action", action),
			attribute.String("status_class", class),
		))
		return
	}
	m.add5xx(ctx, action, failureReason(err))
}

// countPanic counts a request whose handler panicked before Send.
func (m requestMetrics) countPanic(ctx fiber.Ctx) {
	m.add5xx(ctx, unknownAction, reasonPanic)
}

func (m requestMetrics) add5xx(ctx fiber.Ctx, action, reason string) {
	m.requests.Add(ctx.Context(), 1, metric.WithAttributes(
		attribute.String("action", action),
		attribute.String("status_class", "5xx"),
		attribute.String("reason", reason),
	))
}

// Close is a no-op: the meter provider's lifecycle belongs to the host.
func (requestMetrics) Close() {}

// actionName is the S3 operation's name for a versitygw action constant
// ("s3_PutObject" is "PutObject"). A request rejected before routing, or an
// action versitygw does not list, is unknownAction.
func actionName(action string) string {
	if action == "" || action == metrics.ActionUndetected {
		return unknownAction
	}
	if a, ok := metrics.ActionMap[action]; ok {
		return a.Name
	}
	return unknownAction
}

// statusClass is the class of the response status a request ends with: an
// [s3err.S3Error] carries its own status, any other error is a 500, and a
// success sends status, or 200 when it is 0.
func statusClass(err error, status int) string {
	if err != nil {
		var s3e s3err.S3Error
		if errors.As(err, &s3e) {
			status = s3e.StatusCode()
		} else {
			status = http.StatusInternalServerError
		}
	}
	switch {
	case status == 0, status >= 200 && status < 300:
		return "2xx"
	case status >= 300 && status < 400:
		return "3xx"
	case status >= 400 && status < 500:
		return "4xx"
	default:
		return "5xx"
	}
}

// The reasons of a 5xx that no cause tag names.
const (
	reasonPostgres = "postgres"
	reasonCanceled = "canceled"
	reasonTimeout  = "timeout"
	reasonPanic    = "panic"
	reasonOther    = "other"
)

// failureReason is the reason label of a request that ended in a 5xx: the S3
// error code of a server error from the S3 error table (SlowDown,
// ServiceUnavailable, ...); the step a cause tag names (blob_allocate,
// blob_put, blob_accept, forge_read); postgres for an error from Postgres or
// from connecting to it; canceled or timeout for a context's end; and other
// for the rest. Every value comes from a fixed set, so the label adds a
// handful of series per action.
func failureReason(err error) string {
	var s3e s3err.S3Error
	if errors.As(err, &s3e) {
		return s3e.BaseError().Code
	}
	if c, ok := cause.Of(err); ok {
		return string(c)
	}
	var pgErr *pgconn.PgError
	var connectErr *pgconn.ConnectError
	if errors.As(err, &pgErr) || errors.As(err, &connectErr) {
		return reasonPostgres
	}
	switch {
	case errors.Is(err, context.Canceled):
		return reasonCanceled
	case errors.Is(err, context.DeadlineExceeded):
		return reasonTimeout
	}
	return reasonOther
}
