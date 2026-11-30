package ingot

import (
	"errors"
	"net/http"

	"github.com/fil-forge/versitygw/metrics"
	"github.com/fil-forge/versitygw/s3err"
	"github.com/gofiber/fiber/v3"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/zap"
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
// method.
//
// versitygw does not call Send for a request whose handler panics, which its
// recover middleware answers 500; countUnsent, one of Ingot's middlewares,
// counts those. Nothing counts the requests versitygw answers
// before any middleware runs: headers over its 8 KB limit (431), a request it
// cannot parse (400), and a declared body over the object size limit (413).
type requestMetrics struct {
	requests metric.Int64Counter
}

// sentKey is the request user value Send sets, so countUnsent can tell a
// request already counted.
type sentKey struct{}

var _ metrics.Manager = requestMetrics{}

// newRequestMetrics creates the request counter from mp. A failure to create
// it is logged and leaves it a no-op: metrics never stop the server.
func newRequestMetrics(mp metric.MeterProvider, logger *zap.Logger) requestMetrics {
	m := requestMetrics{requests: noop.Int64Counter{}}
	c, err := mp.Meter(requestMeterName).Int64Counter("ingot.s3.requests", metric.WithUnit("{request}"),
		metric.WithDescription("S3 requests, by S3 action and response status class"))
	if err != nil {
		logger.Warn("request metric not created", zap.String("metric", "ingot.s3.requests"), zap.Error(err))
		return m
	}
	m.requests = c
	return m
}

// Send counts one request. count (bytes or objects) is not used. status is
// the success status versitygw will send, 0 meaning 200; an error decides the
// status instead, as it does the response's.
func (m requestMetrics) Send(ctx fiber.Ctx, err error, action string, _ int64, status int) {
	ctx.RequestCtx().SetUserValue(sentKey{}, true)
	m.count(ctx, actionName(action), statusClass(err, status))
}

// countUnsent is a middleware that counts a request versitygw did not pass to
// Send because it panicked, or returned an error past versitygw's own
// handling. Both reach versitygw's global error handler, which answers 500,
// so the request counts as 5xx, with action unknownAction: versitygw does not
// report the action then. A panic carries on to versitygw's recover
// middleware.
func (m requestMetrics) countUnsent(c fiber.Ctx) (err error) {
	defer func() {
		r := recover()
		if r == nil && err == nil {
			return
		}
		if c.RequestCtx().UserValue(sentKey{}) == nil {
			m.count(c, unknownAction, "5xx")
		}
		if r != nil {
			panic(r)
		}
	}()
	return c.Next()
}

// count adds one request to the counter.
func (m requestMetrics) count(ctx fiber.Ctx, action, class string) {
	m.requests.Add(ctx.Context(), 1, metric.WithAttributes(
		attribute.String("action", action),
		attribute.String("status_class", class),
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
