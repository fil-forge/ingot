package ingot

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/fil-forge/libforge/identity"
	"github.com/fil-forge/versitygw/metrics"
	"github.com/fil-forge/versitygw/s3err"
	"github.com/gofiber/fiber/v3"
	"github.com/gofiber/fiber/v3/middleware/recover"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/zap"

	"github.com/fil-forge/ingot/config"
	"github.com/fil-forge/ingot/iam"
	"github.com/fil-forge/ingot/internal/cause"
	"github.com/fil-forge/ingot/internal/tracing"
)

// requestCounts reads ingot.s3.requests, keyed by its action, status_class
// and reason attributes; reason is empty when absent, as it is for every
// class but 5xx.
func requestCounts(t *testing.T, reader *sdkmetric.ManualReader) map[[3]string]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm), "collect")
	got := map[[3]string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "ingot.s3.requests" {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok, "ingot.s3.requests is a sum")
			require.True(t, sum.IsMonotonic, "ingot.s3.requests is a counter")
			for _, dp := range sum.DataPoints {
				action, _ := dp.Attributes.Value(attribute.Key("action"))
				class, _ := dp.Attributes.Value(attribute.Key("status_class"))
				reason, hasReason := dp.Attributes.Value(attribute.Key("reason"))
				require.Equal(t, class.AsString() == "5xx", hasReason, "reason on %v", dp.Attributes.ToSlice())
				want := 2
				if hasReason {
					want = 3
				}
				require.Equal(t, want, dp.Attributes.Len(), "attributes on %v", dp.Attributes.ToSlice())
				got[[3]string{action.AsString(), class.AsString(), reason.AsString()}] = dp.Value
			}
		}
	}
	return got
}

// sendThroughFiber calls m.Send from inside a request's handler, behind the
// tracing middleware, as versitygw does, after the handler has made
// networkReads catalog block reads from Forge and one from memory.
func sendThroughFiber(t *testing.T, m requestMetrics, err error, action string, status int, networkReads int) {
	t.Helper()
	app := fiber.New()
	app.Use(tracing.Middleware())
	app.Get("/bucket/key", func(c fiber.Ctx) error {
		for range networkReads {
			tracing.CountRead(c.RequestCtx(), tracing.BlockNetwork)
		}
		tracing.CountRead(c.RequestCtx(), tracing.BlockCache)
		m.Send(c, err, action, 0, status)
		return nil
	})
	_, terr := app.Test(httptest.NewRequest(http.MethodGet, "/bucket/key", nil))
	require.NoError(t, terr, "app.Test")
}

// TestRequestMetrics_CountUnsent: behind versitygw's recover middleware, a
// request whose handler panics or returns an error without reaching Send is
// counted once, as unknown and 5xx; one Send counted, or one that succeeds
// without it, is not counted again.
func TestRequestMetrics_CountUnsent(t *testing.T) {
	tests := []struct {
		name    string
		handler func(m requestMetrics) fiber.Handler
		want    map[[3]string]int64
	}{
		{
			name:    "panic before Send",
			handler: func(requestMetrics) fiber.Handler { return func(fiber.Ctx) error { panic("backend bug") } },
			want:    map[[3]string]int64{{unknownAction, "5xx", "panic"}: 1},
		},
		{
			name: "panic after Send",
			handler: func(m requestMetrics) fiber.Handler {
				return func(c fiber.Ctx) error {
					m.Send(c, nil, metrics.ActionGetObject, 0, 0)
					panic("late bug")
				}
			},
			want: map[[3]string]int64{{"GetObject", "2xx", ""}: 1},
		},
		{
			name:    "error before Send",
			handler: func(requestMetrics) fiber.Handler { return func(fiber.Ctx) error { return errors.New("unhandled") } },
			want:    map[[3]string]int64{{unknownAction, "5xx", "other"}: 1},
		},
		{
			name: "success without Send",
			handler: func(requestMetrics) fiber.Handler {
				return func(c fiber.Ctx) error { return c.SendStatus(http.StatusOK) }
			},
			want: map[[3]string]int64{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reader := sdkmetric.NewManualReader()
			m := newRequestMetrics(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)), zap.NewNop())
			app := fiber.New()
			app.Use(recover.New())
			app.Use(m.countUnsent)
			app.Get("/bucket/key", tt.handler(m))
			res, err := app.Test(httptest.NewRequest(http.MethodGet, "/bucket/key", nil))
			require.NoError(t, err, "app.Test")
			require.NoError(t, res.Body.Close())
			require.Equal(t, tt.want, requestCounts(t, reader))
		})
	}
}

// TestBuildS3API_CountsRequests: a request through the S3 API is counted
// under its S3 action and status class. A GET on an object rejected at
// authentication is a GetObject answered 4xx, since the action is known once
// the request is routed.
func TestBuildS3API_CountsRequests(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	prev := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(prev) })

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	id, err := identity.New("", "did:web:ingot.test")
	require.NoError(t, err)
	svc := iam.New(neverAuthorizer{}, iam.NewKeyProofs(), iam.NewVerificationKeyCache(), iam.NewTenantCache())
	t.Cleanup(func() { require.NoError(t, svc.Shutdown()) })
	cfg := config.ServerConfig{Region: "us-east-1", MaxConnections: 16, MaxRequests: 16}
	// No backend: authentication rejects the request before it reaches one.
	api, err := buildS3API(nil, cfg, svc, id, zap.NewNop())
	require.NoError(t, err)
	addr := serveS3API(t, api)

	for range 2 {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/bucket/key", nil)
		require.NoError(t, err)
		req.Header.Set("Authorization", "not a signature")
		res, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		require.NoError(t, res.Body.Close())
		require.GreaterOrEqual(t, res.StatusCode, 400, "the request is rejected")
		require.Less(t, res.StatusCode, 500, "the request is rejected as the client's fault")
	}
	// The health check and DID document are not S3 requests.
	for _, path := range []string{"/health", "/.well-known/did.json"} {
		res, err := http.Get("http://" + addr + path)
		require.NoError(t, err)
		require.NoError(t, res.Body.Close())
	}

	require.Equal(t, map[[3]string]int64{{"GetObject", "4xx", ""}: 2}, requestCounts(t, reader))
}

// TestRequestMetrics_Send: Send counts a request under the S3 operation's
// name and the class of the status its response carries, and a 5xx under
// its reason.
func TestRequestMetrics_Send(t *testing.T) {
	tests := []struct {
		name       string
		err        error
		action     string
		status     int
		wantName   string
		wantClass  string
		wantReason string
	}{
		{name: "success, default status", action: metrics.ActionPutObject, wantName: "PutObject", wantClass: "2xx"},
		{name: "success, explicit status", action: metrics.ActionDeleteObject, status: http.StatusNoContent, wantName: "DeleteObject", wantClass: "2xx"},
		{name: "S3 client error", err: s3err.GetAPIError(s3err.ErrNoSuchKey), action: metrics.ActionGetObject, wantName: "GetObject", wantClass: "4xx"},
		{name: "S3 not modified", err: s3err.GetAPIError(s3err.ErrNotModified), action: metrics.ActionHeadObject, wantName: "HeadObject", wantClass: "3xx"},
		{name: "S3 server error", err: s3err.GetAPIError(s3err.ErrSlowDown), action: metrics.ActionUploadPart, wantName: "UploadPart", wantClass: "5xx", wantReason: "SlowDown"},
		{name: "wrapped S3 error", err: errors.Join(errors.New("context"), s3err.GetAPIError(s3err.ErrNoSuchBucket)), action: metrics.ActionListObjectsV2, wantName: "ListObjectsV2", wantClass: "4xx"},
		{name: "other error", err: errors.New("hilt: connection refused"), action: metrics.ActionCompleteMultipartUpload, wantName: "CompleteMultipartUpload", wantClass: "5xx", wantReason: "other"},
		{name: "rejected before routing", err: s3err.GetAPIError(s3err.ErrSlowDown), action: metrics.ActionUndetected, wantName: unknownAction, wantClass: "5xx", wantReason: "SlowDown"},
		{name: "no action", action: "", wantName: unknownAction, wantClass: "2xx"},
		{name: "unlisted action", action: "s3_NotAnAction", wantName: unknownAction, wantClass: "2xx"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reader := sdkmetric.NewManualReader()
			m := newRequestMetrics(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)), zap.NewNop())
			sendThroughFiber(t, m, tt.err, tt.action, tt.status, 0)
			require.Equal(t, map[[3]string]int64{{tt.wantName, tt.wantClass, tt.wantReason}: 1}, requestCounts(t, reader))
		})
	}
}

// TestFailureReason: a 5xx's reason names the S3 error code, the step a
// cause tag names, Postgres, or a context's end, through any wrapping.
func TestFailureReason(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{name: "S3 server error", err: s3err.GetAPIError(s3err.ErrSlowDown), want: "SlowDown"},
		{name: "Ingot's ServiceUnavailable", err: s3err.APIError{Code: "ServiceUnavailable", HTTPStatusCode: http.StatusServiceUnavailable}, want: "ServiceUnavailable"},
		{name: "blob allocation", err: fmt.Errorf("put ingest: %w", cause.Tag(cause.BlobAllocate, errors.New("no storage providers available"))), want: "blob_allocate"},
		{name: "blob PUT", err: fmt.Errorf("split body: %w", cause.Tag(cause.BlobPut, errors.New("uploading blob: 502 Bad Gateway"))), want: "blob_put"},
		{name: "blob accept", err: cause.Tag(cause.BlobAccept, errors.New("failure in accept receipt")), want: "blob_accept"},
		{name: "Forge read", err: fmt.Errorf("tree lookup: %w", cause.Tag(cause.ForgeRead, errors.New("no location of the blob could be read"))), want: "forge_read"},
		{name: "Postgres error", err: fmt.Errorf("registry: get bucket: %w", &pgconn.PgError{Code: "53300", Message: "sorry, too many clients already"}), want: "postgres"},
		{name: "Postgres connect error", err: fmt.Errorf("acquire: %w", &pgconn.ConnectError{}), want: "postgres"},
		{name: "context canceled", err: fmt.Errorf("commit: %w", context.Canceled), want: "canceled"},
		{name: "deadline exceeded", err: fmt.Errorf("authorize: %w", context.DeadlineExceeded), want: "timeout"},
		{name: "other error", err: errors.New("hilt: connection refused"), want: "other"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, failureReason(tt.err))
		})
	}
}

// readHistogram is one action's ingot.s3.catalog_network_reads data point.
type readHistogram struct {
	bounds []float64
	count  uint64
	sum    int64
}

// networkReadHistograms reads ingot.s3.catalog_network_reads, keyed by its
// action attribute.
func networkReadHistograms(t *testing.T, reader *sdkmetric.ManualReader) map[string]readHistogram {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm), "collect")
	got := map[string]readHistogram{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "ingot.s3.catalog_network_reads" {
				continue
			}
			h, ok := m.Data.(metricdata.Histogram[int64])
			require.True(t, ok, "ingot.s3.catalog_network_reads is a histogram")
			for _, dp := range h.DataPoints {
				require.Equal(t, 1, dp.Attributes.Len(), "attributes on %v", dp.Attributes.ToSlice())
				action, _ := dp.Attributes.Value(attribute.Key("action"))
				got[action.AsString()] = readHistogram{bounds: dp.Bounds, count: dp.Count, sum: dp.Sum}
			}
		}
	}
	return got
}

// TestRequestMetrics_CatalogNetworkReads: a successful write that changes a
// bucket's catalog records the catalog blocks its request fetched from Forge,
// not those served locally, under its action, a write with none recording 0.
// A failed write and a request that writes no catalog record nothing.
func TestRequestMetrics_CatalogNetworkReads(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	m := newRequestMetrics(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)), zap.NewNop())

	sendThroughFiber(t, m, nil, metrics.ActionPutObject, 0, 3)
	sendThroughFiber(t, m, nil, metrics.ActionPutObject, 0, 5)
	sendThroughFiber(t, m, nil, metrics.ActionCompleteMultipartUpload, 0, 4)
	sendThroughFiber(t, m, nil, metrics.ActionCopyObject, 0, 1)
	sendThroughFiber(t, m, nil, metrics.ActionDeleteObject, http.StatusNoContent, 0)
	sendThroughFiber(t, m, nil, metrics.ActionDeleteObjects, 0, 2)
	sendThroughFiber(t, m, nil, metrics.ActionPutObjectTagging, 0, 3)
	sendThroughFiber(t, m, nil, metrics.ActionDeleteObjectTagging, http.StatusNoContent, 1)
	sendThroughFiber(t, m, nil, metrics.ActionPutObjectRetention, 0, 2)
	sendThroughFiber(t, m, nil, metrics.ActionPutObjectLegalHold, 0, 0)
	sendThroughFiber(t, m, s3err.GetAPIError(s3err.ErrPreconditionFailed), metrics.ActionPutObject, 0, 7)
	sendThroughFiber(t, m, nil, metrics.ActionGetObject, 0, 6)
	sendThroughFiber(t, m, nil, metrics.ActionUploadPart, 0, 6)

	bounds := []float64{0, 1, 2, 3, 4, 6, 8, 12, 16, 32}
	require.Equal(t, map[string]readHistogram{
		"PutObject":               {bounds: bounds, count: 2, sum: 8},
		"CompleteMultipartUpload": {bounds: bounds, count: 1, sum: 4},
		"CopyObject":              {bounds: bounds, count: 1, sum: 1},
		"DeleteObject":            {bounds: bounds, count: 1, sum: 0},
		"DeleteObjects":           {bounds: bounds, count: 1, sum: 2},
		"PutObjectTagging":        {bounds: bounds, count: 1, sum: 3},
		"DeleteObjectTagging":     {bounds: bounds, count: 1, sum: 1},
		"PutObjectRetention":      {bounds: bounds, count: 1, sum: 2},
		"PutObjectLegalHold":      {bounds: bounds, count: 1, sum: 0},
	}, networkReadHistograms(t, reader))
}
