package s3frontend

import (
	"context"
	"io"
	"sync"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/zap"
)

// transferMetrics counts object body bytes: those GetObject sends to clients
// (egress) and those PutObject and UploadPart receive from them (ingress).
// Copies stay inside Ingot and count as neither. It also records the sizes of
// the objects uploads commit and of the multipart parts they store.
type transferMetrics struct {
	egress     metric.Int64Counter
	ingress    metric.Int64Counter
	objectSize metric.Int64Histogram
	partSize   metric.Int64Histogram
}

// objectSizeBounds are the object size histogram's bucket bounds: powers of
// 4 from 1 KiB to 1 TiB.
var objectSizeBounds = powersOf4(1<<10, 1<<40)

// partSizeBounds are the part size histogram's bucket bounds: powers of 4
// from 1 MiB to 4 GiB. S3 parts are at most 5 GiB, and all but the last at
// least 5 MiB.
var partSizeBounds = powersOf4(1<<20, 1<<32)

// powersOf4 returns the powers of 4 times lo up to hi, as histogram bounds.
func powersOf4(lo, hi int64) []float64 {
	var bounds []float64
	for b := lo; b <= hi; b *= 4 {
		bounds = append(bounds, float64(b))
	}
	return bounds
}

// The upload attribute on the object size histogram: how the object was
// uploaded.
var (
	uploadSingle    = metric.WithAttributes(attribute.String("upload", "single"))
	uploadMultipart = metric.WithAttributes(attribute.String("upload", "multipart"))
)

// newTransferMetrics creates the transfer instruments from mp. A failure to
// create an instrument is logged and leaves that instrument a no-op: metrics
// never stop the backend.
func newTransferMetrics(mp metric.MeterProvider, logger *zap.Logger) transferMetrics {
	meter := mp.Meter(meterName)
	m := transferMetrics{egress: noop.Int64Counter{}, ingress: noop.Int64Counter{},
		objectSize: noop.Int64Histogram{}, partSize: noop.Int64Histogram{}}
	if c, err := meter.Int64Counter("ingot.s3.object_egress_bytes", metric.WithUnit("By"),
		metric.WithDescription("Object body bytes GetObject sent to clients")); err == nil {
		m.egress = c
	} else {
		logger.Warn("transfer metric not created", zap.String("metric", "ingot.s3.object_egress_bytes"), zap.Error(err))
	}
	if c, err := meter.Int64Counter("ingot.s3.object_ingress_bytes", metric.WithUnit("By"),
		metric.WithDescription("Object body bytes PutObject and UploadPart received from clients, whether or not the write succeeded")); err == nil {
		m.ingress = c
	} else {
		logger.Warn("transfer metric not created", zap.String("metric", "ingot.s3.object_ingress_bytes"), zap.Error(err))
	}
	if h, err := meter.Int64Histogram("ingot.s3.object_size", metric.WithUnit("By"),
		metric.WithDescription("Sizes of the objects PutObject and CompleteMultipartUpload committed, by upload: single or multipart"),
		metric.WithExplicitBucketBoundaries(objectSizeBounds...)); err == nil {
		m.objectSize = h
	} else {
		logger.Warn("transfer metric not created", zap.String("metric", "ingot.s3.object_size"), zap.Error(err))
	}
	if h, err := meter.Int64Histogram("ingot.multipart.part_size", metric.WithUnit("By"),
		metric.WithDescription("Sizes of the parts UploadPart stored"),
		metric.WithExplicitBucketBoundaries(partSizeBounds...)); err == nil {
		m.partSize = h
	} else {
		logger.Warn("transfer metric not created", zap.String("metric", "ingot.multipart.part_size"), zap.Error(err))
	}
	return m
}

// recordObject records the size of an object an upload committed; multipart
// is set for a CompleteMultipartUpload.
func (m transferMetrics) recordObject(ctx context.Context, size int64, multipart bool) {
	upload := uploadSingle
	if multipart {
		upload = uploadMultipart
	}
	m.objectSize.Record(ctx, size, upload)
}

// recordPart records the size of a part UploadPart stored.
func (m transferMetrics) recordPart(ctx context.Context, size int64) {
	m.partSize.Record(ctx, size)
}

// countEgress wraps a GetObject body so the bytes read from it, which is what
// the response streams to the client, are recorded when the body is closed.
// A client that disconnects part way counts only what was read.
func (m transferMetrics) countEgress(ctx context.Context, body io.ReadCloser) io.ReadCloser {
	return &egressBody{ReadCloser: body, ctx: ctx, m: m}
}

// countIngress wraps a request body so its bytes can be recorded once ingest
// is done; the caller defers the returned record.
func (m transferMetrics) countIngress(ctx context.Context, body io.Reader) (io.Reader, func()) {
	in := &ingressBody{r: body}
	return in, func() {
		if in.n > 0 {
			m.ingress.Add(ctx, in.n)
		}
	}
}

// ingressBody counts the bytes read through it.
type ingressBody struct {
	r io.Reader
	n int64
}

func (i *ingressBody) Read(p []byte) (int, error) {
	n, err := i.r.Read(p)
	i.n += int64(n)
	return n, err
}

// egressBody counts the bytes read through it and records them once, on the
// first Close.
type egressBody struct {
	io.ReadCloser
	ctx  context.Context
	m    transferMetrics
	n    int64
	once sync.Once
}

func (e *egressBody) Read(p []byte) (int, error) {
	n, err := e.ReadCloser.Read(p)
	e.n += int64(n)
	return n, err
}

func (e *egressBody) Close() error {
	e.once.Do(func() {
		if e.n > 0 {
			e.m.egress.Add(e.ctx, e.n)
		}
	})
	return e.ReadCloser.Close()
}
