// Ingot's own; not carried from guppy.

package forgeclient

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"time"

	"github.com/fil-forge/ucantone/ipld/codec/dagcbor"
	"github.com/fil-forge/ucantone/ucan"
	"github.com/fil-forge/ucantone/ucan/invocation"
)

// The upload service runs as a single instance, so each of its deploys leaves
// its load balancer with no instance to route to for a few seconds (14
// seconds on 2026-11-30), answering every call with an HTML 503 page.
// RetryTransport rides that out: it sends a call again while the answer is a
// 502, 503 or 504, for up to DefaultRetryBudget.
const (
	// DefaultRetryBudget is how long RetryTransport keeps retrying a call.
	DefaultRetryBudget = 45 * time.Second
	// retryFirstDelay is the delay before the first retry, doubling after
	// each, up to retryMaxDelay; each delay is jittered (see retryDelay).
	retryFirstDelay = 500 * time.Millisecond
	retryMaxDelay   = 8 * time.Second
)

// InvocationValidity is how long the invocations this client sends to the
// upload service stay valid. ucantone's default is 30 seconds, which
// RetryTransport's budget outlasts: it resends the same signed bytes, so an
// invocation has to stay valid for every attempt.
const InvocationValidity = 2 * time.Minute

// withValidity is the expiration option every invocation to the upload
// service carries.
func withValidity() invocation.Option {
	return invocation.WithExpiration(ucan.UnixTimestamp(time.Now().Add(InvocationValidity).Unix()))
}

// RetryTransport is an http.RoundTripper for calls to the upload service. It
// sends a call again, with exponential backoff and jitter, while the answer is
// a 502, 503 or 504, whatever its content type, until DefaultRetryBudget or
// the request's context runs out. Every attempt sends the same bytes, so a
// UCAN invocation keeps its CID, and the upload service answers a repeat of a
// call it has already run from that call's receipt.
//
// With RequireCBOR set, it also turns any other answer that is neither 2xx nor
// DAG-CBOR into an error naming the status and content type, which the UCAN
// client would otherwise report only as a content type it cannot decode.
type RetryTransport struct {
	Base        http.RoundTripper
	RequireCBOR bool
	// Budget overrides DefaultRetryBudget when positive.
	Budget time.Duration

	// now, sleep and jitter are the test seams: sleep waits for d or until
	// ctx ends, jitter returns a random duration in [0, n).
	now    func() time.Time
	sleep  func(ctx context.Context, d time.Duration) error
	jitter func(n time.Duration) time.Duration
}

// NewRetryTransport wraps base for UCAN invocations to the upload service.
func NewRetryTransport(base http.RoundTripper) *RetryTransport {
	return &RetryTransport{Base: base, RequireCBOR: true}
}

// StatusError is the error for an answer from the upload service that is
// neither a success nor a UCAN response.
type StatusError struct {
	StatusCode  int
	ContentType string
	Attempts    int
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("upload service answered HTTP %d (content type %q) after %d attempt(s)",
		e.StatusCode, e.ContentType, e.Attempts)
}

// RoundTrip implements http.RoundTripper.
func (t *RetryTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	body, err := readBody(req)
	if err != nil {
		return nil, err
	}
	ctx := req.Context()
	budget := t.Budget
	if budget <= 0 {
		budget = DefaultRetryBudget
	}
	start := t.clock()
	for attempt := 1; ; attempt++ {
		res, err := t.Base.RoundTrip(withBody(req, body))
		if err != nil {
			return nil, err
		}
		if !isRetryable(res.StatusCode) {
			if t.RequireCBOR && !isSuccess(res.StatusCode) && res.Header.Get("Content-Type") != dagcbor.ContentType {
				discard(res)
				return nil, statusError(res, attempt)
			}
			return res, nil
		}
		discard(res)
		delay := t.retryDelay(attempt)
		if t.clock().Sub(start)+delay > budget || t.pastDeadline(ctx, delay) {
			return nil, statusError(res, attempt)
		}
		if err := t.wait(ctx, delay); err != nil {
			return nil, fmt.Errorf("%w; waiting to retry: %w", statusError(res, attempt), err)
		}
	}
}

// retryDelay is the wait after the n'th failed attempt: retryFirstDelay
// doubling up to retryMaxDelay, and of that a random amount between half and
// all of it, so calls that failed together do not all retry together.
func (t *RetryTransport) retryDelay(n int) time.Duration {
	d := min(retryFirstDelay<<min(n-1, 8), retryMaxDelay)
	return d/2 + t.random(d/2+1)
}

func (t *RetryTransport) clock() time.Time {
	if t.now != nil {
		return t.now()
	}
	return time.Now()
}

func (t *RetryTransport) random(n time.Duration) time.Duration {
	if t.jitter != nil {
		return t.jitter(n)
	}
	return rand.N(n)
}

func (t *RetryTransport) wait(ctx context.Context, d time.Duration) error {
	if t.sleep != nil {
		return t.sleep(ctx, d)
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// readBody reads the whole request body, so each attempt can send it again.
// The UCAN client writes its body through a pipe, which can be read once.
func readBody(req *http.Request) ([]byte, error) {
	if req.Body == nil || req.Body == http.NoBody {
		return nil, nil
	}
	defer req.Body.Close()
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, fmt.Errorf("reading request body: %w", err)
	}
	return body, nil
}

// withBody is a copy of req that sends body.
func withBody(req *http.Request, body []byte) *http.Request {
	r := req.Clone(req.Context())
	if body == nil {
		r.Body = http.NoBody
		r.ContentLength = 0
		return r
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	r.ContentLength = int64(len(body))
	r.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(body)), nil }
	return r
}

func isRetryable(status int) bool {
	switch status {
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}

func isSuccess(status int) bool { return status >= 200 && status < 300 }

// pastDeadline reports whether waiting d would take ctx past its deadline.
func (t *RetryTransport) pastDeadline(ctx context.Context, d time.Duration) bool {
	deadline, ok := ctx.Deadline()
	return ok && deadline.Sub(t.clock()) < d
}

func statusError(res *http.Response, attempts int) *StatusError {
	return &StatusError{StatusCode: res.StatusCode, ContentType: res.Header.Get("Content-Type"), Attempts: attempts}
}

// discard drains and closes a response body this transport does not return,
// so its connection can be reused. An error page is small; the drain is
// capped all the same.
func discard(res *http.Response) {
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 64<<10))
	_ = res.Body.Close()
}
