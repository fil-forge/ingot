package forgeclient

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestRetryTransportRidesOutHTMLServiceUnavailable sends a conclude through
// the full client while the upload service's load balancer answers with its
// HTML 503 page, as it does during a deploy, and then recovers.
func TestRetryTransportRidesOutHTMLServiceUnavailable(t *testing.T) {
	gate := &failingGate{failures: 2, status: http.StatusServiceUnavailable, contentType: "text/html"}
	c, fake := concludeFixtureVia(t, gate.wrapRetrying)

	_, err := c.BlobConcludeAll(t.Context(), randomDID(t), []AddedBlob{parkBlob(t, fake)})

	require.NoError(t, err)
}

// TestRetryTransportResendsTheSameInvocation pins that every attempt carries
// the same bytes, so the invocation keeps its CID and the upload service can
// answer a repeat from the first attempt's receipt.
func TestRetryTransportResendsTheSameInvocation(t *testing.T) {
	gate := &failingGate{failures: 2, status: http.StatusBadGateway, contentType: "text/html"}
	c, fake := concludeFixtureVia(t, gate.wrapRetrying)

	_, err := c.BlobConcludeAll(t.Context(), randomDID(t), []AddedBlob{parkBlob(t, fake)})
	require.NoError(t, err)

	bodies := gate.recordedBodies()
	assert.Equal(t, []string{bodies[0], bodies[0], bodies[0]}, bodies)
}

// TestRetryTransportErrorNamesStatus pins the error a client gets when the
// upload service's answer is neither a success nor a UCAN response.
func TestRetryTransportErrorNamesStatus(t *testing.T) {
	cases := []struct {
		name     string
		status   int
		expected string
	}{
		{"not retryable", http.StatusNotFound, `upload service answered HTTP 404 (content type "text/html") after 1 attempt(s)`},
		{"retryable, past the budget", http.StatusServiceUnavailable, `upload service answered HTTP 503 (content type "text/html") after 15 attempt(s)`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gate := &failingGate{failures: 1000, status: tc.status, contentType: "text/html"}
			c, fake := concludeFixtureVia(t, gate.wrapRetrying)

			_, err := c.BlobConcludeAll(t.Context(), randomDID(t), []AddedBlob{parkBlob(t, fake)})

			assert.ErrorContains(t, err, tc.expected)
		})
	}
}

// TestRetryTransportPassesThroughCBORErrors pins that a non-2xx answer in
// DAG-CBOR reaches the UCAN client, which decodes the failure it carries.
func TestRetryTransportPassesThroughCBORErrors(t *testing.T) {
	transport := &RetryTransport{Base: staticResponder{status: http.StatusBadRequest, contentType: "application/vnd.ipld.dag-cbor"}, RequireCBOR: true}

	res, err := transport.RoundTrip(newPost(t))
	require.NoError(t, err)
	defer res.Body.Close()

	assert.Equal(t, http.StatusBadRequest, res.StatusCode)
}

// TestRetryTransportPassesThroughPlainNotFoundWithoutRequireCBOR pins the
// receipt API's case: a 404 answers a receipt not written yet.
func TestRetryTransportPassesThroughPlainNotFoundWithoutRequireCBOR(t *testing.T) {
	transport := &RetryTransport{Base: staticResponder{status: http.StatusNotFound, contentType: "text/plain"}}

	res, err := transport.RoundTrip(newPost(t))
	require.NoError(t, err)
	defer res.Body.Close()

	assert.Equal(t, http.StatusNotFound, res.StatusCode)
}

// TestRetryTransportCoversADeploy pins the total wait with every delay at the
// short end of its jitter: it must outlast a deploy's gap (14 seconds
// observed) with room to spare, and stay within the budget.
func TestRetryTransportCoversADeploy(t *testing.T) {
	var waited time.Duration
	clock := time.Unix(0, 0)
	transport := &RetryTransport{
		Base:   staticResponder{status: http.StatusServiceUnavailable, contentType: "text/html"},
		now:    func() time.Time { return clock },
		jitter: func(time.Duration) time.Duration { return 0 },
		sleep: func(_ context.Context, d time.Duration) error {
			waited += d
			clock = clock.Add(d)
			return nil
		},
	}

	_, err := transport.RoundTrip(newPost(t))
	require.Error(t, err)

	assert.True(t, waited >= 30*time.Second && waited <= DefaultRetryBudget, "waited %v", waited)
}

// TestRetryTransportStopsAtTheContextDeadline pins that no retry waits past
// the request's deadline.
func TestRetryTransportStopsAtTheContextDeadline(t *testing.T) {
	var waited time.Duration
	clock := time.Now()
	transport := &RetryTransport{
		Base: staticResponder{status: http.StatusServiceUnavailable, contentType: "text/html"},
		now:  func() time.Time { return clock },
		sleep: func(_ context.Context, d time.Duration) error {
			waited += d
			clock = clock.Add(d)
			return nil
		},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()

	_, err := transport.RoundTrip(newPost(t).WithContext(ctx))
	require.Error(t, err)

	assert.Less(t, waited, 3*time.Second)
}

func TestRetryDelayJitter(t *testing.T) {
	cases := []struct {
		name     string
		attempt  int
		jitter   func(time.Duration) time.Duration
		expected time.Duration
	}{
		{"first retry, least jitter", 1, func(time.Duration) time.Duration { return 0 }, 250 * time.Millisecond},
		{"first retry, most jitter", 1, func(n time.Duration) time.Duration { return n - 1 }, 500 * time.Millisecond},
		{"capped retry, least jitter", 20, func(time.Duration) time.Duration { return 0 }, 4 * time.Second},
		{"capped retry, most jitter", 20, func(n time.Duration) time.Duration { return n - 1 }, 8 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			transport := &RetryTransport{jitter: tc.jitter}
			assert.Equal(t, tc.expected, transport.retryDelay(tc.attempt))
		})
	}
}

// TestRetryDelayVaries pins that the real jitter spreads retries out: calls
// that failed together must not all come back at the same moment.
func TestRetryDelayVaries(t *testing.T) {
	transport := &RetryTransport{}
	seen := map[time.Duration]bool{}
	for range 20 {
		seen[transport.retryDelay(3)] = true
	}
	assert.Greater(t, len(seen), 1)
}

// failingGate answers the first failures requests itself, with status and an
// error page of contentType, and passes the rest to the wrapped transport. It
// records every request body it sees.
type failingGate struct {
	failures    int
	status      int
	contentType string

	next   http.RoundTripper
	mu     sync.Mutex
	bodies []string
}

// wrapRetrying puts the gate in front of next, behind a RetryTransport on a
// fake clock, with every delay at the short end of its jitter.
func (g *failingGate) wrapRetrying(next http.RoundTripper) http.RoundTripper {
	g.next = next
	clock := time.Unix(0, 0)
	return &RetryTransport{
		Base:        g,
		RequireCBOR: true,
		now:         func() time.Time { return clock },
		jitter:      func(time.Duration) time.Duration { return 0 },
		sleep: func(_ context.Context, d time.Duration) error {
			clock = clock.Add(d)
			return nil
		},
	}
}

func (g *failingGate) RoundTrip(req *http.Request) (*http.Response, error) {
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	g.mu.Lock()
	g.bodies = append(g.bodies, string(body))
	failing := len(g.bodies) <= g.failures
	g.mu.Unlock()
	if failing {
		return errorPage(g.status, g.contentType), nil
	}
	req.Body = io.NopCloser(strings.NewReader(string(body)))
	return g.next.RoundTrip(req)
}

func (g *failingGate) recordedBodies() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.bodies...)
}

// staticResponder answers every request with status and contentType.
type staticResponder struct {
	status      int
	contentType string
}

func (s staticResponder) RoundTrip(req *http.Request) (*http.Response, error) {
	_, _ = io.Copy(io.Discard, req.Body)
	return errorPage(s.status, s.contentType), nil
}

func errorPage(status int, contentType string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{contentType}},
		Body:       io.NopCloser(strings.NewReader("<html><body>" + http.StatusText(status) + "</body></html>")),
	}
}

func newPost(t *testing.T) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://upload.example", strings.NewReader("invocation"))
	require.NoError(t, err)
	return req
}
