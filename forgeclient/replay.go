package forgeclient

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
)

// ReplayableBody returns a round tripper that reads a request body with no
// GetBody into memory and gives the request a GetBody that replays it, then
// sends it through next.
//
// ucantone's HTTP codec streams an invocation through a pipe, so its request
// has no GetBody. When sprue's HTTP/2 connection is closed with a GOAWAY
// after the body was written, net/http can then not resend the request on a
// new connection and fails it with "cannot retry ... after Request.Body was
// written; define Request.GetBody". HTTP/2 resends only a request the
// server did not process, so the replay never runs an invocation twice. An
// invocation is a few kilobytes, so holding it in memory costs little.
func ReplayableBody(next http.RoundTripper) http.RoundTripper {
	return replayableBody{next: next}
}

type replayableBody struct{ next http.RoundTripper }

func (t replayableBody) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body == nil || req.Body == http.NoBody || req.GetBody != nil {
		return t.next.RoundTrip(req)
	}
	body, err := io.ReadAll(req.Body)
	_ = req.Body.Close()
	if err != nil {
		return nil, fmt.Errorf("forgeclient: read request body: %w", err)
	}
	replay := req.Clone(req.Context())
	replay.Body = io.NopCloser(bytes.NewReader(body))
	replay.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(body)), nil }
	replay.ContentLength = int64(len(body))
	return t.next.RoundTrip(replay)
}
