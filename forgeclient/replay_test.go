package forgeclient

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// resendingTransport reads a request's body, then resends it through
// GetBody, as net/http does after an HTTP/2 GOAWAY, and records the bytes
// of both attempts.
type resendingTransport struct{ sent []string }

func (r *resendingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	first, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	if req.GetBody == nil {
		r.sent = append(r.sent, string(first))
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	}
	body, err := req.GetBody()
	if err != nil {
		return nil, err
	}
	second, err := io.ReadAll(body)
	if err != nil {
		return nil, err
	}
	r.sent = append(r.sent, string(first), string(second))
	return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
}

func TestReplayableBodyResendsTheSameBytes(t *testing.T) {
	next := &resendingTransport{}
	pr, pw := io.Pipe()
	go func() {
		_, _ = io.WriteString(pw, "invocation bytes")
		_ = pw.Close()
	}()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://sprue.example/", pr)
	require.NoError(t, err)

	_, err = ReplayableBody(next).RoundTrip(req)
	require.NoError(t, err)

	require.Equal(t, []string{"invocation bytes", "invocation bytes"}, next.sent)
}

func TestReplayableBodyPassesThroughARequestThatCanBeResent(t *testing.T) {
	next := &resendingTransport{}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://sprue.example/", strings.NewReader("resendable"))
	require.NoError(t, err)

	_, err = ReplayableBody(next).RoundTrip(req)
	require.NoError(t, err)

	require.Equal(t, []string{"resendable", "resendable"}, next.sent)
}
