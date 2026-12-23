package blobhttp

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// seen is what a server read of one request.
type seen struct{ method, host, uri, body string }

// recordingServer answers every request with "ok" and records it.
func recordingServer(t *testing.T) (*httptest.Server, *[]seen) {
	t.Helper()
	var got []seen
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		got = append(got, seen{r.Method, r.Host, r.RequestURI, string(body)})
		_, _ = io.WriteString(w, "ok")
	}))
	t.Cleanup(server.Close)
	return server, &got
}

func do(t *testing.T, client *http.Client, method, url, body string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	require.NoError(t, err)
	resp, err := client.Do(req)
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })
	require.Equal(t, url, req.URL.String(), "the caller's request must keep its URL")
	return resp
}

func TestRouteSendsAnOriginsRequestsToItsTarget(t *testing.T) {
	target, got := recordingServer(t)
	client, err := NewRoutedClient(0, []Route{{Origin: "https://Storage.example.com", Target: target.URL}})
	require.NoError(t, err)
	t.Cleanup(client.CloseIdleConnections)

	do(t, client, http.MethodPut, "https://storage.example.com/blob/a%2Fb?sig=1", "bytes")
	// The default port spelled out is the same origin.
	do(t, client, http.MethodGet, "https://storage.example.com:443/blob/2", "")

	require.Equal(t, []seen{
		{http.MethodPut, "storage.example.com", "/blob/a%2Fb?sig=1", "bytes"},
		{http.MethodGet, "storage.example.com:443", "/blob/2", ""},
	}, *got)
}

func TestRouteLeavesOtherOriginsAlone(t *testing.T) {
	target, routed := recordingServer(t)
	other, direct := recordingServer(t)
	// The same hostname as other, on another port.
	client, err := NewRoutedClient(0, []Route{{Origin: "http://127.0.0.1:1", Target: target.URL}})
	require.NoError(t, err)
	t.Cleanup(client.CloseIdleConnections)

	do(t, client, http.MethodGet, other.URL+"/blob", "")

	require.Empty(t, *routed)
	require.Len(t, *direct, 1)
}

// The body is a pipe, as it is for a blob streamed from an S3 client, so the
// transport cannot rewind it.
func TestRouteStreamsAPutBody(t *testing.T) {
	target, got := recordingServer(t)
	client, err := NewRoutedClient(0, []Route{{Origin: "https://storage.example.com", Target: target.URL}})
	require.NoError(t, err)
	t.Cleanup(client.CloseIdleConnections)

	r, w := io.Pipe()
	go func() {
		_, _ = io.WriteString(w, "streamed ")
		_, _ = io.WriteString(w, "bytes")
		_ = w.Close()
	}()
	req, err := http.NewRequest(http.MethodPut, "https://storage.example.com/blob", r)
	require.NoError(t, err)
	req.ContentLength = int64(len("streamed bytes"))
	resp, err := client.Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	require.Equal(t, []seen{{http.MethodPut, "storage.example.com", "/blob", "streamed bytes"}}, *got)
}

func TestRouteIgnoresTheProxyForATarget(t *testing.T) {
	proxied := func(*http.Request) (*url.URL, error) { return nil, errors.New("asked for a proxy") }
	target, got := recordingServer(t)
	transport, err := newRoutedTransport(0, []Route{{Origin: "https://storage.example.com", Target: target.URL}}, proxied)
	require.NoError(t, err)
	t.Cleanup(transport.CloseIdleConnections)
	client := &http.Client{Transport: transport}

	do(t, client, http.MethodGet, "https://storage.example.com/blob", "")
	require.Len(t, *got, 1)

	_, err = client.Get("https://other.example.com/blob")
	require.ErrorContains(t, err, "asked for a proxy")
}

func TestRouteFollowsARedirectFromTheCallersURL(t *testing.T) {
	var hosts []string
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hosts = append(hosts, r.Host+r.URL.Path)
		if r.URL.Path == "/old" {
			http.Redirect(w, r, "/new", http.StatusTemporaryRedirect)
		}
	}))
	t.Cleanup(target.Close)
	client, err := NewRoutedClient(0, []Route{{Origin: "https://storage.example.com", Target: target.URL}})
	require.NoError(t, err)
	t.Cleanup(client.CloseIdleConnections)

	resp := do(t, client, http.MethodGet, "https://storage.example.com/old", "")

	require.Equal(t, []string{"storage.example.com/old", "storage.example.com/new"}, hosts)
	require.Equal(t, "https://storage.example.com/new", resp.Request.URL.String())
}

func TestValidateRoutes(t *testing.T) {
	const good = "https://storage.example.com"
	cases := []struct {
		name    string
		routes  []Route
		wantErr string
	}{
		{"none", nil, ""},
		{"a pair of origins", []Route{{good, "http://storage:3000"}}, ""},
		{"a trailing slash", []Route{{good + "/", "http://storage:3000/"}}, ""},
		{"an empty target", []Route{{good, ""}}, `route 0: target ""`},
		{"another scheme", []Route{{"ftp://storage.example.com", good}}, `route 0: origin "ftp://storage.example.com": must be http`},
		{"a path", []Route{{good, "http://storage:3000/v1"}}, "must be a scheme and host only"},
		{"a port out of range", []Route{{good, "http://storage:99999"}}, "port must be 1 to 65535"},
		{"one origin twice", []Route{{good, "http://a:1"}, {"https://STORAGE.example.com:443", "http://b:1"}}, "route 1: origin"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateRoutes(tc.routes)
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}
