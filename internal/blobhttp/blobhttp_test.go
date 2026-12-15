package blobhttp

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestTransportProtocol(t *testing.T) {
	cases := []struct {
		name      string
		transport func() *http.Transport
		wantProto string
	}{
		{"NewTransport", func() *http.Transport { return NewTransport(0) }, "HTTP/1.1"},
		{"http.DefaultTransport's settings", defaultTransport, "HTTP/2.0"},
	}
	for _, tc := range cases {
		t.Run(tc.name+" sends "+tc.wantProto+" to a server offering HTTP/2", func(t *testing.T) {
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
			server.EnableHTTP2 = true
			server.StartTLS()
			t.Cleanup(server.Close)

			transport := tc.transport()
			// Trust the server's certificate and keep the rest of the
			// transport's TLS config: its NextProtos decide what ALPN offers.
			transport.TLSClientConfig.RootCAs = server.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
			t.Cleanup(transport.CloseIdleConnections)
			req, err := http.NewRequest(http.MethodPut, server.URL, strings.NewReader("blob"))
			require.NoError(t, err)
			resp, err := transport.RoundTrip(req)
			require.NoError(t, err)
			_ = resp.Body.Close()

			require.Equal(t, tc.wantProto, resp.Proto)
		})
	}
}

func TestTransportReusesConnections(t *testing.T) {
	const concurrent = 10
	cases := []struct {
		name      string
		transport func() *http.Transport
		wantConns int64
	}{
		// Every connection the PUTs used is idle when the GETs start, so the
		// GETs open none.
		{"NewTransport's default", func() *http.Transport { return NewTransport(0) }, concurrent},
		// It keeps 4 of them, so the GETs open 6.
		{"NewTransport with 4 idle connections per host", func() *http.Transport { return NewTransport(4) }, 2*concurrent - 4},
		// http.DefaultTransport keeps 2 of them, so the GETs open 8.
		{"http.DefaultTransport's settings", defaultTransport, 2*concurrent - 2},
	}
	for _, tc := range cases {
		t.Run(tc.name+" opens "+strconv.FormatInt(tc.wantConns, 10)+" connections for concurrent PUTs, then as many GETs", func(t *testing.T) {
			var conns atomic.Int64
			var arrived sync.WaitGroup
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				// Hold each request until the whole round has arrived, so the
				// round's requests are in flight together.
				arrived.Done()
				arrived.Wait()
			}))
			server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
				if state == http.StateNew {
					conns.Add(1)
				}
			}
			server.Start()
			t.Cleanup(server.Close)

			transport := tc.transport()
			t.Cleanup(transport.CloseIdleConnections)
			for _, method := range []string{http.MethodPut, http.MethodGet} {
				arrived.Add(concurrent)
				var round sync.WaitGroup
				for range concurrent {
					round.Go(func() { send(t, transport, method, server.URL) })
				}
				round.Wait()
				// The transport returns a connection to its idle pool just
				// after the response body is read, on another goroutine.
				time.Sleep(100 * time.Millisecond)
			}

			require.Equal(t, tc.wantConns, conns.Load())
		})
	}
}

// defaultTransport is a copy of http.DefaultTransport, the control case that
// shows each test can tell NewTransport's settings from the default ones.
func defaultTransport() *http.Transport {
	return http.DefaultTransport.(*http.Transport).Clone()
}

func send(t *testing.T, transport *http.Transport, method, url string) {
	t.Helper()
	var body io.Reader
	if method == http.MethodPut {
		body = strings.NewReader("blob")
	}
	req, err := http.NewRequest(method, url, body)
	if err != nil {
		t.Error(err)
		return
	}
	resp, err := transport.RoundTrip(req)
	if err != nil {
		t.Error(err)
		return
	}
	_ = resp.Body.Close()
}
