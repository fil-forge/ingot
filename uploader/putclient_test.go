package uploader

import (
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

func TestPutTransportProtocol(t *testing.T) {
	cases := []struct {
		name      string
		transport func() *http.Transport
		wantProto string
	}{
		{"NewPutTransport", func() *http.Transport { return NewPutTransport(0) }, "HTTP/1.1"},
		{"http.DefaultTransport's settings", defaultTransport, "HTTP/2.0"},
	}
	for _, tc := range cases {
		t.Run(tc.name+" sends "+tc.wantProto+" to a server offering HTTP/2", func(t *testing.T) {
			protos := make(chan string, 1)
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				protos <- r.Proto
			}))
			server.EnableHTTP2 = true
			server.StartTLS()
			t.Cleanup(server.Close)

			transport := tc.transport()
			transport.TLSClientConfig = server.Client().Transport.(*http.Transport).TLSClientConfig
			t.Cleanup(transport.CloseIdleConnections)
			put(t, transport, server.URL)

			require.Equal(t, tc.wantProto, <-protos)
		})
	}
}

func TestPutTransportReusesConnections(t *testing.T) {
	const concurrentPuts = 10
	cases := []struct {
		name      string
		transport func() *http.Transport
		wantConns int64
	}{
		// Every connection of the first round is idle when the second round
		// starts, so the second round opens none.
		{"NewPutTransport's default", func() *http.Transport { return NewPutTransport(0) }, concurrentPuts},
		// It keeps 4 of them, so the second round opens 6.
		{"NewPutTransport with 4 idle connections per host", func() *http.Transport { return NewPutTransport(4) }, 2*concurrentPuts - 4},
		// http.DefaultTransport keeps 2 of them, so the second round opens 8.
		{"http.DefaultTransport's settings", defaultTransport, 2*concurrentPuts - 2},
	}
	for _, tc := range cases {
		t.Run(tc.name+" opens "+strconv.FormatInt(tc.wantConns, 10)+" connections for two rounds of concurrent PUTs", func(t *testing.T) {
			var conns atomic.Int64
			var arrived sync.WaitGroup
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				// Hold each PUT until the whole round has arrived, so the
				// round's PUTs are in flight together.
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
			for range 2 {
				arrived.Add(concurrentPuts)
				var round sync.WaitGroup
				for range concurrentPuts {
					round.Go(func() { put(t, transport, server.URL) })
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
// shows each test can tell the PUT transport's settings from the default ones.
func defaultTransport() *http.Transport {
	return http.DefaultTransport.(*http.Transport).Clone()
}

func put(t *testing.T, transport *http.Transport, url string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPut, url, strings.NewReader("blob"))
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
