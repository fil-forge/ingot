package uploader

import (
	nethttp "net/http"

	"github.com/fil-forge/ingot/internal/tracing"
)

// DefaultPutMaxIdleConnsPerHost is how many idle connections the PUT
// transport keeps to each host when the caller picks none. It is sized for a
// gateway writing to several providers, each taking a share of the concurrent
// PUTs; a gateway writing to one busy provider sets the
// blob_put_max_idle_conns_per_host option higher.
const DefaultPutMaxIdleConnsPerHost = 32

// NewPutClient returns the HTTP client for the blob PUTs to storage providers:
// traced like every outbound client, over NewPutTransport.
func NewPutClient(idleConnsPerHost int) *nethttp.Client {
	return tracing.NewHTTPClientWithTransport(NewPutTransport(idleConnsPerHost))
}

// NewPutTransport returns http.DefaultTransport's settings with two changes
// for blob PUTs.
//
// It speaks HTTP/1.1 only. Over HTTP/2 Go's client multiplexes every
// concurrent PUT to a host on one connection, until the server's stream limit
// (250 on Go servers such as Caddy) is reached. The uploads then share that
// connection's flow-control window and TCP connection, and a body streamed
// from an S3 client into its PUT is read only as fast as that one connection
// drains. Over HTTP/1.1 each PUT in flight has a connection of its own.
//
// It keeps up to idleConnsPerHost idle connections per host (0 picks
// DefaultPutMaxIdleConnsPerHost), where http.DefaultTransport keeps 2, so each PUT
// reuses a connection a finished one left instead of opening a new TCP
// connection and TLS session. There is no total limit across hosts.
func NewPutTransport(idleConnsPerHost int) *nethttp.Transport {
	if idleConnsPerHost == 0 {
		idleConnsPerHost = DefaultPutMaxIdleConnsPerHost
	}
	transport := nethttp.DefaultTransport.(*nethttp.Transport).Clone()
	var protocols nethttp.Protocols
	protocols.SetHTTP1(true)
	transport.Protocols = &protocols
	transport.MaxIdleConns = 0
	transport.MaxIdleConnsPerHost = idleConnsPerHost
	return transport
}
