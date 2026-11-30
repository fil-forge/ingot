package uploader

import (
	nethttp "net/http"

	"github.com/fil-forge/ingot/internal/tracing"
)

// putMaxIdleConnsPerHost is how many idle connections the PUT transport keeps
// to one storage provider. It covers the concurrent PUTs a busy gateway makes
// to one provider, so each PUT reuses a connection a finished one left
// instead of opening a new TCP connection and TLS session.
const putMaxIdleConnsPerHost = 128

// NewPutClient returns the HTTP client for the blob PUTs to storage providers:
// traced like every outbound client, over NewPutTransport.
func NewPutClient() *nethttp.Client {
	return tracing.NewHTTPClientWithTransport(NewPutTransport())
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
// It keeps up to putMaxIdleConnsPerHost idle connections per host, where
// http.DefaultTransport keeps 2, and no total limit across hosts.
func NewPutTransport() *nethttp.Transport {
	transport := nethttp.DefaultTransport.(*nethttp.Transport).Clone()
	var protocols nethttp.Protocols
	protocols.SetHTTP1(true)
	transport.Protocols = &protocols
	transport.MaxIdleConns = 0
	transport.MaxIdleConnsPerHost = putMaxIdleConnsPerHost
	return transport
}
