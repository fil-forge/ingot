// Package blobhttp builds the HTTP client for blob transfers with storage
// providers: the PUTs that upload blobs and the retrieval GETs that read them
// back. Both go through one client, so they share its idle connections.
package blobhttp

import (
	"crypto/tls"
	"net/http"

	"github.com/fil-forge/ingot/internal/tracing"
)

// DefaultMaxIdleConnsPerHost is how many idle connections the transport keeps
// to each host when the caller picks none. It is sized for a gateway working
// with several providers, each taking a share of the concurrent transfers; a
// gateway working with one busy provider sets the
// blob_max_idle_conns_per_host option higher.
const DefaultMaxIdleConnsPerHost = 32

// NewClient returns the HTTP client for blob transfers: traced like every
// outbound client, over NewTransport.
func NewClient(maxIdleConnsPerHost int) *http.Client {
	return tracing.NewHTTPClientWithTransport(NewTransport(maxIdleConnsPerHost))
}

// NewTransport returns http.DefaultTransport's settings with two changes for
// blob transfers.
//
// It speaks HTTP/1.1 only. Over HTTP/2 Go's client multiplexes every
// concurrent request to a host on one connection, until the server's stream
// limit (250 on Go servers such as Caddy) is reached. The transfers then share
// that connection's flow-control window and TCP connection: a body streamed
// from an S3 client into its PUT, or from a provider into a GetObject
// response, moves only as fast as that one connection drains. Over HTTP/1.1
// each transfer in flight has a connection of its own.
//
// It keeps up to maxIdleConnsPerHost idle connections per host (0 picks
// DefaultMaxIdleConnsPerHost), where http.DefaultTransport keeps 2, so each
// transfer reuses a connection a finished one left instead of opening a new
// TCP connection and TLS session. There is no total limit across hosts.
func NewTransport(maxIdleConnsPerHost int) *http.Transport {
	if maxIdleConnsPerHost == 0 {
		maxIdleConnsPerHost = DefaultMaxIdleConnsPerHost
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	transport.Protocols = &protocols
	// Clone copies the TLS config that configuring HTTP/2 on
	// http.DefaultTransport left behind, whose ALPN list offers "h2". With
	// HTTP/2 off, the transport never removes it, so a server that supports
	// HTTP/2 picks it and answers HTTP/1.1 requests with HTTP/2 frames. The
	// config is nil when GODEBUG=http2client=0 kept HTTP/2 off
	// http.DefaultTransport.
	if transport.TLSClientConfig == nil {
		transport.TLSClientConfig = &tls.Config{}
	}
	transport.TLSClientConfig.NextProtos = []string{"http/1.1"}
	transport.MaxIdleConns = 0
	transport.MaxIdleConnsPerHost = maxIdleConnsPerHost
	return transport
}
