// Package blobhttp builds the HTTP client for blob transfers with storage
// providers: the PUTs that upload blobs and the retrieval GETs that read them
// back. Both go through one client, so they share its idle connections.
package blobhttp

import (
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/fil-forge/ingot/internal/tracing"
)

// DefaultMaxIdleConnsPerHost is how many idle connections the transport keeps
// to each host when the caller picks none. It is sized for a gateway working
// with several providers, each taking a share of the concurrent transfers; a
// gateway working with one busy provider sets the
// blob_max_idle_conns_per_host option higher.
const DefaultMaxIdleConnsPerHost = 32

// Route sends the requests for one origin to another. Origin and Target are
// each a scheme and host, with a port when it is not the scheme's default, as
// in https://storage.example.com and http://storage:3000.
type Route struct {
	Origin string `mapstructure:"origin" yaml:"origin"`
	Target string `mapstructure:"target" yaml:"target"`
}

// NewClient returns the HTTP client for blob transfers: traced like every
// outbound client, over NewTransport.
func NewClient(maxIdleConnsPerHost int) *http.Client {
	return tracing.NewHTTPClientWithTransport(NewTransport(maxIdleConnsPerHost))
}

// NewRoutedClient is NewClient with the requests for each route's origin sent
// to its target. It returns an error for a route that is not a pair of
// origins, and for two routes with one origin.
func NewRoutedClient(maxIdleConnsPerHost int, routes []Route) (*http.Client, error) {
	transport, err := newRoutedTransport(maxIdleConnsPerHost, routes, http.ProxyFromEnvironment)
	if err != nil {
		return nil, err
	}
	return tracing.NewHTTPClientWithTransport(transport), nil
}

// newRoutedTransport uses proxy for the requests without a target only. A
// target is an address to connect to, and a proxy would be given the Host
// header's name instead, which is the origin's.
func newRoutedTransport(maxIdleConnsPerHost int, routes []Route, proxy func(*http.Request) (*url.URL, error)) (*routedTransport, error) {
	targets, err := parseRoutes(routes)
	if err != nil {
		return nil, err
	}
	t := &routedTransport{
		targets: targets,
		direct:  NewTransport(maxIdleConnsPerHost),
		base:    NewTransport(maxIdleConnsPerHost),
	}
	t.direct.Proxy = nil
	t.base.Proxy = proxy
	return t, nil
}

// ValidateRoutes reports the error NewRoutedClient would return for routes.
func ValidateRoutes(routes []Route) error {
	_, err := parseRoutes(routes)
	return err
}

// parseRoutes returns the target of each route by its origin.
func parseRoutes(routes []Route) (map[origin]origin, error) {
	targets := make(map[origin]origin, len(routes))
	for i, route := range routes {
		from, err := parseOrigin(route.Origin)
		if err != nil {
			return nil, fmt.Errorf("route %d: origin %w", i, err)
		}
		to, err := parseOrigin(route.Target)
		if err != nil {
			return nil, fmt.Errorf("route %d: target %w", i, err)
		}
		if _, ok := targets[from]; ok {
			return nil, fmt.Errorf("route %d: origin %q already has a route", i, route.Origin)
		}
		targets[from] = to
	}
	return targets, nil
}

// origin is a URL's scheme and host, lower-cased and with the port spelled
// out, so two spellings of one origin compare equal.
type origin struct{ scheme, host string }

func parseOrigin(s string) (origin, error) {
	u, err := url.Parse(s)
	if err != nil {
		return origin{}, fmt.Errorf("%q: not a URL", s)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return origin{}, fmt.Errorf("%q: must be http:// or https:// and a host", s)
	}
	if u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return origin{}, fmt.Errorf("%q: must be a scheme and host only", s)
	}
	if port := u.Port(); port != "" {
		if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 || port[0] == '0' {
			return origin{}, fmt.Errorf("%q: port must be 1 to 65535", s)
		}
	}
	return originOf(u), nil
}

func originOf(u *url.URL) origin {
	port := u.Port()
	if port == "" {
		port = "80"
		if u.Scheme == "https" {
			port = "443"
		}
	}
	return origin{u.Scheme, net.JoinHostPort(strings.ToLower(u.Hostname()), port)}
}

// routedTransport sends a request for an origin that has a target to that
// target. The request keeps its path, its query and its Host header, so the
// server sees the hostname the caller addressed.
type routedTransport struct {
	targets map[origin]origin
	// direct carries the requests that have a target, base the rest.
	direct, base *http.Transport
}

func (t *routedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	target, ok := t.targets[originOf(req.URL)]
	if !ok {
		return t.base.RoundTrip(req)
	}
	// A RoundTripper must not change its request, so the new address goes on
	// a copy.
	routed := *req
	addr := *req.URL
	addr.Scheme, addr.Host = target.scheme, target.host
	routed.URL = &addr
	if routed.Host == "" {
		routed.Host = req.URL.Host
	}
	resp, err := t.direct.RoundTrip(&routed)
	if resp != nil {
		// http.Client resolves a relative redirect against the request the
		// caller sent, and so does a reader of resp.Request.
		resp.Request = req
	}
	return resp, err
}

// CloseIdleConnections lets http.Client.CloseIdleConnections reach both
// transports.
func (t *routedTransport) CloseIdleConnections() {
	t.direct.CloseIdleConnections()
	t.base.CloseIdleConnections()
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
