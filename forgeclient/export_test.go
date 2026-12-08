package forgeclient

import (
	"net/http"

	"github.com/ipfs/go-cid"
)

// StripeFixture is stripeFixture, for the tests of forgeclient_test.
var StripeFixture = stripeFixture

// Accepted returns the stripes the fake's accept tasks accepted, in order.
func (f *stripeSprue) Accepted() []cid.Cid {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.accepted
}

// NodesClient is a put client whose storage nodes take every PUT.
func NodesClient() *http.Client {
	return (&putRecorder{bodies: map[string][]byte{}}).client()
}
