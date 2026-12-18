package blockstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fil-forge/libforge/digestutil"
	"github.com/fil-forge/ucantone/did"
	mh "github.com/multiformats/go-multihash"
	"go.uber.org/zap"

	"github.com/fil-forge/ingot/blockstore/locator"
)

// ErrNoLocationAnswered fails a read once every location of the blob has
// failed in one of the ways a read moves on from (Failure).
var ErrNoLocationAnswered = errors.New("blockstore: no location of the blob could be read")

// Failure is a way a location fails a read that the read moves on from to
// the blob's next location. Any other error fails the read at once: it would
// be the same at every location.
type Failure string

const (
	// FailureNoAnswer is a node that did not answer, or broke off its answer,
	// or whose proxy answered for it with a 5xx and no UCAN container.
	FailureNoAnswer Failure = "no_answer"
	// FailureStall is a node that kept the read waiting past its timeout.
	FailureStall Failure = "stall"
	// FailureNotAllocated is a node that answered it does not hold the blob.
	FailureNotAllocated Failure = "not_allocated"
	// FailureInternalError is a node that answered with an internal error.
	FailureInternalError Failure = "internal_error"
)

// failureOf is the Failure err is, if it is one. timedOut is whether the
// read's own timeout cancelled it.
func failureOf(err error, timedOut bool) (Failure, bool) {
	if timedOut {
		return FailureStall, true
	}
	// A proxy answering for a node whose UCAN handler is down (502, 503 or
	// 504 while it restarts) means the node did not answer; another node
	// may. A non-UCAN 4xx is a wrong request, the same at every location.
	var answer *AnswerError
	if errors.As(err, &answer) {
		if answer.StatusCode >= http.StatusInternalServerError {
			return FailureNoAnswer, true
		}
		return "", false
	}
	var named interface{ Name() string }
	if errors.As(err, &named) {
		switch named.Name() {
		case "NotAllocated":
			return FailureNotAllocated, true
		case "InternalServerError":
			return FailureInternalError, true
		}
		return "", false
	}
	var transport *url.Error
	if errors.As(err, &transport) {
		return FailureNoAnswer, true
	}
	return "", false
}

// NodeMemory is the storage nodes one request has found failing. A read
// skips their locations without asking them, so a node that hangs costs the
// request one timeout rather than one per blob or piece it holds. It is safe
// for concurrent use; a nil NodeMemory remembers nothing.
type NodeMemory struct {
	mu    sync.Mutex
	nodes map[string]bool
}

// NewNodeMemory returns an empty NodeMemory.
func NewNodeMemory() *NodeMemory { return &NodeMemory{nodes: map[string]bool{}} }

// Exclude has the request's reads skip node from now on.
func (m *NodeMemory) Exclude(node did.DID) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nodes[node.String()] = true
}

// Excluded reports whether the request's reads skip node.
func (m *NodeMemory) Excluded(node did.DID) bool {
	if m == nil {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.nodes[node.String()]
}

type nodeMemoryKey struct{}

// NodeMemoryKey is the key a request's NodeMemory is stored under, for
// stores that set it as a request value (fasthttp's Locals).
func NodeMemoryKey() any { return nodeMemoryKey{} }

// NodeMemoryOf is the NodeMemory ctx carries, nil when it carries none.
func NodeMemoryOf(ctx context.Context) *NodeMemory {
	m, _ := ctx.Value(nodeMemoryKey{}).(*NodeMemory)
	return m
}

// WithNodeMemory returns ctx carrying a NodeMemory: its own, or a new one.
func WithNodeMemory(ctx context.Context) context.Context {
	if NodeMemoryOf(ctx) != nil {
		return ctx
	}
	return context.WithValue(ctx, nodeMemoryKey{}, NewNodeMemory())
}

type failureReportKey struct{}

// WithFailureReport returns ctx whose reads through the read tier call report
// for each location that fails them in a way they move on from.
func WithFailureReport(ctx context.Context, report func(node did.DID, f Failure)) context.Context {
	return context.WithValue(ctx, failureReportKey{}, report)
}

// ReportFailure calls the report ctx carries (WithFailureReport), if any.
func ReportFailure(ctx context.Context, node did.DID, f Failure) {
	if report, ok := ctx.Value(failureReportKey{}).(func(did.DID, Failure)); ok {
		report(node, f)
	}
}

// NodeOf is the node a reader the read tier opened is reading from, when r
// is one.
func NodeOf(r io.Reader) (did.DID, bool) {
	n, ok := r.(interface{ Node() did.DID })
	if !ok {
		return did.Undef, false
	}
	return n.Node(), true
}

// locationRead reads a range of a blob from one of its locations at a time,
// in the order given, each tried once. When the location it reads fails in
// one of the ways Failure names, it reads the rest of the range from the
// next, from the byte it reached. A node that fails, other than by not
// holding the blob, is excluded for the rest of the request (NodeMemory).
type locationRead struct {
	f      *Forge
	ctx    context.Context
	space  did.DID
	digest mh.Multihash
	auth   retrievalAuthority
	nodes  *NodeMemory
	locs   []locator.Location
	length int64

	next int   // the next location to open
	pos  int64 // the bytes read so far
	cur  io.ReadCloser
	att  *attempt
	node did.DID
	errs []error
}

// open opens the rest of the range at the next location that answers.
func (r *locationRead) open() error {
	for ; r.next < len(r.locs); r.next++ {
		loc := r.locs[r.next]
		node := loc.Commitment.Node
		if len(loc.Commitment.Location) == 0 {
			r.errs = append(r.errs, fmt.Errorf("forge: empty location URL set for %s at %s", digestutil.Format(r.digest), node))
			continue
		}
		loc.Range.Start += r.pos
		for _, target := range loc.Commitment.Location {
			if r.nodes.Excluded(node) {
				r.errs = append(r.errs, fmt.Errorf("forge: node %s failed earlier in this request", node))
				break
			}
			att := r.f.newAttempt(r.ctx)
			rc, err := r.f.fetch(att.ctx, r.auth, loc, target)
			att.timer.Stop()
			if err == nil {
				r.cur, r.att, r.node = rc, att, node
				r.next++
				return nil
			}
			att.cancel()
			if r.ctx.Err() != nil {
				return err
			}
			failure, ok := failureOf(err, att.timedOut.Load())
			if !ok {
				return err
			}
			r.failed(node, failure, err)
		}
	}
	return fmt.Errorf("%w: %w", ErrNoLocationAnswered, errors.Join(r.errs...))
}

// failed records that node failed the read with err.
func (r *locationRead) failed(node did.DID, failure Failure, err error) {
	r.errs = append(r.errs, err)
	// A node that does not hold this blob may hold others.
	if failure != FailureNotAllocated {
		r.nodes.Exclude(node)
	}
	ReportFailure(r.ctx, node, failure)
	r.f.logger.Warn("forge: a location failed a read; trying the next",
		zap.Stringer("space", r.space), zap.String("digest", digestutil.Format(r.digest)),
		zap.Stringer("node", node), zap.String("failure", string(failure)), zap.Error(err))
}

func (r *locationRead) Read(p []byte) (int, error) {
	for {
		if r.cur == nil {
			if err := r.open(); err != nil {
				return 0, err
			}
		}
		n, err := r.att.read(r.cur, p)
		r.pos += int64(n)
		if err == nil || err == io.EOF {
			return n, err
		}
		timedOut := r.att.timedOut.Load()
		r.closeCur()
		if r.ctx.Err() != nil {
			return n, err
		}
		failure := FailureNoAnswer
		if timedOut {
			failure = FailureStall
		}
		r.failed(r.node, failure, err)
		if n > 0 {
			return n, nil
		}
	}
}

// Node is the node the read is reading from, or last read from.
func (r *locationRead) Node() did.DID { return r.node }

func (r *locationRead) closeCur() error {
	if r.cur == nil {
		return nil
	}
	r.att.timer.Stop()
	r.att.cancel()
	err := r.cur.Close()
	r.cur = nil
	return err
}

func (r *locationRead) Close() error { return r.closeCur() }

// attempt is one location's read, cancelled when it keeps the read waiting:
// past firstByte for its answer and first byte, past stall for each read
// after. Only time spent waiting on the node counts: a caller that pauses
// between reads stalls nothing.
type attempt struct {
	ctx              context.Context
	cancel           context.CancelFunc
	timer            *time.Timer
	firstByte, stall time.Duration
	started          bool
	timedOut         atomic.Bool
}

func (f *Forge) newAttempt(ctx context.Context) *attempt {
	a := &attempt{firstByte: f.firstByte, stall: f.stall}
	a.ctx, a.cancel = context.WithCancel(ctx)
	a.timer = time.AfterFunc(a.firstByte, func() {
		a.timedOut.Store(true)
		a.cancel()
	})
	return a
}

func (a *attempt) read(rc io.Reader, p []byte) (int, error) {
	if a.started {
		a.timer.Reset(a.stall)
	} else {
		a.timer.Reset(a.firstByte)
	}
	n, err := rc.Read(p)
	a.timer.Stop()
	if n > 0 {
		a.started = true
	}
	return n, err
}
