package blockstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fil-forge/libforge/blobindex"
	commands "github.com/fil-forge/libforge/commands"
	"github.com/fil-forge/libforge/testutil"
	ucanlib "github.com/fil-forge/libforge/ucan"
	"github.com/fil-forge/ucantone/did"
	edm "github.com/fil-forge/ucantone/errors/datamodel"
	"github.com/fil-forge/ucantone/multikey/ed25519"
	"github.com/fil-forge/ucantone/ucan/container"
	"github.com/ipfs/go-cid"
	mh "github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"

	"github.com/fil-forge/ingot/blockstore/locator"
	"github.com/fil-forge/ingot/internal/reqscope"
)

// stubLocator returns one canned location for any digest, so retrieve gets
// past the locate step and exercises the proof-chain lookup.
type stubLocator struct{ loc locator.Location }

func (s stubLocator) Locate(_ context.Context, _ []did.DID, _ mh.Multihash) ([]locator.Location, error) {
	return []locator.Location{s.loc}, nil
}

func (s stubLocator) LocateMany(_ context.Context, _ []did.DID, digests []mh.Multihash) (blobindex.MultihashMap[[]locator.Location], error) {
	m := blobindex.NewMultihashMap[[]locator.Location](len(digests))
	for _, d := range digests {
		m.Set(d, []locator.Location{s.loc})
	}
	return m, nil
}

// TestForgeRetrieveWithoutAuthority: a located block whose space has no
// cached delegation chain must surface an explicit retrieval-authority
// error — an auth gap, not ErrNotFound.
func TestForgeRetrieveWithoutAuthority(t *testing.T) {
	signer, err := ed25519.GenerateIssuer()
	require.NoError(t, err, "generate signer")
	space := testutil.RandomDID(t)
	provider := testutil.RandomDID(t)

	digest, err := mh.Sum([]byte("blob"), mh.SHA2_256, -1)
	require.NoError(t, err, "mh")

	target, err := url.Parse("http://piri.example/blob")
	require.NoError(t, err, "parse url")

	f, err := NewForge(ForgeConfig{
		Locator: stubLocator{loc: locator.Location{
			Commitment: locator.Commitment{
				Node:     provider,
				Space:    space,
				Content:  digest,
				Location: []commands.CborURL{commands.CborURL(*target)},
			},
			Range: blobindex.Range{Start: 0, End: 3},
		}},
		Signer: signer,
	})
	require.NoError(t, err, "NewForge")
	blk := cid.NewCidV1(cid.Raw, digest)

	t.Run("no request-scoped store", func(t *testing.T) {
		_, err := f.GetBlock(context.Background(), space, blk)
		require.Error(t, err, "expected missing-scoped-store error")
		require.Contains(t, err.Error(), "no request-scoped retrieval authority", "expected missing-scoped-store error")
	})

	t.Run("empty scoped store", func(t *testing.T) {
		// A store is present but holds no chain for the space — an auth gap,
		// distinct from the no-store case above.
		ctx := context.WithValue(context.Background(), reqscope.ProofStoreKey(),
			ucanlib.ProofStore(ucanlib.NewContainerProofStore(container.New())))
		_, err := f.GetBlock(ctx, space, blk)
		require.Error(t, err, "expected authority-gap error")
		require.Contains(t, err.Error(), "no retrieval authority")
	})
}

// copiesLocator locates a digest at one node for each URL.
type copiesLocator struct{ locs []locator.Location }

func (c *copiesLocator) Locate(context.Context, []did.DID, mh.Multihash) ([]locator.Location, error) {
	return c.locs, nil
}

func (c *copiesLocator) LocateMany(context.Context, []did.DID, []mh.Multihash) (blobindex.MultihashMap[[]locator.Location], error) {
	return nil, nil
}

// fetched is one fetch a copies Forge was asked for.
type fetched struct {
	url   string
	start int64
}

// copiesForge is a Forge over a blob stored at one node for each URL, in
// that order, whose fetch from a URL answers with answers[url]: an error, the
// bytes as a string, a reader, or a func that blocks until the fetch is
// cancelled.
type copiesForge struct {
	*Forge
	nodes   []did.DID
	mu      sync.Mutex
	fetches []fetched
}

func newCopiesForge(t *testing.T, answers map[string]any, urls ...string) *copiesForge {
	t.Helper()
	signer, err := ed25519.GenerateIssuer()
	require.NoError(t, err, "generate signer")
	loc := &copiesLocator{}
	cf := &copiesForge{}
	for _, u := range urls {
		target, err := url.Parse(u)
		require.NoError(t, err)
		node := testutil.RandomDID(t)
		cf.nodes = append(cf.nodes, node)
		loc.locs = append(loc.locs, locator.Location{
			Commitment: locator.Commitment{Node: node, Location: []commands.CborURL{commands.CborURL(*target)}},
			Range:      blobindex.Range{Start: 0, End: 99},
		})
	}
	cf.Forge, err = NewForge(ForgeConfig{Locator: loc, Signer: signer, FirstByteTimeout: 50 * time.Millisecond, StallTimeout: 50 * time.Millisecond})
	require.NoError(t, err, "NewForge")
	cf.shuffle = func([]locator.Location) {}
	cf.authorize = func(context.Context, did.DID) (retrievalAuthority, error) { return retrievalAuthority{}, nil }
	cf.fetch = func(ctx context.Context, _ retrievalAuthority, loc locator.Location, target commands.CborURL) (io.ReadCloser, error) {
		u := target.URL().String()
		cf.mu.Lock()
		cf.fetches = append(cf.fetches, fetched{u, loc.Range.Start})
		cf.mu.Unlock()
		switch a := answers[u].(type) {
		case error:
			return nil, a
		case string:
			return io.NopCloser(strings.NewReader(a[loc.Range.Start:])), nil
		case io.Reader:
			return io.NopCloser(a), nil
		case func(context.Context) error:
			return nil, a(ctx)
		}
		return nil, fmt.Errorf("no answer for %s", u)
	}
	return cf
}

func (cf *copiesForge) urls() []fetched {
	cf.mu.Lock()
	defer cf.mu.Unlock()
	return slices.Clone(cf.fetches)
}

// noAnswer is a node the client could not reach.
func noAnswer(u string) error {
	return &url.Error{Op: "Get", URL: u, Err: errors.New("connection refused")}
}

// proxyAnswer is an answer a proxy in front of the node gave for it, with no
// UCAN container.
func proxyAnswer(status int) error {
	return fmt.Errorf("forge: retrieve: %w", &AnswerError{StatusCode: status, ContentType: "text/html"})
}

// answered is a failure the node answered with, named name.
func answered(name string) error {
	return fmt.Errorf("forge: retrieve: %w", edm.ErrorModel{ErrorName: name, Message: "any message"})
}

// hang blocks a fetch until it is cancelled.
func hang(ctx context.Context) error {
	<-ctx.Done()
	return &url.Error{Op: "Get", URL: "http://any", Err: ctx.Err()}
}

// breakingReader sends data, then fails as a connection that drops.
type breakingReader struct{ data string }

func (b *breakingReader) Read(p []byte) (int, error) {
	if b.data == "" {
		return 0, io.ErrUnexpectedEOF
	}
	n := copy(p, b.data)
	b.data = b.data[n:]
	return n, nil
}

// stallingReader sends data, then waits on ctx forever.
type stallingReader struct {
	ctx  context.Context
	data string
}

func (s *stallingReader) Read(p []byte) (int, error) {
	if s.data == "" {
		<-s.ctx.Done()
		return 0, s.ctx.Err()
	}
	n := copy(p, s.data)
	s.data = s.data[n:]
	return n, nil
}

func readAll(t *testing.T, ctx context.Context, f *copiesForge) (string, error) {
	t.Helper()
	rc, err := f.OpenBlob(ctx, testutil.RandomDID(t), mh.Multihash("any"))
	if err != nil {
		return "", err
	}
	defer rc.Close()
	got, err := io.ReadAll(rc)
	return string(got), err
}

func TestForgeReadsTheNextLocationWhenANodeFailsInAWayItMovesOnFrom(t *testing.T) {
	for name, failure := range map[string]any{
		"does not answer":                               noAnswer("http://node-a/blob"),
		"answers NotAllocated":                          answered("NotAllocated"),
		"answers InternalServerError":                   answered("InternalServerError"),
		"has its proxy answer 502 for it":               proxyAnswer(http.StatusBadGateway),
		"does not answer before the first-byte timeout": hang,
	} {
		t.Run(name, func(t *testing.T) {
			f := newCopiesForge(t, map[string]any{"http://node-a/blob": failure, "http://node-b/blob": "blob"}, "http://node-a/blob", "http://node-b/blob")

			got, err := readAll(t, t.Context(), f)

			require.NoError(t, err)
			require.Equal(t, "blob", got)
		})
	}
}

func TestForgeFailsAtOnceOnAnErrorEveryLocationWouldGive(t *testing.T) {
	for name, failure := range map[string]error{
		"a failure name it does not know": answered("Unauthorized"),
		"an error of its own":             errors.New("any local error"),
		"a proxy's 404":                   proxyAnswer(http.StatusNotFound),
	} {
		t.Run(name, func(t *testing.T) {
			f := newCopiesForge(t, map[string]any{"http://node-a/blob": failure, "http://node-b/blob": "blob"}, "http://node-a/blob", "http://node-b/blob")

			_, err := readAll(t, t.Context(), f)

			require.ErrorIs(t, err, failure)
			require.Equal(t, []fetched{{"http://node-a/blob", 0}}, f.urls())
		})
	}
}

func TestForgeCarriesOnFromTheByteReachedAtTheNextLocation(t *testing.T) {
	for name, first := range map[string]func(context.Context) io.Reader{
		"the node breaks off": func(context.Context) io.Reader { return &breakingReader{data: "par"} },
		"the node stalls":     func(ctx context.Context) io.Reader { return &stallingReader{ctx: ctx, data: "par"} },
	} {
		t.Run(name, func(t *testing.T) {
			f := newCopiesForge(t, map[string]any{"http://node-b/blob": "part of the blob"}, "http://node-a/blob", "http://node-b/blob")
			fetch := f.fetch
			f.fetch = func(ctx context.Context, a retrievalAuthority, loc locator.Location, target commands.CborURL) (io.ReadCloser, error) {
				if target.URL().String() == "http://node-a/blob" {
					f.mu.Lock()
					f.fetches = append(f.fetches, fetched{"http://node-a/blob", loc.Range.Start})
					f.mu.Unlock()
					return io.NopCloser(first(ctx)), nil
				}
				return fetch(ctx, a, loc, target)
			}

			got, err := readAll(t, t.Context(), f)

			require.NoError(t, err)
			require.Equal(t, "part of the blob", got)
			require.Equal(t, []fetched{{"http://node-a/blob", 0}, {"http://node-b/blob", 3}}, f.urls())
		})
	}
}

func TestForgeSkipsANodeThatFailedEarlierInTheRequest(t *testing.T) {
	f := newCopiesForge(t, map[string]any{"http://node-a/blob": noAnswer("http://node-a/blob"), "http://node-b/blob": "blob"}, "http://node-a/blob", "http://node-b/blob")
	ctx := WithNodeMemory(t.Context())
	_, err := readAll(t, ctx, f)
	require.NoError(t, err)

	_, err = readAll(t, ctx, f)

	require.NoError(t, err)
	require.Equal(t, []fetched{{"http://node-a/blob", 0}, {"http://node-b/blob", 0}, {"http://node-b/blob", 0}}, f.urls())
}

func TestForgeKeepsAskingANodeThatAnsweredItDoesNotHoldABlob(t *testing.T) {
	f := newCopiesForge(t, map[string]any{"http://node-a/blob": answered("NotAllocated"), "http://node-b/blob": "blob"}, "http://node-a/blob", "http://node-b/blob")
	ctx := WithNodeMemory(t.Context())

	_, err := readAll(t, ctx, f)

	require.NoError(t, err)
	require.False(t, NodeMemoryOf(ctx).Excluded(f.nodes[0]))
}

func TestForgeSkipsANodeTheCallerExcluded(t *testing.T) {
	f := newCopiesForge(t, map[string]any{"http://node-a/blob": "copy a", "http://node-b/blob": "copy b"}, "http://node-a/blob", "http://node-b/blob")
	ctx := WithNodeMemory(t.Context())
	NodeMemoryOf(ctx).Exclude(f.nodes[0])

	got, err := readAll(t, ctx, f)

	require.NoError(t, err)
	require.Equal(t, "copy b", got)
}

func TestForgeReportsTheNodeItReadsFrom(t *testing.T) {
	f := newCopiesForge(t, map[string]any{"http://node-a/blob": noAnswer("http://node-a/blob"), "http://node-b/blob": "blob"}, "http://node-a/blob", "http://node-b/blob")

	rc, err := f.OpenBlob(t.Context(), testutil.RandomDID(t), mh.Multihash("any"))
	require.NoError(t, err)
	defer rc.Close()

	node, ok := NodeOf(rc)
	require.True(t, ok)
	require.Equal(t, f.nodes[1], node)
}

func TestForgeFailsWithEveryNodesErrorWhenNoLocationAnswers(t *testing.T) {
	f := newCopiesForge(t, map[string]any{
		"http://node-a/blob": noAnswer("http://node-a/blob"),
		"http://node-b/blob": answered("InternalServerError"),
	}, "http://node-a/blob", "http://node-b/blob")

	_, err := readAll(t, t.Context(), f)

	require.ErrorIs(t, err, ErrNoLocationAnswered)
	require.ErrorContains(t, err, "node-a")
	require.ErrorContains(t, err, "any message")
}

func TestForgeStartsEachReadAtARandomLocation(t *testing.T) {
	answers := map[string]any{"http://node-a/blob": "copy a", "http://node-b/blob": "copy b", "http://node-c/blob": "copy c"}
	f := newCopiesForge(t, answers, "http://node-a/blob", "http://node-b/blob", "http://node-c/blob")
	f.shuffle = shuffleLocations

	seen := map[string]bool{}
	for range 100 {
		got, err := readAll(t, t.Context(), f)
		require.NoError(t, err)
		seen[got] = true
	}

	require.Equal(t, map[string]bool{"copy a": true, "copy b": true, "copy c": true}, seen)
}

func TestForgeReportsEachLocationThatFailsARead(t *testing.T) {
	f := newCopiesForge(t, map[string]any{
		"http://node-a/blob": noAnswer("http://node-a/blob"),
		"http://node-b/blob": answered("NotAllocated"),
		"http://node-c/blob": "blob",
	}, "http://node-a/blob", "http://node-b/blob", "http://node-c/blob")
	type report struct {
		node    did.DID
		failure Failure
	}
	var got []report
	ctx := WithFailureReport(t.Context(), func(node did.DID, f Failure) { got = append(got, report{node, f}) })

	_, err := readAll(t, ctx, f)

	require.NoError(t, err)
	require.Equal(t, []report{{f.nodes[0], FailureNoAnswer}, {f.nodes[1], FailureNotAllocated}}, got)
}

func TestForgeRetrieveNamesTheStatusOfAnAnswerWithNoUCANContainer(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		w.WriteHeader(http.StatusBadGateway)
		_, _ = io.WriteString(w, "<html>502 Bad Gateway</html>")
	}))
	t.Cleanup(srv.Close)
	target, err := url.Parse(srv.URL)
	require.NoError(t, err)
	signer, err := ed25519.GenerateIssuer()
	require.NoError(t, err)
	f, err := NewForge(ForgeConfig{Locator: &copiesLocator{}, Signer: signer})
	require.NoError(t, err)
	loc := locator.Location{
		Commitment: locator.Commitment{Node: testutil.RandomDID(t), Content: mh.Multihash("any")},
		Range:      blobindex.Range{Start: 0, End: 3},
	}

	_, err = f.retrieveAt(t.Context(), retrievalAuthority{space: testutil.RandomDID(t)}, loc, commands.CborURL(*target))

	var answer *AnswerError
	require.ErrorAs(t, err, &answer)
	require.Equal(t, AnswerError{StatusCode: http.StatusBadGateway, ContentType: "text/html"}, *answer)
}
