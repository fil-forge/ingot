package blockstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"
	"testing"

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

// copiesLocator locates a digest at one node for each URL, and records the
// nodes InvalidateLocation is told of.
type copiesLocator struct {
	locs        []locator.Location
	invalidated []did.DID
}

func (c *copiesLocator) Locate(context.Context, []did.DID, mh.Multihash) ([]locator.Location, error) {
	return c.locs, nil
}

func (c *copiesLocator) LocateMany(context.Context, []did.DID, []mh.Multihash) (blobindex.MultihashMap[[]locator.Location], error) {
	return nil, nil
}

func (c *copiesLocator) InvalidateLocation(_ context.Context, _ did.DID, _ mh.Multihash, node did.DID) error {
	c.invalidated = append(c.invalidated, node)
	return nil
}

// newCopiesForge is a Forge over a blob stored at one node for each of urls,
// whose fetch from a URL answers with answers[url]: an error, or the bytes.
func newCopiesForge(t *testing.T, answers map[string]any, urls ...string) (*Forge, *copiesLocator, []did.DID) {
	t.Helper()
	signer, err := ed25519.GenerateIssuer()
	require.NoError(t, err, "generate signer")
	loc := &copiesLocator{}
	var nodes []did.DID
	for _, u := range urls {
		target, err := url.Parse(u)
		require.NoError(t, err)
		node := testutil.RandomDID(t)
		nodes = append(nodes, node)
		loc.locs = append(loc.locs, locator.Location{
			Commitment: locator.Commitment{Node: node, Location: []commands.CborURL{commands.CborURL(*target)}},
			Range:      blobindex.Range{Start: 0, End: 3},
		})
	}
	f, err := NewForge(ForgeConfig{Locator: loc, Signer: signer})
	require.NoError(t, err, "NewForge")
	f.fetch = func(_ context.Context, _ did.DID, _ mh.Multihash, _ locator.Location, target commands.CborURL, _, _ int64) (io.ReadCloser, int64, error) {
		switch a := answers[target.URL().String()].(type) {
		case error:
			return nil, 0, a
		case string:
			return io.NopCloser(strings.NewReader(a)), int64(len(a)), nil
		}
		return nil, 0, fmt.Errorf("no answer for %s", target.URL())
	}
	return f, loc, nodes
}

func TestForgeReadsTheNextCopyWhenANodeFails(t *testing.T) {
	f, _, _ := newCopiesForge(t, map[string]any{
		"http://node-a/blob": errors.New("connection refused"),
		"http://node-b/blob": "blob",
	}, "http://node-a/blob", "http://node-b/blob")

	rc, err := f.OpenBlob(t.Context(), testutil.RandomDID(t), mh.Multihash("any"))
	require.NoError(t, err)
	got, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.Equal(t, "blob", string(got))
}

func TestForgeStartsAtTheLocationTheOffsetNames(t *testing.T) {
	for offset, want := range map[int]string{0: "copy a", 1: "copy b", 2: "copy a", 3: "copy b", -1: "copy b"} {
		t.Run(fmt.Sprintf("offset %d", offset), func(t *testing.T) {
			f, _, _ := newCopiesForge(t, map[string]any{
				"http://node-a/blob": "copy a",
				"http://node-b/blob": "copy b",
			}, "http://node-a/blob", "http://node-b/blob")

			rc, err := f.OpenBlob(WithLocationOffset(t.Context(), offset), testutil.RandomDID(t), mh.Multihash("any"))
			require.NoError(t, err)
			got, err := io.ReadAll(rc)
			require.NoError(t, err)
			require.Equal(t, want, string(got))
		})
	}
}

func TestForgeInvalidatesANodeThatNoLongerHoldsTheBlob(t *testing.T) {
	notAllocated := fmt.Errorf("forge: retrieve: %w", edm.ErrorModel{ErrorName: "NotAllocated", Message: "no allocation"})
	f, loc, nodes := newCopiesForge(t, map[string]any{
		"http://node-a/blob": notAllocated,
		"http://node-b/blob": errors.New("connection refused"),
		"http://node-c/blob": "blob",
	}, "http://node-a/blob", "http://node-b/blob", "http://node-c/blob")

	_, err := f.OpenBlob(t.Context(), testutil.RandomDID(t), mh.Multihash("any"))
	require.NoError(t, err)
	require.Equal(t, []did.DID{nodes[0]}, loc.invalidated)
}

func TestForgeFailsWithEveryNodesErrorWhenNoCopyAnswers(t *testing.T) {
	f, _, _ := newCopiesForge(t, map[string]any{
		"http://node-a/blob": errors.New("node a is down"),
		"http://node-b/blob": errors.New("node b is down"),
	}, "http://node-a/blob", "http://node-b/blob")

	_, err := f.OpenBlob(t.Context(), testutil.RandomDID(t), mh.Multihash("any"))
	require.ErrorContains(t, err, "node a is down")
	require.ErrorContains(t, err, "node b is down")
}
