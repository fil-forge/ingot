package blockstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"

	"github.com/fil-forge/libforge/blobindex"
	"github.com/fil-forge/libforge/commands"
	"github.com/fil-forge/libforge/digestutil"

	indexclient "github.com/fil-forge/indexing-service/pkg/client"
	contentcmds "github.com/fil-forge/libforge/commands/content"
	"github.com/fil-forge/libforge/ucan/retrieval"
	"github.com/fil-forge/ucantone/did"
	"github.com/fil-forge/ucantone/execution"
	"github.com/fil-forge/ucantone/ucan"
	"github.com/fil-forge/ucantone/ucan/delegation"
	"github.com/fil-forge/ucantone/ucan/invocation"
	block "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	mh "github.com/multiformats/go-multihash"
	"go.uber.org/zap"

	"github.com/fil-forge/ingot/blockstore/locator"
	"github.com/fil-forge/ingot/internal/blobhttp"
	"github.com/fil-forge/ingot/internal/reqscope"
	"github.com/fil-forge/ingot/internal/tracing"
	"github.com/fil-forge/ingot/internal/ucanexec"
)

// retrievalAuthTTL bounds the lifetime of per-space retrieval re-delegations
// issued to the indexer (see newAuthorizeRetrieval).
const retrievalAuthTTL = 60 // seconds

// ErrNotFound is returned by GetBlock when the locator has no location for the
// requested CID.
var ErrNotFound = errors.New("blockstore: not found")

// Forge is a read-only block reader that resolves CIDs through a locator
// (the local blob_locations table, or the Forge indexing-service) and
// fetches the underlying bytes via authorized, UCAN-wrapped ranged reads
// against piri storage nodes.
//
// Reads are per-space: every method takes the owning bucket's space DID,
// which selects the blob location and scopes the /content/retrieve
// invocation. Retrieval authority (a space→…→agent proof chain) comes from
// the request-scoped proof store the auth layer stashes on the context
// ([reqscope.ProofStore]) — the store of the access key that made the
// request, so a read can only use that key's own delegations. A context
// with no scoped store (one that never passed through the IAM layer, such
// as a background job) cannot retrieve.
type Forge struct {
	locator locator.Locator
	// fetch is retrieveAt, which tests replace.
	fetch      func(ctx context.Context, space did.DID, digest mh.Multihash, loc locator.Location, target commands.CborURL, start, end int64) (io.ReadCloser, int64, error)
	signer     ucan.Issuer // service identity (issuer of /content/retrieve invocations)
	httpClient *http.Client
	logger     *zap.Logger
}

var (
	_ BlockReader     = (*Forge)(nil)
	_ BlobReader      = (*Forge)(nil)
	_ BlobRangeReader = (*Forge)(nil)
)

// ForgeConfig wires a read-only Forge block reader.
type ForgeConfig struct {
	// Locator, when set, resolves blob locations instead of the indexing-service
	// — the appliance read tier (e.g. registry.LocalLocator over blob_locations).
	// When nil, an indexing-service-backed locator is built from
	// IndexerEndpoint/IndexerDID. Either way the retrieval path is identical.
	Locator locator.Locator
	// IndexerEndpoint is the indexing-service URL. Required only when Locator is nil.
	IndexerEndpoint string
	// IndexerDID is the indexing-service principal. Required only when Locator is nil.
	IndexerDID string
	// Signer is the upload-service identity; issuer of /content/retrieve invocations.
	Signer ucan.Issuer
	// HTTPClient is used for indexer queries and piri retrievals. Optional;
	// defaults to blobhttp.NewClient(0).
	HTTPClient *http.Client
	// Logger is optional.
	Logger *zap.Logger
}

// NewForge constructs a Forge block reader. It uses cfg.Locator when set (the
// appliance read tier); otherwise it builds an indexing-service-backed locator
// from IndexerEndpoint/IndexerDID.
func NewForge(cfg ForgeConfig) (*Forge, error) {
	if cfg.Signer == nil {
		return nil, errors.New("forge blockstore: signer is required")
	}

	httpc := cfg.HTTPClient
	if httpc == nil {
		httpc = blobhttp.NewClient(0)
	}
	logger := cfg.Logger
	if logger == nil {
		logger = zap.NewNop()
	}

	loc := cfg.Locator
	if loc == nil {
		// No locator injected: resolve through the indexing-service.
		if cfg.IndexerEndpoint == "" {
			return nil, errors.New("forge blockstore: indexer endpoint is required (no locator injected)")
		}
		if cfg.IndexerDID == "" {
			return nil, errors.New("forge blockstore: indexer DID is required (no locator injected)")
		}
		endpointURL, err := url.Parse(cfg.IndexerEndpoint)
		if err != nil {
			return nil, fmt.Errorf("forge blockstore: parse indexer endpoint: %w", err)
		}
		indexerDID, err := did.Parse(cfg.IndexerDID)
		if err != nil {
			return nil, fmt.Errorf("forge blockstore: parse indexer DID: %w", err)
		}
		idxClient, err := indexclient.New(indexerDID, *endpointURL, indexclient.WithHTTPClient(httpc))
		if err != nil {
			return nil, fmt.Errorf("forge blockstore: build indexing-service client: %w", err)
		}
		loc = locator.NewIndexLocator(idxClient, newAuthorizeRetrieval(cfg.Signer, indexerDID))
	}

	f := &Forge{
		locator:    loc,
		signer:     cfg.Signer,
		httpClient: httpc,
		logger:     logger,
	}
	f.fetch = f.retrieveAt
	return f, nil
}

// retrieve resolves c within space through the locator and issues a
// UCAN-authorized /content/retrieve to the piri node that holds it, returning
// the response body stream and the expected byte length (the location Range
// is inclusive, so End-Start+1). The caller owns the returned reader and must
// Close it. Shared by GetBlock (which buffers small catalog blocks) and
// OpenBlob (which streams large body blobs straight through).
//
// It logs any error before returning it. OpenBlob hands the returned reader
// straight to the S3 layer, which streams it as a fixed-length body; a
// retrieval that fails there (e.g. piri answering a failure receipt in an
// empty 200 when it can't resolve a did:plc principal in the proof chain)
// otherwise surfaces only as a bare client-side EOF mid-body, with nothing
// attributable in ingot's own logs.
// start/end select an inclusive sub-range of the located bytes (HTTP Range
// semantics). end < 0 retrieves the locator's whole range (the entire blob,
// for a body blob).
func (f *Forge) retrieve(ctx context.Context, space did.DID, digest mh.Multihash, start, end int64) (io.ReadCloser, int64, error) {
	rc, got, err := f.doRetrieve(ctx, space, digest, start, end)
	if err != nil && !errors.Is(err, ErrNotFound) {
		f.logger.Warn("forge: retrieve failed",
			zap.Stringer("space", space), zap.String("digest", digestutil.Format(digest)), zap.Error(err))
	}
	return rc, got, err
}

func (f *Forge) doRetrieve(ctx context.Context, space did.DID, digest mh.Multihash, start, end int64) (io.ReadCloser, int64, error) {
	locations, err := f.locator.Locate(ctx, []did.DID{space}, digest)
	if err != nil {
		var nf locator.NotFoundError
		if errors.As(err, &nf) {
			return nil, 0, ErrNotFound
		}
		return nil, 0, fmt.Errorf("forge: locate %s: %w", digestutil.Format(digest), err)
	}
	if len(locations) == 0 {
		return nil, 0, ErrNotFound
	}

	// Each location, and each of its URLs, is tried in turn, from the one
	// the ctx's location offset names: the copies of a blob stored as copies
	// are its locations. A node that answers that it does not hold the blob
	// is invalidated.
	if n := LocationOffset(ctx); n%len(locations) != 0 {
		n = (n%len(locations) + len(locations)) % len(locations)
		locations = append(locations[n:len(locations):len(locations)], locations[:n]...)
	}
	var errs []error
	for _, loc := range locations {
		if len(loc.Commitment.Location) == 0 {
			errs = append(errs, fmt.Errorf("forge: empty location URL set for %s at %s", digestutil.Format(digest), loc.Commitment.Node))
			continue
		}
		for _, target := range loc.Commitment.Location {
			rc, n, err := f.fetch(ctx, space, digest, loc, target, start, end)
			if err == nil {
				return rc, n, nil
			}
			errs = append(errs, err)
			if ctx.Err() != nil {
				return nil, 0, errors.Join(errs...)
			}
			if isNotAllocated(err) {
				f.invalidate(ctx, space, loc)
			}
		}
	}
	return nil, 0, errors.Join(errs...)
}

type locationOffsetKey struct{}

// WithLocationOffset makes the reads through ctx try a blob's locations from
// the n-th, wrapping round, so that a read asked for again after a failure
// part way tries another copy first.
func WithLocationOffset(ctx context.Context, n int) context.Context {
	return context.WithValue(ctx, locationOffsetKey{}, n)
}

// LocationOffset is the location offset ctx carries, 0 when it carries none.
func LocationOffset(ctx context.Context) int {
	n, _ := ctx.Value(locationOffsetKey{}).(int)
	return n
}

// notAllocated is the name of the failure a storage node answers a retrieve
// with when it does not hold the blob in the space.
const notAllocated = "NotAllocated"

func isNotAllocated(err error) bool {
	var named interface{ Name() string }
	return errors.As(err, &named) && named.Name() == notAllocated
}

// invalidate has the locator invalidate loc's node, when it can.
func (f *Forge) invalidate(ctx context.Context, space did.DID, loc locator.Location) {
	fg, ok := f.locator.(locator.LocationInvalidator)
	if !ok {
		return
	}
	if err := fg.InvalidateLocation(ctx, space, loc.Commitment.Content, loc.Commitment.Node); err != nil {
		f.logger.Warn("forge: invalidate a location", zap.Stringer("node", loc.Commitment.Node), zap.Error(err))
	}
}

// retrieveAt issues the /content/retrieve of start..end of loc to target, one
// URL of loc's node.
func (f *Forge) retrieveAt(ctx context.Context, space did.DID, digest mh.Multihash, loc locator.Location, target commands.CborURL, start, end int64) (io.ReadCloser, int64, error) {
	cm := loc.Commitment

	// Narrow the located range to the caller's inclusive sub-range. loc.Range
	// is inclusive too and, for a whole blob, starts at 0 — so the sub-range
	// maps to [Range.Start+start, Range.Start+end], with the end clamped to
	// the located end (HTTP Range semantics). The decrypting read path uses
	// this to fetch only the ciphertext chunks it needs.
	if end >= 0 {
		first := loc.Range.Start + start
		if start < 0 || end < start || first > loc.Range.End {
			return nil, 0, fmt.Errorf("forge: range [%d,%d] of %s is unsatisfiable", start, end, digestutil.Format(digest))
		}
		last := loc.Range.Start + end
		if last > loc.Range.End {
			last = loc.Range.End
		}
		loc.Range = blobindex.Range{Start: first, End: last}
	}

	// The commitment's space scopes the retrieve capability; fall back to
	// the caller's space if the commitment lacks one (the local locator
	// always stamps it).
	if cm.Space != did.Undef {
		space = cm.Space
	}

	// audience for the retrieve invocation is the storage provider that issued
	// the location commitment.
	provider := cm.Node

	// Retrieval authority is the requesting access key's space→…→agent
	// chain, from the proof store the auth layer scoped onto this request's
	// context. No store (a context that never passed through the IAM layer)
	// or an empty chain is an auth gap, not absent data — surface it
	// explicitly.
	store, ok := reqscope.ProofStore(ctx)
	if !ok {
		return nil, 0, fmt.Errorf("forge: no request-scoped retrieval authority for space %s", space)
	}
	proofs, links, err := store.ProofChain(ctx, f.signer.DID(), contentcmds.Retrieve.Command, space)
	if err != nil {
		return nil, 0, fmt.Errorf("forge: retrieval proof chain for %s: %w", space, err)
	}
	if len(proofs) == 0 {
		return nil, 0, fmt.Errorf("forge: no retrieval authority for space %s (no cached delegation chain)", space)
	}

	inv, err := contentcmds.Retrieve.Invoke(
		f.signer,
		space,
		&contentcmds.RetrieveArguments{
			Blob:  contentcmds.Blob{Digest: cm.Content},
			Range: contentcmds.Range{Start: uint64(loc.Range.Start), End: uint64(loc.Range.End)},
		},
		invocation.WithAudience(provider),
		invocation.WithProofs(links...),
	)
	if err != nil {
		return nil, 0, fmt.Errorf("forge: build retrieve invocation: %w", err)
	}

	rclient, err := retrieval.NewClient(target.URL(), retrieval.WithHTTPClient(f.httpClient))
	if err != nil {
		return nil, 0, fmt.Errorf("forge: build retrieval client: %w", err)
	}

	_, _, meta, err := ucanexec.Execute[*contentcmds.RetrieveOK](
		ctx, rclient, inv,
		execution.WithDelegations(proofs...),
	)
	if err != nil {
		return nil, 0, fmt.Errorf("forge: retrieve %s: %w", digestutil.Format(digest), err)
	}

	hcRes, ok := meta.(*retrieval.HTTPHeaderResponseContainer)
	if !ok {
		return nil, 0, fmt.Errorf("forge: unexpected retrieval metadata type %T", meta)
	}
	// Range is inclusive, so the expected length is End - Start + 1.
	return hcRes.Body, loc.Range.End - loc.Range.Start + 1, nil
}

// GetBlock resolves the CID through the locator and retrieves the bytes from piri
// via a UCAN-authorized /content/retrieve. It buffers the whole block, so it is
// for small catalog blocks; object-body blobs use the streaming OpenBlob.
func (f *Forge) GetBlock(ctx context.Context, space did.DID, c cid.Cid) (block.Block, error) {
	rc, wantLen, err := f.retrieve(ctx, space, c.Hash(), 0, -1)
	if err != nil {
		return nil, err
	}
	defer rc.Close()

	body, err := io.ReadAll(rc)
	if err != nil {
		return nil, fmt.Errorf("forge: read retrieve body for %s: %w", c, err)
	}
	if int64(len(body)) != wantLen {
		return nil, fmt.Errorf("forge: %s short read: got %d bytes, want %d", c, len(body), wantLen)
	}
	// Counted here rather than in Cached, so the count holds with the block
	// cache disabled.
	tracing.CountRead(ctx, tracing.BlockNetwork)
	return block.NewBlockWithCid(body, c)
}

// OpenBlob streams an object-body blob from piri by digest, without buffering it
// in memory — the network counterpart of BlobCache.OpenBlob. Bytes are served
// straight off the /content/retrieve response; the caller owns the reader and
// must Close it.
func (f *Forge) OpenBlob(ctx context.Context, space did.DID, digest mh.Multihash) (io.ReadCloser, error) {
	rc, _, err := f.retrieve(ctx, space, digest, 0, -1)
	return rc, err
}

// OpenBlobRange streams stored bytes [start, end] (inclusive) of an
// object-body blob from piri — a ranged /content/retrieve, so the decrypting
// read path fetches only the ciphertext chunks a plaintext range needs
// rather than the whole blob.
func (f *Forge) OpenBlobRange(ctx context.Context, space did.DID, digest mh.Multihash, start, end int64) (io.ReadCloser, error) {
	rc, _, err := f.retrieve(ctx, space, digest, start, end)
	return rc, err
}

// newAuthorizeRetrieval returns the AuthorizeRetrievalFunc the IndexLocator
// calls before each indexer query. Per space, the agent re-delegates
// /content/retrieve to the indexer (short-lived) backed by its own cached
// space→…→agent chain from the proof store — the same authority the retrieve
// path uses. Spaces with no cached chain are skipped: the indexer simply
// won't serve those spaces' locations until an authorize supplies one.
func newAuthorizeRetrieval(signer ucan.Issuer, indexerDID did.DID) locator.AuthorizeRetrievalFunc {
	return func(ctx context.Context, spaces []did.DID) ([]ucan.Delegation, error) {
		store, ok := reqscope.ProofStore(ctx)
		if !ok {
			return nil, nil
		}
		var dlgs []ucan.Delegation
		for _, space := range spaces {
			chain, _, err := store.ProofChain(ctx, signer.DID(), contentcmds.Retrieve.Command, space)
			if err != nil {
				return nil, err
			}
			if len(chain) == 0 {
				continue
			}
			// The re-delegation's backing chain travels alongside it (the
			// same shape forgeclient uses): proofs attach at execution
			// time, not on the delegation itself.
			dlg, err := contentcmds.Retrieve.Delegate(
				signer,
				indexerDID,
				space,
				delegation.WithExpiration(ucan.Now()+retrievalAuthTTL),
			)
			if err != nil {
				return nil, err
			}
			dlgs = append(dlgs, dlg)
			dlgs = append(dlgs, chain...)
		}
		return dlgs, nil
	}
}
