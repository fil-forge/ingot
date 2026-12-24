package blockstore

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"time"

	"github.com/fil-forge/libforge/blobindex"
	"github.com/fil-forge/libforge/commands"
	"github.com/fil-forge/libforge/digestutil"

	indexclient "github.com/fil-forge/indexing-service/pkg/client"
	contentcmds "github.com/fil-forge/libforge/commands/content"
	"github.com/fil-forge/libforge/ucan/retrieval"
	"github.com/fil-forge/ucantone/did"
	"github.com/fil-forge/ucantone/execution"
	"github.com/fil-forge/ucantone/transport"
	"github.com/fil-forge/ucantone/ucan"
	"github.com/fil-forge/ucantone/ucan/delegation"
	"github.com/fil-forge/ucantone/ucan/invocation"
	block "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	mh "github.com/multiformats/go-multihash"
	"go.uber.org/zap"

	"github.com/fil-forge/ingot/blockstore/locator"
	"github.com/fil-forge/ingot/internal/blobhttp"
	"github.com/fil-forge/ingot/internal/cause"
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
	// authorize is authority, fetch is retrieveAt, and shuffle orders a
	// read's locations at random; tests replace them.
	authorize func(ctx context.Context, space did.DID) (retrievalAuthority, error)
	fetch     func(ctx context.Context, auth retrievalAuthority, loc locator.Location, target commands.CborURL) (io.ReadCloser, error)
	shuffle   func([]locator.Location)
	// firstByte and stall bound how long a location may keep a read
	// waiting: for its first byte, and for each byte after.
	firstByte, stall time.Duration
	signer           ucan.Issuer // service identity (issuer of /content/retrieve invocations)
	httpClient       *http.Client
	logger           *zap.Logger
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
	// FirstByteTimeout is how long a location may take to send a read's
	// first byte, and StallTimeout how long it may then pause, before the
	// read moves on to the next location. Zero is DefaultFirstByteTimeout
	// and DefaultStallTimeout.
	FirstByteTimeout, StallTimeout time.Duration
}

// The defaults of ForgeConfig's timeouts.
// shortcut: guesses; adjust once reads on real nodes are measured.
const (
	DefaultFirstByteTimeout = 5 * time.Second
	DefaultStallTimeout     = 15 * time.Second
)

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
		shuffle:    shuffleLocations,
		firstByte:  cmp.Or(cfg.FirstByteTimeout, DefaultFirstByteTimeout),
		stall:      cmp.Or(cfg.StallTimeout, DefaultStallTimeout),
	}
	f.authorize, f.fetch = f.authority, f.retrieveAt
	return f, nil
}

// retrieve resolves digest within space through the locator and opens
// start..end of it (an inclusive sub-range of the located bytes, HTTP Range
// semantics; end < 0 is the locator's whole range) at one of its locations,
// returning the reader and the expected byte length. The reader moves on to
// the next location when the one it reads fails, and carries on from the
// byte it reached (locationRead). The caller owns the reader and must Close
// it.
//
// It logs any error before returning it. OpenBlob hands the returned reader
// straight to the S3 layer, which streams it as a fixed-length body; a
// retrieval that fails there otherwise surfaces only as a bare client-side
// EOF mid-body, with nothing attributable in ingot's own logs.
func (f *Forge) retrieve(ctx context.Context, space did.DID, digest mh.Multihash, start, end int64) (io.ReadCloser, int64, error) {
	r, err := f.openRead(ctx, space, digest, start, end)
	if err != nil {
		if !errors.Is(err, ErrNotFound) {
			f.logger.Warn("forge: retrieve failed",
				zap.Stringer("space", space), zap.String("digest", digestutil.Format(digest)), zap.Error(err))
			err = cause.Tag(cause.ForgeRead, err)
		}
		return nil, 0, err
	}
	return r, r.length, nil
}

func (f *Forge) openRead(ctx context.Context, space did.DID, digest mh.Multihash, start, end int64) (*locationRead, error) {
	locations, err := f.locator.Locate(ctx, []did.DID{space}, digest)
	if err != nil {
		var nf locator.NotFoundError
		if errors.As(err, &nf) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("forge: locate %s: %w", digestutil.Format(digest), err)
	}
	if len(locations) == 0 {
		return nil, ErrNotFound
	}
	for i := range locations {
		if locations[i].Range, err = narrow(locations[i].Range, start, end); err != nil {
			return nil, fmt.Errorf("forge: %s: %w", digestutil.Format(digest), err)
		}
	}
	// The commitment's space scopes the retrieve capability; fall back to
	// the caller's space if the commitment lacks one (the local locator
	// always stamps it).
	if cm := locations[0].Commitment; cm.Space != did.Undef {
		space = cm.Space
	}
	auth, err := f.authorize(ctx, space)
	if err != nil {
		return nil, err
	}
	f.shuffle(locations)
	nodes := NodeMemoryOf(ctx)
	if nodes == nil {
		nodes = NewNodeMemory()
	}
	r := &locationRead{
		f: f, ctx: ctx, space: space, digest: digest, auth: auth, nodes: nodes,
		locs:   locations,
		length: locations[0].Range.End - locations[0].Range.Start + 1,
	}
	if err := r.open(); err != nil {
		return nil, err
	}
	return r, nil
}

// shuffleLocations orders a read's locations at random, so the reads of a
// blob stored at several nodes spread over them, and a node that is down
// costs only the reads that pick it first.
func shuffleLocations(locs []locator.Location) {
	rand.Shuffle(len(locs), func(i, j int) { locs[i], locs[j] = locs[j], locs[i] })
}

// narrow narrows located range rg to the caller's inclusive sub-range
// [start, end]. rg is inclusive too and, for a whole blob, starts at 0, so
// the sub-range maps to [rg.Start+start, rg.Start+end], with the end clamped
// to the located end (HTTP Range semantics). The decrypting read path uses
// this to fetch only the ciphertext chunks it needs. end < 0 keeps rg.
func narrow(rg blobindex.Range, start, end int64) (blobindex.Range, error) {
	if end < 0 {
		return rg, nil
	}
	first := rg.Start + start
	if start < 0 || end < start || first > rg.End {
		return rg, fmt.Errorf("range [%d,%d] is unsatisfiable", start, end)
	}
	return blobindex.Range{Start: first, End: min(rg.Start+end, rg.End)}, nil
}

// retrievalAuthority is the proof chain a retrieve from space is invoked
// with.
type retrievalAuthority struct {
	space  did.DID
	proofs []ucan.Delegation
	links  []cid.Cid
}

// authority is the request's retrieval authority for space: the requesting
// access key's space→…→agent chain, from the proof store the auth layer
// scoped onto this request's context. No store (a context that never passed
// through the IAM layer) or an empty chain is an auth gap, not absent data,
// and is the same at every location.
func (f *Forge) authority(ctx context.Context, space did.DID) (retrievalAuthority, error) {
	store, ok := reqscope.ProofStore(ctx)
	if !ok {
		return retrievalAuthority{}, fmt.Errorf("forge: no request-scoped retrieval authority for space %s", space)
	}
	proofs, links, err := store.ProofChain(ctx, f.signer.DID(), contentcmds.Retrieve.Command, space)
	if err != nil {
		return retrievalAuthority{}, fmt.Errorf("forge: retrieval proof chain for %s: %w", space, err)
	}
	if len(proofs) == 0 {
		return retrievalAuthority{}, fmt.Errorf("forge: no retrieval authority for space %s (no cached delegation chain)", space)
	}
	return retrievalAuthority{space: space, proofs: proofs, links: links}, nil
}

// retrieveAt issues the /content/retrieve of loc's range to target, one URL
// of loc's node.
func (f *Forge) retrieveAt(ctx context.Context, auth retrievalAuthority, loc locator.Location, target commands.CborURL) (io.ReadCloser, error) {
	inv, err := contentcmds.Retrieve.Invoke(
		f.signer,
		auth.space,
		&contentcmds.RetrieveArguments{
			Blob:  contentcmds.Blob{Digest: loc.Commitment.Content},
			Range: contentcmds.Range{Start: uint64(loc.Range.Start), End: uint64(loc.Range.End)},
		},
		// The audience is the storage provider that issued the location
		// commitment.
		invocation.WithAudience(loc.Commitment.Node),
		invocation.WithProofs(auth.links...),
	)
	if err != nil {
		return nil, fmt.Errorf("forge: build retrieve invocation: %w", err)
	}

	rclient, err := retrieval.NewClient(target.URL(), retrieval.WithHTTPClient(f.httpClient))
	if err != nil {
		return nil, fmt.Errorf("forge: build retrieval client: %w", err)
	}
	rclient.Codec = answerCodec{rclient.Codec}

	_, _, meta, err := ucanexec.Execute[*contentcmds.RetrieveOK](
		ctx, rclient, inv,
		execution.WithDelegations(auth.proofs...),
	)
	if err != nil {
		return nil, fmt.Errorf("forge: retrieve %s from %s: %w", digestutil.Format(loc.Commitment.Content), loc.Commitment.Node, err)
	}

	hcRes, ok := meta.(*retrieval.HTTPHeaderResponseContainer)
	if !ok {
		return nil, fmt.Errorf("forge: unexpected retrieval metadata type %T", meta)
	}
	return hcRes.Body, nil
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
		return nil, cause.Tag(cause.ForgeRead, fmt.Errorf("forge: read retrieve body for %s: %w", c, err))
	}
	if int64(len(body)) != wantLen {
		return nil, cause.Tag(cause.ForgeRead, fmt.Errorf("forge: %s short read: got %d bytes, want %d", c, len(body), wantLen))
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

// AnswerError is an answer from a node's URL that carries no UCAN container:
// a proxy in front of the node answering for it, such as Caddy's 502 while
// Piri restarts.
type AnswerError struct {
	StatusCode  int
	ContentType string
}

func (e *AnswerError) Error() string {
	return fmt.Sprintf("forge: node answered HTTP %d (content type %q) with no UCAN container", e.StatusCode, e.ContentType)
}

// answerCodec is the retrieval codec, except that an answer with no UCAN
// container fails with an AnswerError, which keeps its status, and has its
// body closed, which the retrieval codec leaves open.
type answerCodec struct {
	transport.OutboundCodec[*http.Request, *http.Response]
}

func (c answerCodec) Decode(res *http.Response) (ucan.Container, error) {
	if res.Header.Get(retrieval.HTTPHeaderName) == "" {
		if res.Body != nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 4<<10))
			_ = res.Body.Close()
		}
		return nil, &AnswerError{StatusCode: res.StatusCode, ContentType: res.Header.Get("Content-Type")}
	}
	return c.OutboundCodec.Decode(res)
}
