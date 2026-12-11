package uploader

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	nethttp "net/http"
	"os"
	"time"

	"github.com/fil-forge/libforge/blobindex"
	blobcmds "github.com/fil-forge/libforge/commands/blob"
	stripecmds "github.com/fil-forge/libforge/commands/stripe"
	ucanlib "github.com/fil-forge/libforge/ucan"
	"github.com/fil-forge/ucantone/did"
	"github.com/fil-forge/ucantone/ucan"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multicodec"
	"github.com/multiformats/go-multihash"
	gocache "github.com/patrickmn/go-cache"
	"go.uber.org/zap"

	"github.com/fil-forge/ingot/blockstore"
	"github.com/fil-forge/ingot/forgeclient"
	"github.com/fil-forge/ingot/internal/blobhttp"
	"github.com/fil-forge/ingot/internal/reqscope"
)

// Uploader is the seam between the catalog log's flusher and durable
// Forge storage: it ships one sealed segment's CAR. The implementation
// streams the file body straight into the HTTP PUT, never materializing
// it as a []block.Block.
//
// SubmitShard returns the shipped CAR's published location (provider DID +
// retrieval URL from the accept-time commitment) so the flush path can record
// it — plus each inner block's byte range — in the local location/inclusion
// tables before the segment is marked shipped. A zero-value location (no
// Provider/URL) means the implementation shipped nothing durable (e.g. the
// test fakes' no-op uploader).
type Uploader interface {
	// SubmitShard ships one sealed CAR to Forge. Alongside the CAR's
	// location it returns the digest of the shard's sharded-dag-index blob:
	// the ship registers TWO blobs in the space (the CAR and its index), and
	// deleting the bucket later must release both. Nil when nothing shipped.
	SubmitShard(ctx context.Context, plane blockstore.Plane, space did.DID, shard CARShard) (BlobLocation, multihash.Multihash, error)
	// CaptureShipAuthority records the request's proof store on ctx, if it
	// carries one that background work may borrow and that holds a chain for
	// the ship's command (/blob/add, or /stripe/add when segments are stored
	// as copies) on space, as the authority SubmitShard ships space's segments
	// with. SubmitShard runs outside any request, so every write that appends
	// catalog blocks hands it its request, not only a write that uploads a
	// body.
	CaptureShipAuthority(ctx context.Context, space did.DID)
}

// CatalogStriper is an Uploader that may store a shard's CAR and index as stripes.
type CatalogStriper interface {
	// CatalogStripes returns the stripes SubmitShard stores shard's CAR and its
	// index as. ok is false when it stores them as blobs.
	CatalogStripes(shard CARShard) (car, index cid.Cid, ok bool, err error)
}

// CatalogCopies is how many copies of each catalog segment and of its index
// blob a region that codes stores.
const CatalogCopies = 3

// CatalogStripe is S, the link of the stripe record, for a catalog blob of
// digest and size stored as CatalogCopies copies.
func CatalogStripe(digest multihash.Multihash, size int64) (cid.Cid, error) {
	digests := make([]multihash.Multihash, CatalogCopies)
	for i := range digests {
		digests[i] = digest
	}
	rec, err := stripecmds.RecordFor(stripecmds.Copies(CatalogCopies), uint64(size), digests)
	if err != nil {
		return cid.Undef, fmt.Errorf("the stripe record of %s: %w", digest, err)
	}
	return rec.Link()
}

// CARShard describes one plane's sealed CAR file ready to ship. All
// fields refer to data that already exists on disk or was precomputed
// at seal time.
type CARShard struct {
	// Path is the absolute path to the sealed CAR file. SubmitShard
	// streams from this path into the HTTP PUT body.
	Path string
	// Size is the file's byte length, set as the request's Content-Length.
	Size int64
	// SHA256 is the SHA-256 multihash of the CAR's bytes, reused both as
	// the blob digest in /blob/add and as the CAR digest the index is
	// keyed by.
	SHA256 multihash.Multihash
	// Positions maps each block's CID to its offset/length inside the CAR.
	Positions map[cid.Cid]blockstore.BlockLoc
}

// Forge ships shards to the Forge network as a guppy-style edge client:
// for each shard it invokes /blob/add against the upload service
// (sprue), PUTs the CAR locally, concludes the put receipt, awaits
// accept, then publishes the shard's sharded-dag-index via /index/add.
// Sprue routes the allocate to the home provider's piri and witnesses
// the control plane. With catalogStripes set, the CAR and the index blob
// each go out as one /stripe/add of CatalogCopies copies instead of /blob/add.
type Forge struct {
	client         *forgeclient.Client
	putClient      *nethttp.Client
	logger         *zap.Logger
	catalogStripes bool

	// shipProofs caches, per space, the most recent borrowable proof store
	// seen on an in-request body upload to that space (UploadBlob,
	// StartBlob). Work that runs outside any request falls back to it: a
	// release's /blob/remove, when the release carries no authority of its
	// own, the session-expiry aborts, registration renewals, and the catalog
	// segment ship (SubmitShard) when commitProofs can't serve it. An
	// upload's grant covers all of their commands.
	shipProofs *gocache.Cache

	// commitProofs caches, per space, the proof store of the most recent
	// write that committed catalog blocks to it (CaptureShipAuthority), if
	// that store was borrowable and held a chain for the ship's command for the space. Hilt
	// grants each catalog-changing operation the ship's commands, but not
	// necessarily the release, abort and registration commands shipProofs
	// serves (a tagging-only key's grant has none of them), so SubmitShard
	// alone reads it, ahead of shipProofs.
	commitProofs *gocache.Cache
}

// shipProofsTTL bounds how long a captured ship store lives. Comfortably
// longer than the seal→ship latency (seconds) and flush-retry window, so a
// segment sealed just after a write still finds its space's store.
const shipProofsTTL = time.Hour

// noCapturedAuthority says why shipProofStore found nothing outside a
// request, for the errors of the calls that need it.
const noCapturedAuthority = "no body upload has left a borrowable store within the last hour"

// ForgeConfig wires a Forge uploader.
//
// Client is the configured edge-client to sprue (it carries the agent
// signer, sprue's DID/URL, and the login-derived token store).
type ForgeConfig struct {
	Client    *forgeclient.Client
	PutClient *nethttp.Client // optional; defaults to blobhttp.NewClient(0)
	Logger    *zap.Logger
	// CatalogStripes stores each catalog segment and its index blob as a
	// stripe of CatalogCopies copies. Unset ships them through /blob/add.
	CatalogStripes bool
}

// NewForge validates the config and returns a Forge uploader.
func NewForge(cfg ForgeConfig) (*Forge, error) {
	if cfg.Client == nil {
		return nil, errors.New("uploader: forge client is required")
	}
	pc := cfg.PutClient
	if pc == nil {
		pc = blobhttp.NewClient(0)
	}
	logger := cfg.Logger
	if logger == nil {
		logger = zap.NewNop()
	}
	return &Forge{
		client:         cfg.Client,
		putClient:      pc,
		logger:         logger,
		catalogStripes: cfg.CatalogStripes,
		shipProofs:     gocache.New(shipProofsTTL, shipProofsTTL),
		commitProofs:   gocache.New(shipProofsTTL, shipProofsTTL),
	}, nil
}

// captureShipProofs records the proof store of ctx's request as the ship
// authority for space (called on in-request writes), if background work may
// borrow it (reqscope.BorrowableProofStore): the access key's own store,
// whose chains skip any delegation revoked since it was captured, where the
// revocation applies to the chain. A write authorized by a store only it may
// use, one holding a delegation known revoked, leaves the space's earlier
// capture in place.
func (u *Forge) captureShipProofs(ctx context.Context, space did.DID) {
	store, ok := reqscope.BorrowableProofStore(ctx)
	if !ok {
		return
	}
	u.shipProofs.Set(space.String(), store, gocache.DefaultExpiration)
}

// CaptureShipAuthority records the request's proof store as space's ship
// authority (Uploader), in commitProofs, if background work may borrow it
// (reqscope.BorrowableProofStore), as captureShipProofs does. A ctx without
// one, such as a background commit's, leaves the capture as it was, and so
// does a store that can't ship, so a key with no chain for the ship's command never
// displaces one that has it.
func (u *Forge) CaptureShipAuthority(ctx context.Context, space did.DID) {
	if store, ok := reqscope.BorrowableProofStore(ctx); ok && u.canShip(ctx, store, space) {
		u.commitProofs.Set(space.String(), store, gocache.DefaultExpiration)
	}
}

// canShip reports whether store holds a chain authorizing the agent to
// invoke the ship's command (shipCommand) on space: the question the ship's
// own invocation asks.
func (u *Forge) canShip(ctx context.Context, store ucanlib.ProofStore, space did.DID) bool {
	proofs, _, err := store.ProofChain(ctx, u.client.Issuer().DID(), u.shipCommand(), space)
	return err == nil && len(proofs) > 0
}

// shipCommand is the command a catalog ship invokes: /stripe/add when
// segments are stored as copies, /blob/add otherwise.
func (u *Forge) shipCommand() ucan.Command {
	if u.catalogStripes {
		return stripecmds.Add.Command
	}
	return blobcmds.Add.Command
}

// ErrNoShipAuthority refuses a catalog ship that has no authority to send
// with: no captured proof store holds an unexpired, unrevoked chain for the ship's command
// for the space. Retrying cannot help. The space's next write captures fresh
// authority, and its seal queues a ship of every segment left unshipped.
var ErrNoShipAuthority = errors.New("uploader: no ship authority for the space")

// catalogShipStore resolves the proof store a catalog ship to space signs
// with: the request-scoped store if this runs in-request, else the store of
// the space's most recent commit if it still holds a chain for the ship's command for the
// space, else shipProofStore's. A captured chain can lapse before the ship
// (an expired or revoked delegation) while the upload's still ships.
func (u *Forge) catalogShipStore(ctx context.Context, space did.DID) (ucanlib.ProofStore, bool) {
	if store, ok := reqscope.ProofStore(ctx); ok {
		return store, true
	}
	if v, ok := u.commitProofs.Get(space.String()); ok {
		if store := v.(ucanlib.ProofStore); u.canShip(ctx, store, space) {
			return store, true
		}
	}
	return u.shipProofStore(ctx, space)
}

// shipProofStore resolves the proof store authorizing a ship to space: the
// request-scoped store if this runs in-request, else the most recent
// captured store for the space. ok=false means neither exists.
func (u *Forge) shipProofStore(ctx context.Context, space did.DID) (ucanlib.ProofStore, bool) {
	if store, ok := reqscope.ProofStore(ctx); ok {
		return store, true
	}
	if v, ok := u.shipProofs.Get(space.String()); ok {
		return v.(ucanlib.ProofStore), true
	}
	return nil, false
}

// authorityFor resolves the proof store authorizing cmd on space, as
// shipProofStore does, and the chain it holds for cmd. A captured store can
// outlive its chains: they expire, or a revocation names one of their hops.
// An invocation sent without a chain goes out proofless, and the service
// refuses it with an error that says nothing about why, so this fails first,
// naming the command and the space.
func (u *Forge) authorityFor(ctx context.Context, space did.DID, cmd ucan.Command) (ucanlib.ProofStore, []ucan.Delegation, error) {
	store, ok := u.shipProofStore(ctx, space)
	if !ok {
		return nil, nil, fmt.Errorf("uploader: no proof store for space %s (no request scope; %s)", space, noCapturedAuthority)
	}
	proofs, err := u.chainFor(ctx, store, space, cmd)
	if err != nil {
		return nil, nil, err
	}
	return store, proofs, nil
}

// errNoChain is chainFor's refusal when the store holds no chain for the
// command.
var errNoChain = errors.New("the proof store holds no unexpired, unrevoked chain for it")

// chainFor returns the chain store holds authorizing the agent to cmd on
// space, and fails with errNoChain when it holds none.
func (u *Forge) chainFor(ctx context.Context, store ucanlib.ProofStore, space did.DID, cmd ucan.Command) ([]ucan.Delegation, error) {
	proofs, _, err := store.ProofChain(ctx, u.client.Issuer().DID(), cmd, space)
	if err != nil {
		return nil, fmt.Errorf("uploader: building %s proof chain: %w", cmd, err)
	}
	if len(proofs) == 0 {
		return nil, fmt.Errorf("uploader: no %s authority for space %s: %w", cmd, space, errNoChain)
	}
	return proofs, nil
}

// CatalogStripes implements CatalogStriper: with catalogStripes set, the
// stripes of CatalogCopies copies of the CAR and of the index blob
// SubmitShard builds from shard.
func (u *Forge) CatalogStripes(shard CARShard) (car, index cid.Cid, ok bool, err error) {
	if !u.catalogStripes {
		return cid.Undef, cid.Undef, false, nil
	}
	indexBytes, indexDigest, err := shardIndexBlob(shard)
	if err != nil {
		return cid.Undef, cid.Undef, false, fmt.Errorf("uploader: build shard index: %w", err)
	}
	if car, err = CatalogStripe(shard.SHA256, shard.Size); err != nil {
		return cid.Undef, cid.Undef, false, err
	}
	if index, err = CatalogStripe(indexDigest, int64(len(indexBytes))); err != nil {
		return cid.Undef, cid.Undef, false, err
	}
	return car, index, true, nil
}

func (u *Forge) SubmitShard(ctx context.Context, plane blockstore.Plane, space did.DID, shard CARShard) (BlobLocation, multihash.Multihash, error) {
	if shard.Size <= 0 || len(shard.Positions) == 0 {
		return BlobLocation{}, nil, nil
	}

	// The ship runs async (no request), so its authority is a store captured
	// from a recent in-request write to this space. None that can ship is
	// ErrNoShipAuthority.
	store, ok := u.catalogShipStore(ctx, space)
	if !ok {
		return BlobLocation{}, nil, fmt.Errorf("%w %s (no captured proof store holds a %s chain)", ErrNoShipAuthority, space, u.shipCommand())
	}
	// The request's own store and shipProofStore's capture aren't probed
	// above, and a captured store can outlive its chains (see authorityFor):
	// whichever was chosen, fail here, naming the space, rather than ship
	// proofless.
	if _, err := u.chainFor(ctx, store, space, u.shipCommand()); err != nil {
		if errors.Is(err, errNoChain) {
			return BlobLocation{}, nil, fmt.Errorf("%w %s: %w", ErrNoShipAuthority, space, err)
		}
		return BlobLocation{}, nil, err
	}

	// The index blob's bytes and digest are deterministic from the shard, so
	// build them up front: the digest is returned even when the publication
	// below fails partway (its blob/add may have registered before the
	// failure), keeping the caller's record of space registrations complete.
	indexBytes, indexDigest, err := shardIndexBlob(shard)
	if err != nil {
		return BlobLocation{}, nil, fmt.Errorf("uploader: build %s shard index: %w", plane, err)
	}

	// 1. Store the shard CAR via sprue, streaming from disk.
	f, err := os.Open(shard.Path)
	if err != nil {
		return BlobLocation{}, nil, fmt.Errorf("uploader: open %s car %s: %w", plane, shard.Path, err)
	}
	defer f.Close()
	var carLoc BlobLocation
	if u.catalogStripes {
		carLoc, err = u.storeCopies(ctx, space, f, shard.SHA256, shard.Size, store)
	} else {
		var added forgeclient.AddedBlob
		added, err = u.client.BlobAdd(ctx, space, f,
			forgeclient.WithPrecomputedDigest(shard.SHA256, uint64(shard.Size)),
			forgeclient.WithPutClient(u.putClient),
			forgeclient.WithProofStore(store),
		)
		if err == nil {
			carLoc, err = locationFromAdded(added)
		}
	}
	if err != nil {
		return BlobLocation{}, nil, fmt.Errorf("uploader: ship %s car: %w", plane, err)
	}

	// 2-4. Publish the shard's sharded-dag-index to the indexing service.
	// Best-effort: the CAR is already durable on piri and the flush path
	// records block locations locally (blob_locations + shard_inclusions),
	// so ingot's own reads never depend on the network index. Failing the
	// ship here would wedge retention behind indexer availability instead —
	// log loudly and move on. (TODO: queue failed publications for retry so
	// the network index converges.)
	if err := u.publishShardIndex(ctx, space, indexBytes, indexDigest, store); err != nil {
		u.logger.Warn("uploader: index publication failed; segment ships anyway (local inclusions cover reads, network index will lag)",
			zap.Stringer("plane", plane),
			zap.Stringer("space", space),
			zap.Error(err),
		)
	}
	return carLoc, indexDigest, nil
}

// storeCopies stores size bytes of content, whose digest is digest, as a
// stripe of CatalogCopies copies, and returns where the first copy is, with
// every copy's location in Copies.
func (u *Forge) storeCopies(ctx context.Context, space did.DID, content io.ReaderAt, digest multihash.Multihash, size int64, store ucanlib.ProofStore) (BlobLocation, error) {
	accepted, err := u.client.StoreCopies(ctx, space, content, digest, uint64(size), CatalogCopies,
		forgeclient.WithPutClient(u.putClient),
		forgeclient.WithProofStore(store),
	)
	if err != nil {
		return BlobLocation{}, err
	}
	copies := make([]BlobLocation, len(accepted.Locations))
	for i, inv := range accepted.Locations {
		if copies[i], err = locationFromAdded(forgeclient.AddedBlob{Digest: digest, Size: uint64(size), Location: inv}); err != nil {
			return BlobLocation{}, err
		}
	}
	loc := copies[0]
	loc.Stripe, loc.Copies = accepted.Stripe.Hash(), copies
	return loc, nil
}

// shardIndexBlob builds the 1-shard sharded-dag-index blob for shard (inner
// block digest → byte range, keyed off the CAR multihash) and returns its
// archived bytes + digest.
func shardIndexBlob(shard CARShard) ([]byte, multihash.Multihash, error) {
	view := blobindex.NewShardedDagIndex(1)
	for c, loc := range shard.Positions {
		view.SetSlice(shard.SHA256, c.Hash(), blobindex.Range{
			Start: int64(loc.Offset),
			End:   int64(loc.Offset + loc.Length - 1),
		})
	}
	var indexBuf bytes.Buffer
	if err := view.Archive(&indexBuf); err != nil {
		return nil, nil, fmt.Errorf("archive index: %w", err)
	}
	indexBytes := indexBuf.Bytes()
	indexDigest, err := multihash.Sum(indexBytes, multihash.SHA2_256, -1)
	if err != nil {
		return nil, nil, fmt.Errorf("hash index: %w", err)
	}
	return indexBytes, indexDigest, nil
}

// publishShardIndex stores the shard's sharded-dag-index blob, through
// /blob/add or as copies as the CAR was, and /index/adds its CID via sprue
// (which re-publishes to the indexing service). All invocations carry the
// ship authority — without it they are issued proofless and sprue rejects
// them.
func (u *Forge) publishShardIndex(ctx context.Context, space did.DID, indexBytes []byte, indexDigest multihash.Multihash, store ucanlib.ProofStore) error {
	var err error
	if u.catalogStripes {
		_, err = u.storeCopies(ctx, space, bytes.NewReader(indexBytes), indexDigest, int64(len(indexBytes)), store)
	} else {
		_, err = u.client.BlobAdd(ctx, space, bytes.NewReader(indexBytes),
			forgeclient.WithPrecomputedDigest(indexDigest, uint64(len(indexBytes))),
			forgeclient.WithPutClient(u.putClient),
			forgeclient.WithProofStore(store),
		)
	}
	if err != nil {
		return fmt.Errorf("ship index blob: %w", err)
	}

	indexCID := cid.NewCidV1(uint64(multicodec.Car), indexDigest)
	if err := u.client.IndexAdd(ctx, space, indexCID,
		forgeclient.WithProofStore(store),
	); err != nil {
		return fmt.Errorf("publish index: %w", err)
	}
	return nil
}

var _ Uploader = (*Forge)(nil)
var _ CatalogStriper = (*Forge)(nil)
