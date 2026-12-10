package uploader

import (
	"context"
	"net/url"
	"path/filepath"
	"testing"

	blobcmds "github.com/fil-forge/libforge/commands/blob"
	ucanlib "github.com/fil-forge/libforge/ucan"
	"github.com/fil-forge/ucantone/did"
	"github.com/fil-forge/ucantone/multikey"
	"github.com/fil-forge/ucantone/multikey/ed25519"
	"github.com/fil-forge/ucantone/ucan"
	"github.com/fil-forge/ucantone/ucan/command"
	"github.com/fil-forge/ucantone/ucan/delegation"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"

	"github.com/fil-forge/ingot/blockstore"
	"github.com/fil-forge/ingot/forgeclient"
	"github.com/fil-forge/ingot/iam"
	"github.com/fil-forge/ingot/internal/reqscope"
	"github.com/fil-forge/ingot/tokenstore"
)

// newTestForge builds a Forge with a real (but never-dialed) client; the
// tests here only exercise the in-memory ship-store cache and reqscope
// resolution, so the client's URL is never contacted.
func newTestForge(t *testing.T) *Forge {
	t.Helper()
	agent, err := ed25519.GenerateIssuer()
	require.NoError(t, err)
	svc, err := ed25519.GenerateIssuer()
	require.NoError(t, err)
	u, err := url.Parse("http://127.0.0.1:1")
	require.NoError(t, err)
	c, err := forgeclient.New(agent, svc.DID(), *u)
	require.NoError(t, err)
	fg, err := NewForge(ForgeConfig{Client: c})
	require.NoError(t, err)
	return fg
}

func mustSpace(t *testing.T) did.DID {
	t.Helper()
	iss, err := ed25519.GenerateIssuer()
	require.NoError(t, err)
	return iss.DID()
}

// borrowable returns a context carrying store, marked as the IAM layer marks
// a request's own key store.
func borrowable(store ucanlib.ProofStore) context.Context {
	ctx := context.WithValue(context.Background(), reqscope.ProofStoreKey(), store)
	return context.WithValue(ctx, reqscope.BorrowableKey(), true)
}

// keyStore returns an access key's store in keys holding a two-hop /blob/add
// chain to agent on each of spaces (space → an intermediary → agent), and the
// chains' roots in the same order.
func keyStore(t *testing.T, keys *iam.KeyProofs, agent did.DID, spaces ...multikey.Issuer) (ucanlib.ProofStore, []ucan.Delegation) {
	t.Helper()
	key, err := ed25519.GenerateIssuer()
	require.NoError(t, err)
	mid, err := ed25519.GenerateIssuer()
	require.NoError(t, err)
	var roots []ucan.Delegation
	for _, space := range spaces {
		root, err := blobcmds.Add.Delegate(space, mid.DID(), space.DID(), delegation.WithNoExpiration())
		require.NoError(t, err)
		leaf, err := blobcmds.Add.Delegate(mid, agent, space.DID(), delegation.WithNoExpiration())
		require.NoError(t, err)
		keys.Deposit(key.DID(), root, leaf)
		roots = append(roots, root)
	}
	return keys.For(key.DID()), roots
}

func TestForgeShipProofsCache(t *testing.T) {
	fg := newTestForge(t)
	ctx := context.Background()
	spaceA := mustSpace(t)
	spaceB := mustSpace(t)
	storeA := ucanlib.ProofStore(iam.NewDelegationCache(nil))

	// Absent before any capture.
	_, ok := fg.shipProofStore(ctx, spaceA)
	require.False(t, ok, "expected no ship store before capture")

	// Capture for spaceA; it resolves, but a different space stays absent.
	fg.captureShipProofs(borrowable(storeA), spaceA)
	got, ok := fg.shipProofStore(ctx, spaceA)
	require.True(t, ok)
	require.Same(t, storeA, got)
	_, ok = fg.shipProofStore(ctx, spaceB)
	require.False(t, ok, "spaceB should not resolve from spaceA's capture")

	// A context with no store captures nothing.
	fg.captureShipProofs(context.WithValue(ctx, reqscope.BorrowableKey(), true), spaceB)
	_, ok = fg.shipProofStore(ctx, spaceB)
	require.False(t, ok, "a capture with no store must not populate the cache")
}

// TestForgeShipProofsOnlyBorrowable: a write captures its store only when the
// IAM layer marked it borrowable; one that may not be borrowed leaves the
// space's earlier capture in place.
func TestForgeShipProofsOnlyBorrowable(t *testing.T) {
	fg := newTestForge(t)
	ctx := context.Background()
	space := mustSpace(t)

	scoped := ucanlib.ProofStore(iam.NewDelegationCache(nil))
	fg.captureShipProofs(context.WithValue(ctx, reqscope.ProofStoreKey(), scoped), space)
	_, ok := fg.shipProofStore(ctx, space)
	require.False(t, ok, "captured a store not marked borrowable")

	held := ucanlib.ProofStore(iam.NewDelegationCache(nil))
	fg.captureShipProofs(borrowable(held), space)
	markedNot := context.WithValue(borrowable(scoped), reqscope.BorrowableKey(), false)
	fg.captureShipProofs(markedNot, space)
	got, ok := fg.shipProofStore(ctx, space)
	require.True(t, ok)
	require.Same(t, held, got, "a store marked not borrowable replaced the capture")
}

// TestForgeShipProofsSkipRevoked: after a revocation over one space, the
// store captured from that key builds no chain through the revoked grant,
// while the chain it builds for another space is untouched, so that space's
// ships still go out. The revoked space's ship fails locally, naming the
// missing authority, instead of going out proofless.
func TestForgeShipProofsSkipRevoked(t *testing.T) {
	fg := newTestForge(t)
	ctx := context.Background()
	agent := fg.client.Issuer().DID()
	spaceA, err := ed25519.GenerateIssuer()
	require.NoError(t, err)
	spaceB, err := ed25519.GenerateIssuer()
	require.NoError(t, err)
	keys := iam.NewKeyProofs()
	store, roots := keyStore(t, keys, agent, spaceA, spaceB)
	fg.captureShipProofs(borrowable(store), spaceA.DID())
	fg.captureShipProofs(borrowable(store), spaceB.DID())

	require.Len(t, keys.InvalidateHolders(roots[1].Link(), roots[1].Issuer()), 1)

	_, chain, err := fg.authorityFor(ctx, spaceA.DID(), blobcmds.Add.Command)
	require.NoError(t, err, "a revocation over one space cut another space's ship authority")
	require.Len(t, chain, 2)

	_, _, err = fg.authorityFor(ctx, spaceB.DID(), blobcmds.Add.Command)
	require.ErrorContains(t, err, "no /blob/add authority", "a ship presented a revoked grant")
	shard := CARShard{Size: 1, Positions: map[cid.Cid]blockstore.BlockLoc{cid.Undef: {}}}
	_, _, err = fg.SubmitShard(ctx, blockstore.PlaneCatalog, spaceB.DID(), shard)
	require.ErrorContains(t, err, "no /blob/add authority")
	require.ErrorIs(t, err, ErrNoShipAuthority, "a revoked chain is no ship authority, for good")
}

// TestForgeCommitCaptureSkipsRevoked: a revocation naming the commit
// capture's grant over one space sends that space's ship to the upload
// capture, leaves the capture's other space shipping under it, and stops the
// same key's next commit from capturing it there again. With no upload
// capture to fall back on, the ship reports it has no authority.
func TestForgeCommitCaptureSkipsRevoked(t *testing.T) {
	fg := newTestForge(t)
	ctx := context.Background()
	agent := fg.client.Issuer().DID()
	spaceA, err := ed25519.GenerateIssuer()
	require.NoError(t, err)
	spaceB, err := ed25519.GenerateIssuer()
	require.NoError(t, err)
	keys := iam.NewKeyProofs()
	committed, roots := keyStore(t, keys, agent, spaceA, spaceB)
	uploaded, _ := keyStore(t, keys, agent, spaceB)
	fg.CaptureShipAuthority(borrowable(committed), spaceA.DID())
	fg.CaptureShipAuthority(borrowable(committed), spaceB.DID())
	fg.captureShipProofs(borrowable(uploaded), spaceB.DID())

	require.Len(t, keys.InvalidateHolders(roots[1].Link(), roots[1].Issuer()), 1)

	got, ok := fg.catalogShipStore(ctx, spaceB.DID())
	require.True(t, ok)
	require.Same(t, uploaded, got, "a ship to the revoked space signs with the upload capture")
	got, ok = fg.catalogShipStore(ctx, spaceA.DID())
	require.True(t, ok)
	require.Same(t, committed, got, "a revocation over one space cut the commit capture's other space")

	fg.commitProofs.Delete(spaceB.DID().String())
	fg.CaptureShipAuthority(borrowable(committed), spaceB.DID())
	_, captured := fg.commitProofs.Get(spaceB.DID().String())
	require.False(t, captured, "a commit captured a store whose grant over the space is revoked")

	fg.shipProofs.Delete(spaceB.DID().String())
	shard := CARShard{Size: 1, Positions: map[cid.Cid]blockstore.BlockLoc{cid.Undef: {}}}
	_, _, err = fg.SubmitShard(ctx, blockstore.PlaneCatalog, spaceB.DID(), shard)
	require.ErrorIs(t, err, ErrNoShipAuthority)
}

func TestForgeShipProofsRequestScopeWins(t *testing.T) {
	fg := newTestForge(t)
	space := mustSpace(t)
	captured := ucanlib.ProofStore(iam.NewDelegationCache(nil))
	fg.captureShipProofs(borrowable(captured), space)

	// A request-scoped store on the context takes precedence over the
	// captured fallback (the in-request write path), borrowable or not.
	scoped := ucanlib.ProofStore(tokenstore.NewMemStore())
	ctx := context.WithValue(context.Background(), reqscope.ProofStoreKey(), scoped)

	got, ok := fg.shipProofStore(ctx, space)
	require.True(t, ok)
	require.Same(t, scoped, got)
	require.NotSame(t, captured, got)
}

// chainStore is a ProofStore that answers every lookup with chain: one that
// can authorize, or, with chain empty, one that can't.
type chainStore struct{ chain []ucan.Delegation }

func (s *chainStore) ProofChain(context.Context, did.DID, ucan.Command, did.DID) ([]ucan.Delegation, []cid.Cid, error) {
	return s.chain, nil, nil
}

// shippingStore returns a store that holds a chain for any lookup.
func shippingStore(t *testing.T) *chainStore {
	t.Helper()
	issuer, err := ed25519.GenerateIssuer()
	require.NoError(t, err)
	d, err := delegation.Delegate(issuer, mustSpace(t), mustSpace(t), command.MustParse("/blob/add"),
		delegation.WithNoExpiration())
	require.NoError(t, err)
	return &chainStore{chain: []ucan.Delegation{d}}
}

// TestForgeCaptureShipAuthority checks the capture a commit makes: the
// request's store becomes the store a ship to the space signs with, found
// later without a request and ahead of an upload's capture, while the
// release, abort and renewal paths (shipProofStore) keep the upload's, since
// a commit's grant need not cover their commands. A store with no /blob/add
// chain isn't captured, a captured chain that lapses gives way to the
// upload's, and a ctx carrying no store leaves the capture in place.
func TestForgeCaptureShipAuthority(t *testing.T) {
	fg := newTestForge(t)
	ctx := context.Background()
	space := mustSpace(t)
	uploaded := shippingStore(t)
	committed := shippingStore(t)
	withStore := func(store ucanlib.ProofStore) context.Context { return borrowable(store) }

	// With only an upload's capture, the ship falls back to it.
	fg.captureShipProofs(borrowable(uploaded), space)
	got, ok := fg.catalogShipStore(ctx, space)
	require.True(t, ok)
	require.Same(t, uploaded, got)

	fg.CaptureShipAuthority(withStore(committed), space)
	got, ok = fg.catalogShipStore(ctx, space)
	require.True(t, ok)
	require.Same(t, committed, got, "the ship signs with the latest commit's store")
	got, ok = fg.shipProofStore(ctx, space)
	require.True(t, ok)
	require.Same(t, uploaded, got, "a commit's store must not replace the upload's for release, abort and renewal")

	fg.CaptureShipAuthority(ctx, space)
	got, ok = fg.catalogShipStore(ctx, space)
	require.True(t, ok)
	require.Same(t, committed, got, "a ctx without a store must not replace the capture")

	// A store the IAM layer didn't mark borrowable, such as the one-off store
	// of a response carrying a revoked delegation, isn't captured either.
	fg.CaptureShipAuthority(context.WithValue(ctx, reqscope.ProofStoreKey(), ucanlib.ProofStore(shippingStore(t))), space)
	got, ok = fg.catalogShipStore(ctx, space)
	require.True(t, ok)
	require.Same(t, committed, got, "a store that may not be borrowed must not replace the capture")

	// A commit by a key that can't ship leaves the capture alone.
	fg.CaptureShipAuthority(withStore(&chainStore{}), space)
	got, ok = fg.catalogShipStore(ctx, space)
	require.True(t, ok)
	require.Same(t, committed, got, "a store with no chain must not displace one that has it")

	// A captured chain that lapses gives way to the upload's.
	committed.chain = nil
	got, ok = fg.catalogShipStore(ctx, space)
	require.True(t, ok)
	require.Same(t, uploaded, got, "a commit store whose chain lapsed must not be shipped with")

	// A commit's capture alone is enough to ship.
	other := mustSpace(t)
	fg.CaptureShipAuthority(withStore(shippingStore(t)), other)
	_, ok = fg.catalogShipStore(ctx, other)
	require.True(t, ok)
	_, ok = fg.shipProofStore(ctx, other)
	require.False(t, ok, "a commit's capture must not serve release, abort or renewal")
}

// TestForgeShipProbeAsksForBlobAdd checks the probe against real chains: a
// store is captured for the ship only when it holds a /blob/add delegation
// from the space to the agent, the chain the ship's own invocation needs.
func TestForgeShipProbeAsksForBlobAdd(t *testing.T) {
	fg := newTestForge(t)
	ctx := context.Background()
	agent := fg.client.Issuer().DID()
	storeWith := func(t *testing.T, aud did.DID, cmd string) (did.DID, ucanlib.ProofStore) {
		t.Helper()
		space, err := ed25519.GenerateIssuer()
		require.NoError(t, err)
		d, err := delegation.Delegate(space, aud, space.DID(), command.MustParse(cmd), delegation.WithNoExpiration())
		require.NoError(t, err)
		store := tokenstore.NewMemStore()
		require.NoError(t, store.AddDelegations(ctx, d))
		return space.DID(), store
	}
	captured := func(space did.DID, store ucanlib.ProofStore) bool {
		fg.CaptureShipAuthority(borrowable(store), space)
		_, ok := fg.catalogShipStore(ctx, space)
		return ok
	}

	require.True(t, captured(storeWith(t, agent, "/blob/add")), "a /blob/add grant to the agent ships")
	require.True(t, captured(storeWith(t, agent, "/blob")), "a /blob grant covers /blob/add")
	require.False(t, captured(storeWith(t, agent, "/blob/remove")), "a /blob/remove grant doesn't")
	require.False(t, captured(storeWith(t, mustSpace(t), "/blob/add")), "a grant to another audience doesn't")
}

// TestSubmitShardShipsUnderCommitCapture checks SubmitShard resolves its
// authority through catalogShipStore: a space with only a commit's capture
// gets past the authority check (to the missing CAR this shard names), and
// one whose only capture holds no chain does not.
func TestSubmitShardShipsUnderCommitCapture(t *testing.T) {
	fg := newTestForge(t)
	ctx := context.Background()
	mh, err := multihash.Sum([]byte("car"), multihash.SHA2_256, -1)
	require.NoError(t, err)
	shard := CARShard{
		Path:      filepath.Join(t.TempDir(), "missing.car"),
		Size:      1,
		SHA256:    mh,
		Positions: map[cid.Cid]blockstore.BlockLoc{cid.NewCidV1(cid.Raw, mh): {Offset: 0, Length: 1}},
	}

	space := mustSpace(t)
	fg.CaptureShipAuthority(borrowable(shippingStore(t)), space)
	_, _, err = fg.SubmitShard(ctx, blockstore.PlaneCatalog, space, shard)
	require.ErrorContains(t, err, "missing.car", "a commit's capture should have authorized the ship")

	chainless := mustSpace(t)
	fg.CaptureShipAuthority(borrowable(&chainStore{}), chainless)
	_, _, err = fg.SubmitShard(ctx, blockstore.PlaneCatalog, chainless, shard)
	require.ErrorIs(t, err, ErrNoShipAuthority)
}

// TestACodingForgeShipsUnderAStripeAddChainAndNotABlobAddOne checks the probe
// of a Forge that stores catalog shards as copies: the ship's invocation is
// /stripe/add, so a store is captured for it only when it holds that chain.
func TestACodingForgeShipsUnderAStripeAddChainAndNotABlobAddOne(t *testing.T) {
	fg := newTestForge(t)
	fg.catalogStripes = true
	ctx := context.Background()
	agent := fg.client.Issuer().DID()
	captured := func(cmd string) bool {
		space, err := ed25519.GenerateIssuer()
		require.NoError(t, err)
		d, err := delegation.Delegate(space, agent, space.DID(), command.MustParse(cmd), delegation.WithNoExpiration())
		require.NoError(t, err)
		store := tokenstore.NewMemStore()
		require.NoError(t, store.AddDelegations(ctx, d))
		fg.CaptureShipAuthority(borrowable(store), space.DID())
		_, ok := fg.catalogShipStore(ctx, space.DID())
		return ok
	}

	require.Equal(t, map[string]bool{"/stripe/add": true, "/blob/add": false},
		map[string]bool{"/stripe/add": captured("/stripe/add"), "/blob/add": captured("/blob/add")})
}

func TestCatalogStripesNamesNoStripesForAForgeThatStoresShardsAsBlobs(t *testing.T) {
	fg := newTestForge(t)
	mh, err := multihash.Sum([]byte("any car"), multihash.SHA2_256, -1)
	require.NoError(t, err)
	shard := CARShard{
		Size:      1,
		SHA256:    mh,
		Positions: map[cid.Cid]blockstore.BlockLoc{cid.NewCidV1(cid.Raw, mh): {Offset: 0, Length: 1}},
	}

	car, index, ok, err := fg.CatalogStripes(shard)

	require.NoError(t, err)
	require.Equal(t, []any{cid.Undef, cid.Undef, false}, []any{car, index, ok})
}

// keyAndTenantCapture captures, as space's ship authority, an access key's
// store holding the key's /blob/add chain to the agent (root → tenant → key →
// agent) and, when withTenantAdd is set, the /blob/add the tenant issues the
// agent beside it, expiring a second before the key's, as Hilt issues it.
type keyAndTenantCapture struct {
	keys       *iam.KeyProofs
	store      ucanlib.ProofStore
	space      did.DID
	tenant     did.DID
	root       ucan.Delegation
	keyGrant   ucan.Delegation
	keyLeaf    ucan.Delegation
	tenantShip ucan.Delegation
}

func captureKeyAndTenant(t *testing.T, fg *Forge, withTenantAdd bool) keyAndTenantCapture {
	t.Helper()
	agent := fg.client.Issuer().DID()
	var space, tenant, key multikey.Issuer
	for _, iss := range []*multikey.Issuer{&space, &tenant, &key} {
		var err error
		*iss, err = ed25519.GenerateIssuer()
		require.NoError(t, err)
	}
	exp := ucan.Now() + 3600
	root, err := delegation.Delegate(space, tenant.DID(), space.DID(), command.Top(), delegation.WithNoExpiration())
	require.NoError(t, err)
	keyGrant, err := blobcmds.Add.Delegate(tenant, key.DID(), space.DID(), delegation.WithNoExpiration())
	require.NoError(t, err)
	keyLeaf, err := blobcmds.Add.Delegate(key, agent, space.DID(), delegation.WithExpiration(exp))
	require.NoError(t, err)
	tenantShip, err := blobcmds.Add.Delegate(tenant, agent, space.DID(), delegation.WithExpiration(exp-1))
	require.NoError(t, err)

	keys := iam.NewKeyProofs()
	keys.Deposit(key.DID(), root, keyGrant, keyLeaf)
	if withTenantAdd {
		keys.Deposit(key.DID(), tenantShip)
	}
	store := keys.For(key.DID())
	fg.CaptureShipAuthority(borrowable(store), space.DID())
	return keyAndTenantCapture{keys, store, space.DID(), tenant.DID(), root, keyGrant, keyLeaf, tenantShip}
}

// missingCARShard is a catalog shard whose CAR file does not exist, so a ship
// that gets past its authority check fails reading it, naming the file.
func missingCARShard(t *testing.T) CARShard {
	t.Helper()
	mh, err := multihash.Sum([]byte("car"), multihash.SHA2_256, -1)
	require.NoError(t, err)
	return CARShard{
		Path:      filepath.Join(t.TempDir(), "missing.car"),
		Size:      1,
		SHA256:    mh,
		Positions: map[cid.Cid]blockstore.BlockLoc{cid.NewCidV1(cid.Raw, mh): {Offset: 0, Length: 1}},
	}
}

// Hilt issues the tenant's /blob/add a second short of the key's, so the ship
// signs with the key's chain while it stands.
func TestCatalogShipSignsWithTheKeysChainWhileItStands(t *testing.T) {
	fg := newTestForge(t)
	c := captureKeyAndTenant(t, fg, true)

	chain, err := fg.chainFor(context.Background(), c.store, c.space, blobcmds.Add.Command)
	require.NoError(t, err)
	require.Equal(t, links([]ucan.Delegation{c.root, c.keyGrant, c.keyLeaf}), links(chain))
}

// Hilt revokes the tenant's grants to an access key when the tenant is
// disabled, a bucket policy is written or the key is deleted. A segment
// sealed after that ships under the /blob/add the tenant issued the agent.
func TestCatalogShipsUnderTheTenantsAddAfterTheKeysGrantIsRevoked(t *testing.T) {
	fg := newTestForge(t)
	ctx := context.Background()
	c := captureKeyAndTenant(t, fg, true)
	c.keys.InvalidateHolders(c.keyGrant.Link(), c.tenant)

	chain, err := fg.chainFor(ctx, c.store, c.space, blobcmds.Add.Command)
	require.NoError(t, err)
	require.Equal(t, links([]ucan.Delegation{c.root, c.tenantShip}), links(chain))
	_, _, err = fg.SubmitShard(ctx, blockstore.PlaneCatalog, c.space, missingCARShard(t))
	require.ErrorContains(t, err, "missing.car", "the ship stopped before reading the segment")
}

func TestCatalogShipHasNoAuthorityAfterTheKeysGrantIsRevokedWithoutTheTenantsAdd(t *testing.T) {
	fg := newTestForge(t)
	c := captureKeyAndTenant(t, fg, false)
	c.keys.InvalidateHolders(c.keyGrant.Link(), c.tenant)

	_, _, err := fg.SubmitShard(context.Background(), blockstore.PlaneCatalog, c.space, missingCARShard(t))
	require.ErrorIs(t, err, ErrNoShipAuthority)
}

func links(ds []ucan.Delegation) []cid.Cid {
	out := make([]cid.Cid, len(ds))
	for i, d := range ds {
		out[i] = d.Link()
	}
	return out
}
