package iam_test

import (
	"context"
	"sync"
	"testing"
	"time"

	contentcmds "github.com/fil-forge/libforge/commands/content"
	"github.com/fil-forge/ucantone/did"
	"github.com/fil-forge/ucantone/multikey/ed25519"
	"github.com/fil-forge/ucantone/ucan"
	"github.com/fil-forge/ucantone/ucan/delegation"
	"github.com/stretchr/testify/require"

	"github.com/fil-forge/ingot/iam"
)

// grant mints one no-expiry /content/retrieve delegation iss→aud over iss.
func grant(t *testing.T) (ucan.Delegation, ucan.Issuer) {
	t.Helper()
	iss, err := ed25519.GenerateIssuer()
	require.NoError(t, err)
	aud, err := ed25519.GenerateIssuer()
	require.NoError(t, err)
	dlg, err := contentcmds.Retrieve.Delegate(iss, aud.DID(), iss.DID(), delegation.WithNoExpiration())
	require.NoError(t, err)
	return dlg, iss
}

func TestKeyProofsIsolation(t *testing.T) {
	ctx := context.Background()
	kp := iam.NewKeyProofs()

	keyA, err := ed25519.GenerateIssuer()
	require.NoError(t, err)
	keyB, err := ed25519.GenerateIssuer()
	require.NoError(t, err)

	// A root→leaf delegation deposited only under keyA.
	root, rootIss := grant(t)
	kp.Deposit(keyA.DID(), root)

	// keyA's store resolves it; keyB's store does not see it at all.
	chainA, _, err := kp.For(keyA.DID()).ProofChain(ctx, root.Audience(), root.Command(), rootIss.DID())
	require.NoError(t, err)
	require.Len(t, chainA, 1, "keyA sees its own delegation")

	chainB, _, err := kp.For(keyB.DID()).ProofChain(ctx, root.Audience(), root.Command(), rootIss.DID())
	require.NoError(t, err)
	require.Empty(t, chainB, "keyB must not see keyA's delegation")
}

func TestKeyProofsForIsStable(t *testing.T) {
	kp := iam.NewKeyProofs()
	key, err := ed25519.GenerateIssuer()
	require.NoError(t, err)

	a := kp.For(key.DID())
	b := kp.For(key.DID())
	require.Same(t, a, b, "For returns the same store for a key within the idle window")

	// A deposit is visible through a subsequently-fetched store (same instance).
	dlg, iss := grant(t)
	kp.Deposit(key.DID(), dlg)
	chain, _, err := kp.For(key.DID()).ProofChain(context.Background(), dlg.Audience(), dlg.Command(), iss.DID())
	require.NoError(t, err)
	require.Len(t, chain, 1)
}

func TestKeyProofsStoreRefusesRevoked(t *testing.T) {
	kp := iam.NewKeyProofs()
	key, err := ed25519.GenerateIssuer()
	require.NoError(t, err)
	store := kp.For(key.DID())

	// A delegation no store holds: the revocation still has to be remembered.
	dlg, _ := grant(t)
	require.Empty(t, kp.InvalidateHolders(dlg.Link(), dlg.Issuer()))

	other, _ := grant(t)
	require.False(t, store.Add(other, dlg), "any revoked delegation in the batch refuses the add")
	require.False(t, store.Contains(other.Link()), "a refused add adds nothing")
	require.True(t, store.Add(other))
	require.True(t, store.Contains(other.Link()))
}

// TestInvalidatedStoreSkipsRevoked: a holder of the store a revocation drops
// (an in-flight request, the uploader's ship authority) gets no chain through
// the revoked delegation, but its chains over other subjects still assemble;
// the key's next store starts empty. The chains run space → mid → agent and
// the revocation names a root, not a leaf, as a per-bucket revocation does.
func TestInvalidatedStoreSkipsRevoked(t *testing.T) {
	ctx := context.Background()
	kp := iam.NewKeyProofs()
	key, err := ed25519.GenerateIssuer()
	require.NoError(t, err)
	mid, err := ed25519.GenerateIssuer()
	require.NoError(t, err)
	agent, err := ed25519.GenerateIssuer()
	require.NoError(t, err)
	spaceA, err := ed25519.GenerateIssuer()
	require.NoError(t, err)
	spaceB, err := ed25519.GenerateIssuer()
	require.NoError(t, err)
	var roots []ucan.Delegation
	for _, space := range []ucan.Issuer{spaceA, spaceB} {
		root, err := contentcmds.Retrieve.Delegate(space, mid.DID(), space.DID(), delegation.WithNoExpiration())
		require.NoError(t, err)
		leaf, err := contentcmds.Retrieve.Delegate(mid, agent.DID(), space.DID(), delegation.WithNoExpiration())
		require.NoError(t, err)
		kp.Deposit(key.DID(), root, leaf)
		roots = append(roots, root)
	}
	held := kp.For(key.DID())

	require.Len(t, kp.InvalidateHolders(roots[1].Link(), spaceB.DID()), 1)
	chain, _, err := held.ProofChain(ctx, agent.DID(), contentcmds.Retrieve.Command, spaceB.DID())
	require.NoError(t, err)
	require.Empty(t, chain, "a chain used the revoked delegation")
	chain, _, err = held.ProofChain(ctx, agent.DID(), contentcmds.Retrieve.Command, spaceA.DID())
	require.NoError(t, err)
	require.Len(t, chain, 2, "a revocation over one subject cut the chain over another")
	require.False(t, kp.For(key.DID()).Contains(roots[0].Link()))
}

// TestRequestScopedStoreKeepsRevoked: a request authorized from a response
// that arrived after the revocation of its grants still needs that
// response's delegations for its onward retrieval, so a store built outside
// KeyProofs adds them.
func TestRequestScopedStoreKeepsRevoked(t *testing.T) {
	kp := iam.NewKeyProofs()
	dlg, _ := grant(t)
	kp.InvalidateHolders(dlg.Link(), dlg.Issuer())

	scoped := iam.NewDelegationCache(nil)
	require.True(t, scoped.Add(dlg))
	require.True(t, scoped.Contains(dlg.Link()))
}

// TestKeyProofsDepositRacesRevocation races a deposit against the revocation
// of the delegation it carries: whichever lands first, the key's store must
// not end up holding the revoked delegation.
func TestKeyProofsDepositRacesRevocation(t *testing.T) {
	for range 200 {
		kp := iam.NewKeyProofs()
		key, err := ed25519.GenerateIssuer()
		require.NoError(t, err)
		store := kp.For(key.DID())
		dlg, _ := grant(t)

		var wg sync.WaitGroup
		wg.Go(func() { store.Add(dlg) })
		wg.Go(func() { kp.InvalidateHolders(dlg.Link(), dlg.Issuer()) })
		wg.Wait()

		require.False(t, kp.For(key.DID()).Contains(dlg.Link()))
	}
}

// issuers generates n fresh issuers.
func issuers(t *testing.T, n int) []ucan.Issuer {
	t.Helper()
	out := make([]ucan.Issuer, n)
	for i := range out {
		iss, err := ed25519.GenerateIssuer()
		require.NoError(t, err)
		out[i] = iss
	}
	return out
}

// TestRevocationFromOutsideTheChainChangesNothing: anyone can publish a
// revocation, here backed by a root the authority issued over their own
// subject, but it applies only to chains in which the authority issued a
// delegation. The key's real chain runs space → ann → agent, with ann's
// delegation to the agent carrying no subject; eve is in none of it.
func TestRevocationFromOutsideTheChainChangesNothing(t *testing.T) {
	ctx := context.Background()
	kp := iam.NewKeyProofs()
	p := issuers(t, 4)
	key, space, ann, eve := p[0], p[1], p[2], p[3]
	agent := issuers(t, 1)[0]
	root, err := contentcmds.Retrieve.Delegate(space, ann.DID(), space.DID(), delegation.WithNoExpiration())
	require.NoError(t, err)
	powerline, err := contentcmds.Retrieve.Delegate(ann, agent.DID(), did.Undef, delegation.WithNoExpiration())
	require.NoError(t, err)
	kp.Deposit(key.DID(), root, powerline)
	held := kp.For(key.DID())

	require.Empty(t, kp.InvalidateHolders(powerline.Link(), eve.DID()), "a store with nothing from eve is kept")
	chain, _, err := held.ProofChain(ctx, agent.DID(), contentcmds.Retrieve.Command, space.DID())
	require.NoError(t, err)
	require.Len(t, chain, 2, "eve's revocation cut a chain she is not in")

	// A fresh response carrying the delegation is cached as usual.
	other := issuers(t, 1)[0]
	require.True(t, kp.For(other.DID()).Add(root, powerline))

	// Its issuer's revocation still applies.
	require.Len(t, kp.InvalidateHolders(powerline.Link(), ann.DID()), 2)
	chain, _, err = held.ProofChain(ctx, agent.DID(), contentcmds.Retrieve.Command, space.DID())
	require.NoError(t, err)
	require.Empty(t, chain)
	require.False(t, kp.For(other.DID()).Add(root, powerline), "the issuer's revocation refuses the batch")
}

// TestRevocationAppliesOnlyUnderTheRevoker: a delegation with no subject sits
// in a chain under each subject its issuer holds. A revocation from one
// subject's root applies to the chain under that subject and leaves the
// chain under the other one usable.
func TestRevocationAppliesOnlyUnderTheRevoker(t *testing.T) {
	ctx := context.Background()
	kp := iam.NewKeyProofs()
	p := issuers(t, 5)
	key, alice, tom, ann, agent := p[0], p[1], p[2], p[3], p[4]
	fromAlice, err := contentcmds.Retrieve.Delegate(alice, ann.DID(), alice.DID(), delegation.WithNoExpiration())
	require.NoError(t, err)
	fromTom, err := contentcmds.Retrieve.Delegate(tom, ann.DID(), tom.DID(), delegation.WithNoExpiration())
	require.NoError(t, err)
	powerline, err := contentcmds.Retrieve.Delegate(ann, agent.DID(), did.Undef, delegation.WithNoExpiration())
	require.NoError(t, err)
	kp.Deposit(key.DID(), fromAlice, fromTom, powerline)
	held := kp.For(key.DID())

	require.Len(t, kp.InvalidateHolders(powerline.Link(), alice.DID()), 1, "the store holds alice's delegation")
	chain, _, err := held.ProofChain(ctx, agent.DID(), contentcmds.Retrieve.Command, alice.DID())
	require.NoError(t, err)
	require.Empty(t, chain, "alice's revocation must apply under alice")
	chain, _, err = held.ProofChain(ctx, agent.DID(), contentcmds.Retrieve.Command, tom.DID())
	require.NoError(t, err)
	require.Len(t, chain, 2, "alice's revocation cut the chain under tom")
}

// TestProofChainBacktracksPastARevokedChain: whether a revocation applies
// depends on the whole chain, so a chain found first and refused gives way
// to another through the same revoked delegation. Two delegations reach ann
// over the space: one directly from the space, one through rex. Rex's
// lasts longer, so it is tried first; rex revoked ann's delegation, so the
// chain through rex is refused and the direct one is returned.
func TestProofChainBacktracksPastARevokedChain(t *testing.T) {
	ctx := context.Background()
	kp := iam.NewKeyProofs()
	p := issuers(t, 5)
	key, space, rex, ann, agent := p[0], p[1], p[2], p[3], p[4]
	hour := ucan.UnixTimestamp(time.Now().Add(time.Hour).Unix())
	toRex, err := contentcmds.Retrieve.Delegate(space, rex.DID(), space.DID(), delegation.WithNoExpiration())
	require.NoError(t, err)
	viaRex, err := contentcmds.Retrieve.Delegate(rex, ann.DID(), space.DID(), delegation.WithNoExpiration())
	require.NoError(t, err)
	direct, err := contentcmds.Retrieve.Delegate(space, ann.DID(), space.DID(), delegation.WithExpiration(hour))
	require.NoError(t, err)
	leaf, err := contentcmds.Retrieve.Delegate(ann, agent.DID(), space.DID(), delegation.WithNoExpiration())
	require.NoError(t, err)
	kp.Deposit(key.DID(), toRex, viaRex, direct, leaf)
	held := kp.For(key.DID())

	chain, _, err := held.ProofChain(ctx, agent.DID(), contentcmds.Retrieve.Command, space.DID())
	require.NoError(t, err)
	require.Len(t, chain, 3, "the longer-lived chain through rex comes first")

	kp.InvalidateHolders(leaf.Link(), rex.DID())
	chain, links, err := held.ProofChain(ctx, agent.DID(), contentcmds.Retrieve.Command, space.DID())
	require.NoError(t, err)
	require.Equal(t, []ucan.Delegation{direct, leaf}, chain)
	require.Equal(t, direct.Link(), links[0])
}

// TestRevocationFromBelowDoesNotApply: only the revoked delegation's issuer,
// or an issuer above it in the chain, may revoke it. The agent sits below
// ann's delegation to it, so the agent's revocation of the space's
// delegation to ann leaves the chain to bob usable.
func TestRevocationFromBelowDoesNotApply(t *testing.T) {
	ctx := context.Background()
	kp := iam.NewKeyProofs()
	p := issuers(t, 5)
	key, space, ann, agent, bob := p[0], p[1], p[2], p[3], p[4]
	l1, err := contentcmds.Retrieve.Delegate(space, ann.DID(), space.DID(), delegation.WithNoExpiration())
	require.NoError(t, err)
	l2, err := contentcmds.Retrieve.Delegate(ann, agent.DID(), space.DID(), delegation.WithNoExpiration())
	require.NoError(t, err)
	l3, err := contentcmds.Retrieve.Delegate(agent, bob.DID(), space.DID(), delegation.WithNoExpiration())
	require.NoError(t, err)
	kp.Deposit(key.DID(), l1, l2, l3)
	held := kp.For(key.DID())

	kp.InvalidateHolders(l1.Link(), agent.DID())
	chain, _, err := held.ProofChain(ctx, bob.DID(), contentcmds.Retrieve.Command, space.DID())
	require.NoError(t, err)
	require.Equal(t, []ucan.Delegation{l1, l2, l3}, chain)
}

// TestRevocationWithoutAnIssuerAppliesEverywhere: a revocation whose issuer
// the revocation service didn't name drops every store holding the
// delegation, refuses any batch naming it, and cuts every chain through it.
func TestRevocationWithoutAnIssuerAppliesEverywhere(t *testing.T) {
	ctx := context.Background()
	kp := iam.NewKeyProofs()
	p := issuers(t, 5)
	key, other, space, ann, agent := p[0], p[1], p[2], p[3], p[4]
	root, err := contentcmds.Retrieve.Delegate(space, ann.DID(), space.DID(), delegation.WithNoExpiration())
	require.NoError(t, err)
	leaf, err := contentcmds.Retrieve.Delegate(ann, agent.DID(), space.DID(), delegation.WithNoExpiration())
	require.NoError(t, err)
	kp.Deposit(key.DID(), root, leaf)
	held := kp.For(key.DID())

	require.Len(t, kp.InvalidateHolders(leaf.Link(), did.Undef), 1)
	chain, _, err := held.ProofChain(ctx, agent.DID(), contentcmds.Retrieve.Command, space.DID())
	require.NoError(t, err)
	require.Empty(t, chain)
	require.False(t, kp.For(other.DID()).Add(root, leaf))
}
