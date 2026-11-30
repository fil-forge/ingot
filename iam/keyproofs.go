package iam

import (
	"slices"
	"sync"
	"time"

	"github.com/fil-forge/ucantone/did"
	"github.com/fil-forge/ucantone/ucan"
	"github.com/ipfs/go-cid"
	gocache "github.com/patrickmn/go-cache"
)

// KeyProofs holds one [DelegationCache] per access key, so proof chains are
// isolated by key: a store contains only the delegations Hilt issued for
// that key's requests, and [DelegationCache.ProofChain] therefore cannot
// assemble a chain that crosses into another key's delegations. This is what
// lets the local fast path trust a chain, and what scopes an onward Forge
// retrieval to the access key that made the request.
//
// Per-key caches are held in a TTL cache so an idle key's cache is dropped
// and garbage-collected (go-cache stops its janitor goroutine via a
// finalizer), bounding memory and goroutines to recently-active keys. The
// TTL is refreshed on every access, so an active key is never evicted
// mid-use; a caller already holding a *DelegationCache is unaffected by
// eviction regardless.
//
// It also remembers every delegation CID a revocation named, with the DIDs
// that issued those revocations, for revokedTTL past the last time Hilt
// served it. A revocation applies only to a chain in which one of its issuers
// issued a delegation, as the UCAN revocation specification has a verifier
// check: anyone may publish a revocation, but one from outside a chain
// changes nothing about that chain. Hilt publishes a change's revocations
// after the change commits, and an authorize response built just before the
// change can arrive after them, carrying the grants the change revoked. Each
// key's store refuses a batch naming a delegation revoked by an issuer in
// the store (see [DelegationCache.Add]), and the service then authorizes without caching, so the key returns to
// Hilt until a response built after the change arrives. That response's
// grants carry new CIDs (ucantone gives every delegation a random nonce).
type KeyProofs struct {
	mu      sync.Mutex
	byKey   *gocache.Cache // access-key DID string → *DelegationCache
	revoked *gocache.Cache // revoked delegation CID string → []did.DID, the revocations' issuers
}

// keyProofsIdleTTL is how long a key's cache survives with no access before
// it is evicted (and its janitor reclaimed). Comfortably longer than Hilt's
// delegation lifetimes (≤ next UTC midnight), so an in-use key's store never
// disappears out from under it.
const keyProofsIdleTTL = 24 * time.Hour

// revokedTTL is how long a revoked CID is remembered past its last sighting.
// It matters while a response carrying the revoked grant can still arrive:
// one built just before the change that revoked it, which arrives within
// moments, so 48 hours is a wide margin. Each refusal renews it.
const revokedTTL = 48 * time.Hour

// NewKeyProofs returns an empty per-key proof store registry.
func NewKeyProofs() *KeyProofs {
	return &KeyProofs{
		byKey:   gocache.New(keyProofsIdleTTL, keyProofsIdleTTL),
		revoked: gocache.New(gocache.NoExpiration, cacheJanitorInterval),
	}
}

// For returns key's proof store, creating it on first use. The idle TTL is
// refreshed so the store stays live while the key is active.
func (k *KeyProofs) For(key did.DID) *DelegationCache {
	id := key.String()
	k.mu.Lock()
	defer k.mu.Unlock()
	if v, ok := k.byKey.Get(id); ok {
		dc := v.(*DelegationCache)
		k.byKey.Set(id, dc, gocache.DefaultExpiration) // refresh idle window
		return dc
	}
	dc := NewDelegationCache(k.revoked)
	k.byKey.Set(id, dc, gocache.DefaultExpiration)
	return dc
}

// Deposit adds delegations to key's proof store, unless any has been named
// by a revocation (see [DelegationCache.Add]).
func (k *KeyProofs) Deposit(key did.DID, dlgs ...ucan.Delegation) {
	k.For(key).Add(dlgs...)
}

// ClearAll drops every per-key proof store, keeping the record of
// revoked CIDs, and returns how many live stores it dropped. A caller already
// holding a dropped store, such as an in-flight request or the uploader's
// captured ship authority, can still use it. Unlike after InvalidateHolders,
// its chains can still use a delegation whose revocation was missed, since
// that CID was never recorded; the uploader's captures last until their own
// TTL runs out.
func (k *KeyProofs) ClearAll() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	n := len(k.byKey.Items()) // Items skips expired stores the janitor hasn't swept
	k.byKey.Flush()
	return n
}

// InvalidateHolders records that revoker revoked link, and drops every
// per-key proof store holding both the delegation with that CID and a
// delegation revoker issued, returning the affected access-key DIDs. A store
// that holds no delegation from revoker has no chain the revocation applies
// to. One that does may still have none, if revoker's delegation sits in a
// different chain; dropping it costs the key one trip to Hilt, and the chains
// themselves are checked exactly (see [DelegationCache.ProofChain]). Dropping the whole store rather than the one entry is
// deliberate: the store also holds the key's action sets, and a revocation
// marks a change to what the key may do (a deleted key, or a bucket policy
// rewrite that rotates the bucket's delegations), so neither its chains nor
// its sets are worth trusting on the fast path — the key's next request falls
// through to Hilt, which re-authorizes (or, for a deleted key, refuses). A
// caller already holding the dropped
// *DelegationCache (an in-flight request, or the uploader's ship authority)
// can still use it, but no chain it assembles uses the revoked delegation,
// so its chains over other subjects stay usable; the next For(key) starts a
// fresh empty store. A link no store holds is still recorded: the
// revocation may precede the response that would have cached it.
func (k *KeyProofs) InvalidateHolders(link cid.Cid, revoker did.DID) []did.DID {
	k.mu.Lock()
	defer k.mu.Unlock()
	// The stores read the list without a lock, so an update replaces it
	// rather than appending in place.
	revokers := revokersOf(k.revoked, link.String())
	if !slices.Contains(revokers, revoker) {
		revokers = append(slices.Clip(revokers), revoker)
	}
	k.revoked.Set(link.String(), revokers, revokedTTL)
	var affected []did.DID
	// Items() already skips expired entries; expired stores are gone anyway.
	for id, item := range k.byKey.Items() {
		dc, ok := item.Object.(*DelegationCache)
		if !ok || !dc.Contains(link) || !dc.HoldsIssuedBy(revoker) {
			continue
		}
		key, err := did.Parse(id)
		if err != nil {
			continue // unreachable: keys are For(did).String()
		}
		k.byKey.Delete(id)
		affected = append(affected, key)
	}
	return affected
}

// revokersOf returns the issuers of the revocations recorded for the
// delegation with CID link, or nil if none is recorded. The slice is shared:
// a caller must not modify it.
func revokersOf(revoked *gocache.Cache, link string) []did.DID {
	if revoked == nil {
		return nil
	}
	v, ok := revoked.Get(link)
	if !ok {
		return nil
	}
	revokers, _ := v.([]did.DID)
	return revokers
}
