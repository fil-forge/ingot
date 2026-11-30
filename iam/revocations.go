package iam

import (
	"slices"
	"sync"
	"time"

	"github.com/fil-forge/ucantone/did"
	"github.com/ipfs/go-cid"
	gocache "github.com/patrickmn/go-cache"
)

// revocations is the record of revoked delegations [KeyProofs] shares across
// every key's store: each revoked delegation's CID, with the DIDs that issued
// its revocations. A revocation applies to a chain only when its issuer
// issued the revoked delegation or one above it in that chain, as the UCAN
// revocation specification has a verifier check. [did.Undef] stands for an
// issuer the revocation service did not name, and applies to every chain.
//
// Each entry lasts revokedTTL past its last recording or renewal. Every write
// holds mu, so a renewal can't overwrite a revoker recorded since it read the
// entry. Readers take no lock: a stored list is never modified, only
// replaced.
type revocations struct {
	mu     sync.Mutex
	byLink *gocache.Cache // revoked delegation CID string → []did.DID
}

func newRevocations() *revocations {
	return &revocations{byLink: gocache.New(gocache.NoExpiration, cacheJanitorInterval)}
}

// record notes that revoker revoked the delegation with CID link.
func (r *revocations) record(link cid.Cid, revoker did.DID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	revokers := r.revokers(link.String())
	if !slices.Contains(revokers, revoker) {
		revokers = append(slices.Clip(revokers), revoker)
	}
	r.byLink.Set(link.String(), revokers, revokedTTL)
}

// revokers returns the issuers of the revocations recorded for the delegation
// with CID link, or nil if none is recorded. The slice is shared: a caller
// must not modify it.
func (r *revocations) revokers(link string) []did.DID {
	v, ok := r.byLink.Get(link)
	if !ok {
		return nil
	}
	revokers, _ := v.([]did.DID)
	return revokers
}

// renew extends the entry for link to revokedTTL from now once it has used
// up half its life, so a sighting is not always a write. It keeps whatever
// revokers the entry holds when it writes.
func (r *revocations) renew(link string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	v, exp, ok := r.byLink.GetWithExpiration(link)
	if ok && time.Until(exp) < revokedTTL/2 {
		r.byLink.Set(link, v, revokedTTL)
	}
}

// anyApplies reports whether one of revokers is an unnamed issuer or one that
// issued reports true for.
func anyApplies(revokers []did.DID, issued func(did.DID) bool) bool {
	return slices.ContainsFunc(revokers, func(r did.DID) bool { return !r.Defined() || issued(r) })
}
