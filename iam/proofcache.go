package iam

import (
	"cmp"
	"context"
	"errors"
	"iter"
	"slices"
	"sync"
	"time"

	ucanlib "github.com/fil-forge/libforge/ucan"
	"github.com/fil-forge/ucantone/did"
	"github.com/fil-forge/ucantone/ucan"
	"github.com/ipfs/go-cid"
	gocache "github.com/patrickmn/go-cache"
)

// DelegationCache is a TTL cache of Hilt-issued delegations, keyed by
// delegation CID. Each entry lives exactly as long as the delegation itself
// (Hilt's /s3/request/authorize re-delegations carry a ≤24h expiry, and the
// grants they chain through expire within days; the buckets' root
// delegations carry none and are kept until process restart).
//
// It implements [ucanlib.ProofStore], so the network read tier
// (blockstore.Forge) resolves its per-space /content/retrieve proof chains
// from here: the Service deposits delegations as requests are authorized,
// and retrieval consumes them.
//
// Lookups go through an (audience, command, subject) index rather than a
// cache scan — chain assembly probes once per command variation × subject
// per hop, so the lookup path must be cheap. The index tracks the cache:
// Add inserts into both; go-cache's OnEvicted hook (explicit deletes and
// the janitor's expiry sweep) prunes the index. Between a delegation
// expiring and the janitor sweeping it, the index may still reference it —
// lookups re-check liveness against the expiry-aware cache, so the janitor
// only bounds memory, never correctness.
// It also holds the effective S3 action set Hilt reported for this access
// key, per bucket (see [DelegationCache.PutPermissions] and
// [DelegationCache.Permits]). The set lives here because a chain probe alone
// cannot enforce a policy: several S3 actions map to the same Forge
// commands — s3:GetObject and s3:ListBucket both need /content/retrieve, and
// s3:PutObject's commands are a superset of s3:AbortMultipartUpload's — so a
// key granted one action would otherwise satisfy the probe for the others.
// Holding the set in the same per-key store means an invalidation drops the
// chains and the set together.
type DelegationCache struct {
	data *gocache.Cache

	mu    sync.RWMutex
	index map[indexKey]map[string]ucan.Delegation // → CID string → delegation

	perms *gocache.Cache // bucket DID string → map[string]struct{} of S3 actions

	// revoked is the record of revocations [KeyProofs] shares across every
	// key's store. Add refuses a batch naming a delegation revoked under the
	// authority of an issuer in the store, and no chain uses a delegation a
	// revocation applies to in that chain. Nil for a request-scoped store,
	// which keeps a response's delegations for its onward retrieval.
	revoked *revocations
}

// indexKey is the exact-match probe the delegation matcher uses. Powerline
// delegations index under sub = did.Undef — precisely the key the matcher
// probes for them.
type indexKey struct {
	aud did.DID
	cmd ucan.Command
	sub did.DID
}

// Compile-time assertion: the retrieval path holds this as its proof store.
var _ ucanlib.ProofStore = (*DelegationCache)(nil)

// cacheJanitorInterval is how often expired entries are swept out of the
// cache and, via OnEvicted, the index. Lookups already skip expired entries;
// the janitor just bounds memory.
const cacheJanitorInterval = 10 * time.Minute

// NewDelegationCache returns an empty cache. With the record of revocations
// [KeyProofs] keeps, Add refuses a batch naming a delegation revoked under the
// authority of an issuer in the store; nil builds a request-scoped store that
// adds everything.
func NewDelegationCache(revocations *revocations) *DelegationCache {
	d := &DelegationCache{
		data:    gocache.New(gocache.NoExpiration, cacheJanitorInterval),
		index:   map[indexKey]map[string]ucan.Delegation{},
		perms:   gocache.New(gocache.NoExpiration, cacheJanitorInterval),
		revoked: revocations,
	}
	d.data.OnEvicted(d.removeFromIndex)
	return d
}

// Add caches one Hilt response's proofs, each for its own lifetime: TTL =
// expiration - now, no expiration → cached until restart, already expired →
// skipped. In a key's store (see [KeyProofs.For]) the batch goes in all or
// nothing: if any proof was revoked under the authority of a DID that issued
// it or a delegation above it, among the batch and the store, or under an
// unnamed authority, Add caches none of them and reports false. A revocation
// under anyone else's authority, one who only holds the proof or stands
// below it, applies to no chain the proof is in (see
// [DelegationCache.proofChain]), so the batch goes in. Either way, every
// revocation the batch names is renewed once it has used up half its life:
// Hilt still serves the delegation, so it must stay remembered.
//
// The check and the inserts hold d.mu, and [DelegationCache.Contains] takes
// it too, which orders Add against [KeyProofs.InvalidateHolders]: that
// records the revocation before it scans, so a revocation lands either
// before (the check sees it) or after (the scan finds the CID and drops the
// store), never between — where it would find the store without the CID,
// clear nothing, and leave the revoked delegation cached until the horizon.
// The scan drops any store holding a delegation the authority issued, which
// is every store the check here would refuse and more.
func (d *DelegationCache) Add(proofs ...ucan.Delegation) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.revoked != nil {
		refused := false
		for _, p := range proofs {
			link := p.Link().String()
			authorities := d.revoked.authorities(link)
			if authorities == nil {
				continue
			}
			d.revoked.renew(link)
			if anyApplies(authorities, func(r did.DID) bool {
				return d.issuedAtOrAboveLocked(proofs, p, r)
			}) {
				refused = true
			}
		}
		if refused {
			return false
		}
	}
	now := ucan.Now()
	for _, dlg := range proofs {
		ttl := gocache.NoExpiration
		if exp := dlg.Expiration(); exp != nil {
			remaining := time.Duration(int64(*exp)-int64(now)) * time.Second
			if remaining <= 0 {
				continue
			}
			ttl = remaining
		}
		link := dlg.Link().String()
		// Cache first, then index: the index must never reference a CID
		// the cache doesn't hold.
		d.data.Set(link, dlg, ttl)
		key := keyOf(dlg)
		byLink, ok := d.index[key]
		if !ok {
			byLink = map[string]ucan.Delegation{}
			d.index[key] = byLink
		}
		byLink[link] = dlg
	}
	return true
}

// removeFromIndex is the go-cache OnEvicted hook: it prunes the evicted
// delegation from the index. go-cache invokes it after releasing its own
// mutex (on explicit Delete and on the janitor's expiry sweep), so taking
// the index lock here cannot deadlock.
func (d *DelegationCache) removeFromIndex(link string, v any) {
	dlg, ok := v.(ucan.Delegation)
	if !ok {
		return
	}
	// Re-add race guard: a fresh Add of the same CID may have landed
	// between the eviction and this handler running; if the cache holds a
	// live entry again, the index entry is current — keep it.
	if _, live := d.data.Get(link); live {
		return
	}
	key := keyOf(dlg)
	d.mu.Lock()
	defer d.mu.Unlock()
	if byLink, ok := d.index[key]; ok {
		delete(byLink, link)
		if len(byLink) == 0 {
			delete(d.index, key)
		}
	}
}

func keyOf(dlg ucan.Delegation) indexKey {
	return indexKey{aud: dlg.Audience(), cmd: dlg.Command(), sub: dlg.Subject()}
}

// Contains reports whether the cache holds a live (unexpired) delegation
// with this CID. Revocation processing uses it to find which access keys'
// stores a revoked delegation participates in.
func (d *DelegationCache) Contains(link cid.Cid) bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	_, ok := d.data.Get(link.String())
	return ok
}

// HoldsIssuedBy reports whether the cache holds a delegation issued by iss.
// Revocation processing uses it to find the stores a revocation can apply to:
// one whose chains all lack a delegation from the authority has none.
func (d *DelegationCache) HoldsIssuedBy(iss did.DID) bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.holdsIssuedByLocked(iss)
}

// holdsIssuedByLocked is HoldsIssuedBy for a caller holding d.mu. It counts a
// delegation that has expired but not yet been swept, which only makes a
// revocation's reach wider.
func (d *DelegationCache) holdsIssuedByLocked(iss did.DID) bool {
	for _, byLink := range d.index {
		for _, dlg := range byLink {
			if dlg.Issuer() == iss {
				return true
			}
		}
	}
	return false
}

// issuedAtOrAboveLocked reports whether iss issued p or a delegation above
// it, among batch and the store, for a caller holding d.mu: whether a
// revocation of p under iss's authority applies to a chain p is in. A
// delegation is above another when its audience issued that one; commands
// and subjects are not compared, which only widens what counts as above.
func (d *DelegationCache) issuedAtOrAboveLocked(batch []ucan.Delegation, p ucan.Delegation, iss did.DID) bool {
	seen := map[did.DID]bool{p.Issuer(): true}
	frontier := []did.DID{p.Issuer()}
	for len(frontier) > 0 {
		at := frontier[0]
		frontier = frontier[1:]
		if at == iss {
			return true
		}
		up := func(dlg ucan.Delegation) {
			if dlg.Audience() == at && !seen[dlg.Issuer()] {
				seen[dlg.Issuer()] = true
				frontier = append(frontier, dlg.Issuer())
			}
		}
		for _, dlg := range batch {
			up(dlg)
		}
		for _, byLink := range d.index {
			for _, dlg := range byLink {
				up(dlg)
			}
		}
	}
	return false
}

// ProofChain assembles the root-first delegation chain granting cmd over sub
// to aud, from the cached delegations, as [ucanlib.ProofChain] does, except
// that it never returns a chain a recorded revocation applies to (see
// [DelegationCache.proofChain]).
func (d *DelegationCache) ProofChain(ctx context.Context, aud did.DID, cmd ucan.Command, sub did.DID) ([]ucan.Delegation, []cid.Cid, error) {
	return d.proofChain(ctx, d.listDelegations, aud, cmd, sub)
}

// proofChain searches the delegations list yields for a root-first chain
// granting cmd over sub to aud. It visits candidates in the order
// [ucanlib.ProofChain] does and returns the first chain no revocation applies
// to. A revocation applies when its authority issued the revoked delegation
// or one above it in the chain, as the UCAN revocation specification has a
// verifier check, or when the revocation service did not name its authority.
//
// The search runs from aud toward the subject, so each delegation it adds
// sits above every one already on the path. Its issuer's authority can only
// revoke those, and only the authority of an issuer added later can revoke
// it, so checking each addition
// against the path catches every revocation that applies, at the first
// delegation that makes it apply, and the search backtracks from there. With
// no revocations recorded the first chain found is returned, as
// ucanlib.ProofChain returns it. No chain is an empty result, not an error.
func (d *DelegationCache) proofChain(ctx context.Context, list ucanlib.DelegationListerFunc, aud did.DID, cmd ucan.Command, sub did.DID) ([]ucan.Delegation, []cid.Cid, error) {
	if !sub.Defined() {
		return nil, nil, errors.New("missing proof chain subject")
	}
	match := ucanlib.NewDelegationMatcher(list)
	var found []ucan.Delegation
	// walk extends path, which runs from the audience toward the subject, by
	// a delegation to aud, and reports whether it completed a usable chain.
	var walk func(aud did.DID, cmd ucan.Command, path []ucan.Delegation) (bool, error)
	walk = func(aud did.DID, cmd ucan.Command, path []ucan.Delegation) (bool, error) {
		for dlg, err := range match(ctx, aud, cmd, sub) {
			if err != nil {
				return false, err
			}
			// A delegation already on the path would loop.
			if slices.ContainsFunc(path, func(p ucan.Delegation) bool { return p.Link() == dlg.Link() }) {
				continue
			}
			next := append(slices.Clip(path), dlg)
			if d.revokedOnPath(next) {
				continue
			}
			if dlg.Subject() == dlg.Issuer() {
				found = next
				return true, nil
			}
			ok, err := walk(dlg.Issuer(), dlg.Command(), next)
			if err != nil || ok {
				return ok, err
			}
		}
		return false, nil
	}
	if _, err := walk(aud, cmd, nil); err != nil {
		return nil, nil, err
	}
	slices.Reverse(found)
	links := make([]cid.Cid, len(found))
	for i, dlg := range found {
		links[i] = dlg.Link()
	}
	return found, links, nil
}

// revokedOnPath reports whether adding the last delegation of path, which
// runs from the audience toward the subject, makes a recorded revocation
// apply: it or one below it was revoked under its issuer's authority, or it
// was revoked under an unnamed authority.
func (d *DelegationCache) revokedOnPath(path []ucan.Delegation) bool {
	if d.revoked == nil {
		return false
	}
	top := path[len(path)-1]
	if slices.ContainsFunc(d.revoked.authorities(top.Link().String()), func(r did.DID) bool { return !r.Defined() }) {
		return true
	}
	return slices.ContainsFunc(path, func(dlg ucan.Delegation) bool {
		return slices.Contains(d.revoked.authorities(dlg.Link().String()), top.Issuer())
	})
}

// ProofChainVia is ProofChain restricted to chains whose delegation to aud was
// issued by via. Hilt also delegates a request's cleanup commands from the
// tenant, for longer than the access key lives, and those outlive the key by
// design; a chain that must prove the key's own authority, as the local fast
// path's does, has to end in the key's delegation instead.
func (d *DelegationCache) ProofChainVia(ctx context.Context, aud did.DID, cmd ucan.Command, sub, via did.DID) ([]ucan.Delegation, []cid.Cid, error) {
	list := func(ctx context.Context, a did.DID, c ucan.Command, s did.DID) iter.Seq2[ucan.Delegation, error] {
		all := d.listDelegations(ctx, a, c, s)
		if a != aud {
			return all
		}
		return func(yield func(ucan.Delegation, error) bool) {
			for dlg, err := range all {
				if err == nil && dlg.Issuer() != via {
					continue
				}
				if !yield(dlg, err) {
					return
				}
			}
		}
	}
	return d.proofChain(ctx, list, aud, cmd, sub)
}

// listDelegations yields cached, unexpired delegations exactly matching
// (aud, cmd, sub) — the same exact-match contract as tokenstore.MemStore;
// command variations and powerline subjects are the matcher's job. The
// index resolves the key in one lookup; each hit is then re-checked against
// the expiry-aware cache so an expired-but-unswept entry never yields.
//
// The longest-lived match comes first. Hilt issues a fresh delegation on every
// authorize, so a key that is being used accumulates several for one command
// and they expire at different times. Whoever takes the first match should get
// the one with the most life in it: a caller that queues work for later — the
// upload-registration tasks, a deferred blob release — keeps that authority
// long after the request is gone, and handing it a chain with minutes left
// when one with hours is sitting beside it strands the work. Ordering also
// makes the choice deterministic, where ranging the index alone left it to Go's
// map iteration.
func (d *DelegationCache) listDelegations(_ context.Context, aud did.DID, cmd ucan.Command, sub did.DID) iter.Seq2[ucan.Delegation, error] {
	d.mu.RLock()
	byLink := d.index[indexKey{aud: aud, cmd: cmd, sub: sub}]
	matches := make([]cachedDelegation, 0, len(byLink))
	for link, dlg := range byLink {
		matches = append(matches, cachedDelegation{link: link, dlg: dlg})
	}
	d.mu.RUnlock()

	slices.SortFunc(matches, func(a, b cachedDelegation) int {
		return compareRemainingLife(b.dlg, a.dlg) // descending
	})

	return func(yield func(ucan.Delegation, error) bool) {
		for _, m := range matches {
			if _, live := d.data.Get(m.link); !live {
				continue // expired, janitor hasn't swept yet
			}
			if !yield(m.dlg, nil) {
				return
			}
		}
	}
}

// cachedDelegation pairs a cached delegation with the link it is stored under,
// so the liveness re-check survives sorting.
type cachedDelegation struct {
	link string
	dlg  ucan.Delegation
}

// compareRemainingLife orders two delegations by how long they remain usable.
// One with no expiry outlives any that has one, and two that both lack an
// expiry, or share one, compare equal — leaving their relative order to the
// sort, which is stable enough for a tie that cannot matter.
func compareRemainingLife(a, b ucan.Delegation) int {
	aExp, bExp := a.Expiration(), b.Expiration()
	switch {
	case aExp == nil && bExp == nil:
		return 0
	case aExp == nil:
		return 1
	case bExp == nil:
		return -1
	default:
		return cmp.Compare(int64(*aExp), int64(*bExp))
	}
}

// PutPermissions caches the effective S3 action set Hilt reported for an
// access key on one bucket, keyed by the bucket's DID and expiring after
// ttl. A nil actions slice means Hilt reported no set at all and nothing is
// cached, so [DelegationCache.Permits] keeps reporting the bucket unknown
// and requests for it keep going to Hilt. An empty but non-nil slice is a
// real answer — the key may do nothing on this bucket — and is cached as
// such, denying every action.
//
// The set lives in the same per-access-key store as the chains, so
// [KeyProofs.InvalidateHolders] drops both together and a stale set can
// never outlive the proofs it was issued with.
func (d *DelegationCache) PutPermissions(bucket did.DID, ttl time.Duration, actions []string) {
	if ttl <= 0 || !bucket.Defined() || actions == nil {
		return
	}
	set := make(map[string]struct{}, len(actions))
	for _, a := range actions {
		set[a] = struct{}{}
	}
	d.perms.Set(bucket.String(), set, ttl)
}

// Permits reports whether the cached action set for bucket contains action.
// known is false when no live set is cached for that bucket — the caller
// must then ask Hilt rather than decide locally. Because the set is keyed by
// the bucket DID Hilt named, a bucket whose local registry space disagrees
// with Hilt's answer simply reports unknown and takes the Hilt path.
func (d *DelegationCache) Permits(bucket did.DID, action string) (allowed, known bool) {
	if !bucket.Defined() {
		return false, false
	}
	v, ok := d.perms.Get(bucket.String())
	if !ok {
		return false, false
	}
	set, ok := v.(map[string]struct{})
	if !ok {
		return false, false
	}
	_, allowed = set[action]
	return allowed, true
}
