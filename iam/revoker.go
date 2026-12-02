package iam

import (
	"strings"

	"github.com/fil-forge/ucantone/did"
	"github.com/ipfs/go-cid"
	"go.uber.org/zap"
)

// Revoker applies UCAN revocations to the local authorization caches: it is
// the bridge between the revocation-firehose consumer (which sees only
// delegation CIDs) and the per-access-key state the local fast path reads
// (see Service.authorizeLocal). After Revoke returns for a delegation in key
// K's chains, a request signed with K cannot authorize locally — its proof
// store is gone (defeating the chain probe) and so are its verification keys
// (defeating local signature verification) — so the request falls through to
// Hilt, which refuses for a deleted key.
type Revoker struct {
	proofs  *KeyProofs
	keys    *VerificationKeyCache
	tenants *TenantCache
	logger  *zap.Logger
}

// NewRevoker returns a Revoker over the caches the IAM service populates.
func NewRevoker(proofs *KeyProofs, keys *VerificationKeyCache, tenants *TenantCache, logger *zap.Logger) *Revoker {
	if logger == nil {
		logger = zap.NewNop()
	}
	return &Revoker{proofs: proofs, keys: keys, tenants: tenants, logger: logger}
}

// ClearAll clears every access key's caches, for when revocations may have
// been missed and there is no telling which keys they named: each key's next
// request falls through to Hilt, which re-authorizes it, or refuses a deleted
// one. The record of revoked CIDs is kept. Stores already captured, such as
// the uploader's ship authority, are not reached (see
// [KeyProofs.ClearAll]). It returns how many keys' proof stores it
// dropped.
func (r *Revoker) ClearAll() int {
	n := r.proofs.ClearAll()
	r.keys.Clear()
	r.tenants.Clear()
	r.logger.Info("iam: every access key's caches cleared", zap.Int("proof_stores", n))
	return n
}

// Revoke records a revocation of the delegation under authority, the
// principal whose authority revoked it, and clears the caches of every
// access key whose proof store holds both the delegation and one authority
// issued, or holds it at all when authority is did.Undef (see
// [KeyProofs.InvalidateHolders]), returning the affected key DIDs. An empty
// result means no cached chain could depend on the revocation, so there was
// nothing to clear (Hilt remains authoritative for everything uncached), but
// the revocation is remembered regardless, so a later authorize response
// carrying the delegation with one authority issued is served without being
// cached (see [DelegationCache.Add]). Idempotent: re-delivery of a
// revocation clears nothing more.
func (r *Revoker) Revoke(revoked cid.Cid, authority did.DID) []did.DID {
	affected := r.proofs.InvalidateHolders(revoked, authority)
	for _, key := range affected {
		// The verification-key cache is keyed by the accessKeyId — the key's
		// did:key identifier with the prefix stripped (see
		// GetUserAccountForRequest).
		access := strings.TrimPrefix(key.String(), did.KeyPrefix)
		r.keys.Delete(access)
		r.tenants.Delete(access)
		r.logger.Info("iam: access key caches cleared by revocation",
			zap.Stringer("access", key), zap.Stringer("revoked", revoked))
	}
	return affected
}
