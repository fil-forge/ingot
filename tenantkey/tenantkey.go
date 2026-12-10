// Package tenantkey resolves a tenant's wrap key: the public key that is the
// FEE tenant recipient of every stored object — the FilOne encryption
// design's insurance copy, the one wrap of a blob's CEK that does not depend
// on the region. Hilt mints one per tenant and publishes it in the tenant's
// did:plc document as a Multikey verification method at the fixed fragment
// "#wrap"; the private half stays sealed in Hilt's vault.
//
// The key at "#wrap" is one of two types, told apart by its multicodec:
//
//   - X25519 (x25519-pub, 0xec): wrapped to with COSE ECDH-ES+A256KW. Its kid
//     is the key's fingerprint: the multibase (base58btc) encoding of the
//     multicodec-tagged public key, which is also the identifier of the key's
//     did:key.
//   - Hybrid post-quantum (private-use multicodec 0x300000): an HPKE (RFC
//     9180) MLKEM1024-P384 public key, KEM ID 0x0051, 1665 bytes. Its kid is
//     HybridKID: the multibase of a sha2-256 multihash over the KEM ID and
//     the key bytes. It does not depend on the multicodec, so the published
//     encoding can change without changing kids.
//
// A kid is deliberately not the verification-method URL. It names one key
// forever, whichever fragment currently points at it, and is what Hilt's
// wrap-key registry matches on recovery; the fragment is discovery only.
//
// Rotation: Hilt replaces "#wrap" in place. A write within the resolver's
// cache TTL of a rotation still encrypts to the previous key, which Hilt
// archives rather than destroys, so such envelopes stay recoverable.
//
// Like regionkey, this package never touches the FEE API: the write path
// turns a Key into a fee.Recipient. Writes fail without a wrap key — there is
// no plaintext or region-only fallback.
package tenantkey

import (
	"context"
	"crypto/ecdh"
	"crypto/hpke"
	"errors"
	"fmt"

	"github.com/fil-forge/ingot/internal/reqscope"
)

var (
	// ErrNoTenant reports a context carrying no tenant DID: it did not pass
	// through the Hilt-backed IAM service (e.g. a background job).
	ErrNoTenant = errors.New("tenantkey: request has no tenant")
	// ErrNoWrapKey reports a tenant DID document without a usable "#wrap"
	// verification method (absent, expired or revoked).
	ErrNoWrapKey = errors.New("tenantkey: tenant DID document has no wrap key")
	// ErrBadWrapKey reports a "#wrap" verification method whose key is
	// neither an X25519 nor an MLKEM1024-P384 public key in Multikey form.
	ErrBadWrapKey = errors.New("tenantkey: wrap key is not an X25519 or MLKEM1024-P384 Multikey")
	// ErrNotHybrid reports a tenant whose wrap key is X25519 where the
	// configuration requires the hybrid post-quantum key
	// (tenantkey.require_hybrid).
	ErrNotHybrid = errors.New("tenantkey: wrap key is not the hybrid MLKEM1024-P384 key the configuration requires")
)

// WrapFragment is the fixed DID-document fragment Hilt publishes a tenant's
// current wrap key under (hilt's wrapkey.Fragment).
const WrapFragment = "wrap"

// KEM names a wrap key's type. The values match hilt's wrap-key registry kem
// column.
type KEM string

const (
	// KEMX25519 is an X25519 key, wrapped to with ECDH-ES+A256KW.
	KEMX25519 KEM = "x25519"
	// KEMMLKEM1024P384 is an HPKE MLKEM1024-P384 key (KEM ID 0x0051).
	KEMMLKEM1024P384 KEM = "mlkem1024-p384"
)

// Key is a tenant wrap key: its recipient kid, its type, and the public key
// of that type. Exactly one of X25519 and Hybrid is set, as KEM says.
type Key struct {
	KID    string
	KEM    KEM
	X25519 *ecdh.PublicKey
	Hybrid hpke.PublicKey
}

// Source yields the tenant wrap key for the request in ctx.
type Source interface {
	WrapKey(ctx context.Context) (Key, error)
}

// RequireHybrid wraps src so that a wrap key other than the hybrid
// MLKEM1024-P384 one is ErrNotHybrid: the write fails closed rather than
// encrypting to a key a quantum attacker could break.
func RequireHybrid(src Source) Source {
	return requireHybrid{src: src}
}

type requireHybrid struct{ src Source }

func (r requireHybrid) WrapKey(ctx context.Context) (Key, error) {
	k, err := r.src.WrapKey(ctx)
	if err != nil {
		return Key{}, err
	}
	if k.KEM != KEMMLKEM1024P384 {
		tenant := "the tenant"
		if t, ok := reqscope.Tenant(ctx); ok {
			tenant = "tenant " + t.String()
		}
		return Key{}, fmt.Errorf("%w: %s's #%s key %s is %s", ErrNotHybrid, tenant, WrapFragment, k.KID, k.KEM)
	}
	return k, nil
}
