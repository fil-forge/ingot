package tenantkey

import (
	"context"
	"crypto/ecdh"
	"crypto/hpke"
	"fmt"
)

// Static is a Source that always returns one wrap key, whatever the request:
// the harness for tests and single-tenant development stacks.
type Static struct {
	Key Key
}

var _ Source = (*Static)(nil)

// NewStatic returns a Static source for the X25519 key pub, with the
// canonical fingerprint as its kid.
func NewStatic(pub *ecdh.PublicKey) *Static {
	return &Static{Key: Key{KID: EncodePublicKey(pub), KEM: KEMX25519, X25519: pub}}
}

// NewStaticHybrid returns a Static source for the MLKEM1024-P384 key pub,
// with HybridKID as its kid. A key of another KEM is an error.
func NewStaticHybrid(pub hpke.PublicKey) (*Static, error) {
	if pub == nil || pub.KEM().ID() != HybridKEMID {
		return nil, fmt.Errorf("%w: not an MLKEM1024-P384 key", ErrBadWrapKey)
	}
	return &Static{Key: Key{KID: HybridKID(pub), KEM: KEMMLKEM1024P384, Hybrid: pub}}, nil
}

// WrapKey implements Source.
func (s *Static) WrapKey(context.Context) (Key, error) {
	return s.Key, nil
}
