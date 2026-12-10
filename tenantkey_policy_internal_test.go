package ingot

import (
	"bytes"
	"crypto/ecdh"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fil-forge/ingot/config"
	"github.com/fil-forge/ingot/tenantkey"
)

// TestTenantKeyPolicy: tenantkey.require_hybrid turns an X25519 wrap key into
// ErrNotHybrid; left unset, the key passes through.
func TestTenantKeyPolicy(t *testing.T) {
	priv, err := ecdh.X25519().NewPrivateKey(bytes.Repeat([]byte{7}, 32))
	require.NoError(t, err)
	src := tenantkey.NewStatic(priv.PublicKey())

	_, err = tenantKeyPolicy(config.TenantKeyConfig{RequireHybrid: true}, src).WrapKey(t.Context())
	require.ErrorIs(t, err, tenantkey.ErrNotHybrid)

	k, err := tenantKeyPolicy(config.TenantKeyConfig{}, src).WrapKey(t.Context())
	require.NoError(t, err)
	require.Equal(t, tenantkey.KEMX25519, k.KEM)
}
