package ingot

import (
	"bytes"
	"crypto/ecdh"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fil-forge/ingot/config"
	"github.com/fil-forge/ingot/tenantkey"
)

// TestTenantKeySource: tenantkey.require_hybrid, carried to New by
// Config.ServerConfig, turns an X25519 wrap key into ErrNotHybrid; left unset,
// the key passes through.
func TestTenantKeySource(t *testing.T) {
	priv, err := ecdh.X25519().NewPrivateKey(bytes.Repeat([]byte{7}, 32))
	require.NoError(t, err)
	src := tenantkey.NewStatic(priv.PublicKey())

	required, err := config.Config{TenantKey: config.TenantKeyConfig{RequireHybrid: true}}.ServerConfig()
	require.NoError(t, err)
	_, err = tenantKeySource(required, src).WrapKey(t.Context())
	require.ErrorIs(t, err, tenantkey.ErrNotHybrid)

	optional, err := config.Config{}.ServerConfig()
	require.NoError(t, err)
	k, err := tenantKeySource(optional, src).WrapKey(t.Context())
	require.NoError(t, err)
	require.Equal(t, tenantkey.KEMX25519, k.KEM)
}
