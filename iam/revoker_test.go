package iam_test

import (
	"context"
	"strings"
	"testing"
	"time"

	contentcmds "github.com/fil-forge/libforge/commands/content"
	s3 "github.com/fil-forge/libforge/commands/s3"
	"github.com/fil-forge/ucantone/did"
	"github.com/fil-forge/ucantone/multikey/ed25519"
	"github.com/fil-forge/ucantone/ucan"
	"github.com/fil-forge/ucantone/ucan/delegation"
	"github.com/stretchr/testify/require"

	"github.com/fil-forge/ingot/iam"
)

// revokerFixture is one access key's cached authorization state: a
// tenant→key delegation deposited in its proof store and a verification key
// cached under its accessKeyId (the prefix-stripped did:key identifier).
type revokerFixture struct {
	key    did.DID
	access string
	dlg    ucan.Delegation
	tenant ucan.Issuer
}

func seedKey(t *testing.T, kp *iam.KeyProofs, keys *iam.VerificationKeyCache, tenants *iam.TenantCache) revokerFixture {
	t.Helper()
	tenant, err := ed25519.GenerateIssuer()
	require.NoError(t, err)
	key, err := ed25519.GenerateIssuer()
	require.NoError(t, err)
	dlg, err := contentcmds.Retrieve.Delegate(tenant, key.DID(), tenant.DID(), delegation.WithNoExpiration())
	require.NoError(t, err)
	kp.Deposit(key.DID(), dlg)
	access := strings.TrimPrefix(key.DID().String(), did.KeyPrefix)
	keys.Put(access, time.Hour, s3.VerificationKey{Kind: s3.KeyKindSigV4, Data: []byte("hmac-" + access)})
	tenants.Put(access, time.Hour, tenant.DID())
	// The key's action set lives in its proof store (the tenant DID stands in
	// for a bucket here), so revocation must drop it with the chains.
	kp.For(key.DID()).PutPermissions(tenant.DID(), time.Hour, []string{"s3:GetObject"})
	return revokerFixture{key: key.DID(), access: access, dlg: dlg, tenant: tenant}
}

// ClearAll drops every key's cached state but keeps the record of revoked
// CIDs, so a revoked delegation still can't be cached again.
func TestRevokerClearAll(t *testing.T) {
	ctx := context.Background()
	kp := iam.NewKeyProofs()
	keys := iam.NewVerificationKeyCache()
	tenants := iam.NewTenantCache()
	r := iam.NewRevoker(kp, keys, tenants, nil)

	a := seedKey(t, kp, keys, tenants)
	b := seedKey(t, kp, keys, tenants)
	r.Revoke(a.dlg.Link(), a.dlg.Issuer())
	kp.For(a.key).PutPermissions(a.tenant.DID(), time.Hour, []string{"s3:GetObject"})

	require.Equal(t, 2, r.ClearAll())

	for _, k := range []revokerFixture{a, b} {
		chain, _, err := kp.For(k.key).ProofChain(ctx, k.dlg.Audience(), k.dlg.Command(), k.tenant.DID())
		require.NoError(t, err)
		require.Empty(t, chain)
		_, ok := keys.Get(k.access, s3.KeyKindSigV4)
		require.False(t, ok)
		_, ok = tenants.Get(k.access)
		require.False(t, ok)
		_, known := kp.For(k.key).Permits(k.tenant.DID(), "s3:GetObject")
		require.False(t, known)
	}

	// The revocation is still remembered: depositing the revoked delegation
	// again caches nothing.
	kp.Deposit(a.key, a.dlg)
	require.False(t, kp.For(a.key).Contains(a.dlg.Link()))
	kp.Deposit(b.key, b.dlg)
	require.True(t, kp.For(b.key).Contains(b.dlg.Link()))
}

func TestRevokerClearsHolderCachesOnly(t *testing.T) {
	ctx := context.Background()
	kp := iam.NewKeyProofs()
	keys := iam.NewVerificationKeyCache()
	tenants := iam.NewTenantCache()
	r := iam.NewRevoker(kp, keys, tenants, nil)

	a := seedKey(t, kp, keys, tenants)
	b := seedKey(t, kp, keys, tenants)

	affected := r.Revoke(a.dlg.Link(), a.dlg.Issuer())
	require.Equal(t, []did.DID{a.key}, affected)

	// Key A's proof store is gone: a fresh store resolves nothing.
	chain, _, err := kp.For(a.key).ProofChain(ctx, a.dlg.Audience(), a.dlg.Command(), a.tenant.DID())
	require.NoError(t, err)
	require.Empty(t, chain, "revoked key's chains must not resolve")
	_, ok := keys.Get(a.access, s3.KeyKindSigV4)
	require.False(t, ok, "revoked key's verification key must be gone")
	_, ok = tenants.Get(a.access)
	require.False(t, ok, "revoked key's tenant must be gone")
	_, known := kp.For(a.key).Permits(a.tenant.DID(), "s3:GetObject")
	require.False(t, known, "revoked key's action set must be gone with its store")

	// Key B is untouched.
	chain, _, err = kp.For(b.key).ProofChain(ctx, b.dlg.Audience(), b.dlg.Command(), b.tenant.DID())
	require.NoError(t, err)
	require.Len(t, chain, 1, "unrelated key's chains must survive")
	_, ok = keys.Get(b.access, s3.KeyKindSigV4)
	require.True(t, ok, "unrelated key's verification key must survive")
	_, ok = tenants.Get(b.access)
	require.True(t, ok, "unrelated key's tenant must survive")
	_, known = kp.For(b.key).Permits(b.tenant.DID(), "s3:GetObject")
	require.True(t, known, "unrelated key's action set must survive")

	// Re-delivery of the same revocation is a no-op.
	require.Empty(t, r.Revoke(a.dlg.Link(), a.dlg.Issuer()))
}

func TestRevokerUnknownCIDClearsNothingButIsRecorded(t *testing.T) {
	ctx := context.Background()
	kp := iam.NewKeyProofs()
	keys := iam.NewVerificationKeyCache()
	tenants := iam.NewTenantCache()
	r := iam.NewRevoker(kp, keys, tenants, nil)

	a := seedKey(t, kp, keys, tenants)
	// A delegation never deposited anywhere: nothing cached depends on it,
	// but a response carrying it later must not be cached.
	stranger, err := ed25519.GenerateIssuer()
	require.NoError(t, err)
	other, err := contentcmds.Retrieve.Delegate(stranger, stranger.DID(), stranger.DID(), delegation.WithNoExpiration())
	require.NoError(t, err)

	require.Empty(t, r.Revoke(other.Link(), other.Issuer()))
	require.False(t, kp.For(stranger.DID()).Add(other), "the revocation is remembered")

	chain, _, err := kp.For(a.key).ProofChain(ctx, a.dlg.Audience(), a.dlg.Command(), a.tenant.DID())
	require.NoError(t, err)
	require.Len(t, chain, 1, "unmatched revocation must not touch cached state")
	_, ok := keys.Get(a.access, s3.KeyKindSigV4)
	require.True(t, ok)
}
