package iam

import (
	"sync"
	"testing"
	"time"

	"github.com/fil-forge/ucantone/did"
	"github.com/fil-forge/ucantone/ucan/delegation"
	"github.com/stretchr/testify/require"
)

// TestRevocationTTL: a revocation names only a CID, and the grant behind it
// may never expire, so the revoked set keeps it for revokedTTL — past the
// authorize horizon — and renews it each time Hilt serves the CID again.
func TestRevocationTTL(t *testing.T) {
	kp := NewKeyProofs()
	dlg := mintDelegation(t, delegation.WithNoExpiration())
	id := dlg.Link().String()
	expiresIn := func() time.Duration {
		item, ok := kp.revoked.byLink.Items()[id]
		require.True(t, ok, "the revocation is recorded")
		return time.Until(time.Unix(0, item.Expiration))
	}

	kp.InvalidateHolders(dlg.Link(), dlg.Issuer())
	require.InDelta(t, revokedTTL, expiresIn(), float64(time.Minute), "recorded for revokedTTL, not until midnight")

	// A refusal while the entry is young leaves it alone: a read is not a write.
	fresh := kp.revoked.byLink.Items()[id].Expiration
	require.False(t, kp.For(dlg.Audience()).Add(dlg))
	require.Equal(t, fresh, kp.revoked.byLink.Items()[id].Expiration, "a young revocation is not rewritten")

	// Hilt serving the revoked CID again once the entry has used up half its
	// life renews it.
	kp.revoked.byLink.Set(id, []did.DID{dlg.Issuer()}, time.Minute)
	require.False(t, kp.For(dlg.Audience()).Add(dlg))
	require.InDelta(t, revokedTTL, expiresIn(), float64(time.Minute), "a refusal renews an ageing revocation")
}

// TestRevocationRenewedWhereItDoesNotApply: Hilt serving a revoked
// delegation in a batch the revocation doesn't apply to still renews it, so
// it is still remembered when a store later holds the delegation together
// with one from the authority.
func TestRevocationRenewedWhereItDoesNotApply(t *testing.T) {
	kp := NewKeyProofs()
	dlg := mintDelegation(t, delegation.WithNoExpiration())
	authority := mintDelegation(t, delegation.WithNoExpiration()).Issuer()
	id := dlg.Link().String()

	kp.InvalidateHolders(dlg.Link(), authority)
	kp.revoked.byLink.Set(id, []did.DID{authority}, time.Minute)
	require.True(t, kp.For(dlg.Audience()).Add(dlg), "the authority issued nothing in the batch")
	item, ok := kp.revoked.byLink.Items()[id]
	require.True(t, ok)
	require.InDelta(t, revokedTTL, time.Until(time.Unix(0, item.Expiration)), float64(time.Minute), "the sighting renews it")
}

// TestRenewalKeepsARevokerRecordedMeanwhile races a renewal, from a batch
// that names an ageing revocation, against a second authority of the same
// delegation being recorded. The second authority must survive.
func TestRenewalKeepsARevokerRecordedMeanwhile(t *testing.T) {
	for range 200 {
		kp := NewKeyProofs()
		dlg := mintDelegation(t, delegation.WithNoExpiration())
		first := mintDelegation(t, delegation.WithNoExpiration()).Issuer()
		second := mintDelegation(t, delegation.WithNoExpiration()).Issuer()
		kp.revoked.byLink.Set(dlg.Link().String(), []did.DID{first}, time.Minute)
		store := kp.For(dlg.Audience())

		var wg sync.WaitGroup
		wg.Go(func() { store.Add(dlg) })
		wg.Go(func() { kp.InvalidateHolders(dlg.Link(), second) })
		wg.Wait()

		require.ElementsMatch(t, []did.DID{first, second}, kp.revoked.authorities(dlg.Link().String()))
	}
}
