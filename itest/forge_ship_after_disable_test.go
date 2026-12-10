//go:build itest

package itest

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/fil-forge/smelt/pkg/stack"
	"github.com/stretchr/testify/require"

	ingottest "github.com/fil-forge/ingot/testing"
)

// TestForgeCatalogShipsAfterTenantDisable checks that a write's catalog
// segment still ships when the tenant is disabled between the write and the
// seal. Disabling revokes the tenant's grants to its access keys, the chain
// Ingot captured from the write; the segment ships under the /blob/add the
// tenant issued Ingot beside it. Against a Hilt that issues no such
// delegation, the ship fails with no ship authority and the journal keeps the
// segment's blocks for good.
//
// The config holds the segment open for 90 s, and the test waits for Ingot
// to clear the key's caches on the revocation before the seal, so the ship
// runs after Ingot knows the key's chain is revoked.
//
//	go test -tags itest ./itest -run TestForgeCatalogShipsAfterTenantDisable -v -timeout 1200s
func TestForgeCatalogShipsAfterTenantDisable(t *testing.T) {
	ctx := t.Context()
	s, endpoint := forgeStack(t, stack.WithServiceConfig("ingot", "testdata/config-shipafterdisable.yaml"))

	const tenant, bucket = "shipafterdisable", "ship-after-disable"
	accessKey, secretKey := hiltProvisionTenant(t, ctx, s, tenant)
	cfg := forgeConfig(endpoint, accessKey, secretKey)
	require.NoError(t, ingottest.CreateBucket(ctx, cfg, bucket), "create bucket")
	require.NoError(t, ingottest.PutBytes(ctx, cfg, bucket, "obj", patternBytes(4<<10)), "put")

	journaled := func() string {
		return ingotSQL(t, ctx, s, "SELECT count(*) FROM ingot.catalog_journal WHERE bucket = '"+bucket+"'")
	}
	require.NotEqual(t, "0", journaled(), "the write journaled no catalog blocks; the test proves nothing")

	hiltSetTenantStatus(t, ctx, s, tenant, "disabled")
	waitFor(t, time.Minute, "Ingot to clear the key's caches on the disable's revocation", func() bool {
		time.Sleep(time.Second)
		return ingotLogContains(ctx, s, "access key caches cleared by revocation")
	})
	require.NotEqual(t, "0", journaled(), "the segment shipped before the revocation reached Ingot; the test proves nothing")

	waitFor(t, 4*time.Minute, "the segment sealed after the disable to ship", func() bool {
		time.Sleep(5 * time.Second)
		if ingotLogContains(ctx, s, "no ship authority") {
			t.Fatalf("the ship failed with no ship authority")
		}
		return journaled() == "0"
	})
}

func ingotLogContains(ctx context.Context, s *stack.Stack, substr string) bool {
	logs, err := s.Logs(ctx, "ingot")
	return err == nil && strings.Contains(logs, substr)
}
