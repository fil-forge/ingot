//go:build itest

package itest

import (
	"strings"
	"testing"
	"time"

	ingottest "github.com/fil-forge/ingot/testing"
	"github.com/stretchr/testify/require"
)

// TestForgeDeleteReleasesNetworkBlob is the delete-finality regression gate
// (FIL-588): DeleteObject must release the blob on the network, not just drop
// registry rows. The chain under test is ingot's reference index (claims→0 ⇒
// RemoveBlob) → forgeclient /blob/remove → sprue (forward + deregister) →
// piri /blob/release (claim release; deferred physical deletion once the
// PDP aggregate root retires on-chain).
//
// Runs on the stock smelt-SDK images like every other itest. It needs
// piri:main ≥ fil-forge/piri#30 (the /blob/release handler) and sprue:main ≥
// fil-forge/sprue#33 (the forward); until piri#30 publishes, point
// INGOT_ITEST_PIRI_IMAGE at a branch image (the forgeStack escape hatch).
func TestForgeDeleteReleasesNetworkBlob(t *testing.T) {
	ctx := t.Context()

	s, ingotEndpoint := sharedForgeStack(t)
	accessKey, secretKey := hiltProvisionTenant(t, ctx, s, "delete")
	cfg := forgeConfig(ingotEndpoint, accessKey, secretKey)

	const bucket, key = "delete-bucket", "obj"

	// Unique deterministic body, large enough to be a real blob on piri.
	data := make([]byte, 512*1024)
	for i := range data {
		data[i] = byte(i*13 + 11)
	}

	require.NoError(t, ingottest.CreateBucket(ctx, cfg, bucket), "create bucket")
	require.NoError(t, ingottest.PutBytes(ctx, cfg, bucket, key, data), "put object")
	// The object's blobs, read before the delete drops their references: the
	// waits below look for piri log lines naming them, since the stack is
	// shared and other tests' deletes log the same messages.
	digests := objectBlobDigestsHex(t, ctx, s, bucket, key)
	require.NotEmpty(t, digests, "the object references no blobs")

	// Precondition: the blob really lives on piri — remove the local copies and
	// prove the GET re-fetches from the network (same tier the eviction test
	// pins).
	out, errOut, err := s.Exec(ctx, "ingot", "sh", "-c", "cd /data/cache && rm -f "+strings.Join(digests, " "))
	require.NoError(t, err, "remove local blob copies (stdout=%s stderr=%s)", out, errOut)
	got, err := ingottest.GetBytes(ctx, cfg, bucket, key)
	require.NoError(t, err, "read-through from piri before delete")
	require.Len(t, got, len(data), "read-through from piri before delete")

	require.NoError(t, ingottest.DeleteObject(ctx, cfg, bucket, key), "delete object")

	// The object is gone from the gateway.
	_, err = ingottest.GetBytes(ctx, cfg, bucket, key)
	require.Error(t, err, "GET after delete succeeded, want NoSuchKey")

	// And the release traversed the network: piri's /blob/release handler ran
	// and, with the last claim gone, queued the piece for removal. Byte
	// release is fully asynchronous — ingot's release task runs it
	// after the release grace, and piri's removal sweep (PDPRemoveSweep, 30s ticks)
	// re-verifies claims and pipeline state before finalizing — so poll the
	// provider's logs through to the finalization line. The handler logs the
	// digest in base58, the removal machinery in hex.
	for _, d := range digests {
		waitForPiriLogLine(t, ctx, s, 2*time.Minute, "/blob/release", digestB58(t, d))
		waitForPiriLogLine(t, ctx, s, 2*time.Minute, "queueing piece removal", d)
		waitForPiriLogLine(t, ctx, s, 3*time.Minute, "finalized piece removal", d)
	}
	t.Logf("delete finality OK: /blob/release executed on piri and the sweep finalized the byte release")
}
