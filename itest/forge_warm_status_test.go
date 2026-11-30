//go:build itest

package itest

import (
	"bytes"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/require"
)

// statusReachTimeout bounds how long a tenant status change may take to reach
// a key ingot holds cached: Hilt commits the change, publishes the
// revocations of the key's grants to swarf, and ingot's consumer drops what
// it holds for the key. Locally this takes well under a second.
const statusReachTimeout = 30 * time.Second

// TestForgeTenantStatusReachesCachedKeys checks that a tenant status change
// reaches a key whose authorization ingot already holds. The key uploads,
// reads, lists and deletes twice while the tenant is active, so ingot caches
// its verification key, its action set and its proof chains, and the second
// round runs on the local fast path, without asking Hilt. Then:
//
//   - write-locked: an upload with the same key is refused once the change
//     reaches ingot, and its reads, listings and deletes keep working;
//   - disabled: a read is refused too;
//   - active again: an upload succeeds.
//
// TestForgeWriteLockedTenantIsReadOnly checks the same statuses with keys
// ingot has never seen. Here the refusal depends on the change's
// revocations reaching ingot: Hilt takes back every grant a key holds when
// its tenant's status changes, and ingot drops the cached authorization of
// any key whose grant is revoked, so the next request goes to Hilt.
//
//	go test -tags itest ./itest -run TestForgeTenantStatusReachesCachedKeys -v -timeout 900s
func TestForgeTenantStatusReachesCachedKeys(t *testing.T) {
	ctx := t.Context()
	s, endpoint := forgeStack(t)

	const tenant, bucket = "warmstatus", "warmstatus-bkt"
	ak, sk := hiltProvisionTenant(t, ctx, s, tenant)
	c := bigObjectClient(t, endpoint, ak, sk)
	_, err := c.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err, "create %s", bucket)

	put := func(key string) error {
		_, err := c.PutObject(ctx, &s3.PutObjectInput{
			Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(patternBytes(512)),
		})
		return err
	}
	get := func(key string) error {
		out, err := c.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
		if err == nil {
			out.Body.Close()
		}
		return err
	}
	list := func() error {
		_, err := c.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket)})
		return err
	}
	del := func(key string) error {
		_, err := c.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
		return err
	}

	// Two rounds while active: the first goes to Hilt and fills ingot's
	// caches, the second is answered from them.
	require.NoError(t, put("kept"), "PutObject kept")
	for round := range 2 {
		scratch := fmt.Sprintf("scratch-%d", round)
		require.NoError(t, put(scratch), "PutObject, round %d", round)
		require.NoError(t, get("kept"), "GetObject, round %d", round)
		require.NoError(t, list(), "ListObjectsV2, round %d", round)
		require.NoError(t, del(scratch), "DeleteObject, round %d", round)
	}

	// refusedOnceReached repeats do until it is refused with 403
	// AccessDenied, which must happen within statusReachTimeout. Until the
	// change reaches ingot the request may succeed; any other error fails
	// the test.
	refusedOnceReached := func(t *testing.T, what string, do func(attempt int) error) {
		t.Helper()
		start := time.Now()
		for attempt := 0; ; attempt++ {
			err := do(attempt)
			if err != nil {
				code, status := apiErrorOf(t, err)
				require.Equal(t, http.StatusForbidden, status, "%s: %v", what, err)
				require.Equal(t, "AccessDenied", code, "%s: %v", what, err)
				t.Logf("%s refused after %s (%d attempts allowed first)", what, time.Since(start).Round(time.Millisecond), attempt)
				return
			}
			require.Less(t, time.Since(start), statusReachTimeout, "%s still allowed %s after the status change", what, statusReachTimeout)
			time.Sleep(100 * time.Millisecond)
		}
	}

	hiltSetTenantStatus(t, ctx, s, tenant, "write-locked")
	refusedOnceReached(t, "PutObject with a cached key on a write-locked tenant", func(attempt int) error {
		return put(fmt.Sprintf("after-lock-%d", attempt))
	})
	// Refused again on the next try, so the refusal is not a single request
	// that happened to reach Hilt.
	refusedOnceReached(t, "PutObject again on a write-locked tenant", func(int) error { return put("after-lock-again") })
	require.NoError(t, get("kept"), "GetObject on a write-locked tenant")
	require.NoError(t, list(), "ListObjectsV2 on a write-locked tenant")
	require.NoError(t, del("kept"), "DeleteObject on a write-locked tenant")

	hiltSetTenantStatus(t, ctx, s, tenant, "disabled")
	refusedOnceReached(t, "ListObjectsV2 with a cached key on a disabled tenant", func(int) error { return list() })

	hiltSetTenantStatus(t, ctx, s, tenant, "active")
	require.NoError(t, put("after-reactivation"), "PutObject once the tenant is active again")
	require.NoError(t, get("after-reactivation"), "GetObject once the tenant is active again")
}
