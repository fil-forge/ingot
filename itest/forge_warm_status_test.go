//go:build itest

package itest

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/fil-forge/smelt/pkg/stack"
	"github.com/moby/moby/client"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
)

// statusReachTimeout bounds how long a tenant status change may take to reach
// a key ingot holds cached: Hilt commits the change, publishes the
// revocations of the key's grants to swarf, and ingot's consumer drops what
// it holds for the key. Locally this takes well under a second.
const statusReachTimeout = 30 * time.Second

// cachedRoundTimeout bounds each request of the round that runs with Hilt
// paused. Answered from ingot's cache, a request takes milliseconds; one
// that asks Hilt waits until this runs out.
const cachedRoundTimeout = 10 * time.Second

// pauseService pauses one of the stack's containers and returns a function
// that resumes it. The test's cleanup resumes it too, if the test stops
// first.
func pauseService(t *testing.T, ctx context.Context, s *stack.Stack, service string) (resume func()) {
	t.Helper()
	// Compose gives the container no hostname of its own, so its hostname
	// is its short container ID.
	out, errOut, err := s.Exec(ctx, service, "cat", "/etc/hostname")
	require.NoError(t, err, "read %s's container ID: %v (stderr=%s)", service, err, errOut)
	id := strings.TrimSpace(out)
	dc, err := testcontainers.NewDockerClientWithOpts(ctx)
	require.NoError(t, err, "docker client")
	_, err = dc.ContainerPause(ctx, id, client.ContainerPauseOptions{})
	require.NoError(t, err, "pause %s (%s)", service, id)
	var once sync.Once
	resume = func() {
		once.Do(func() {
			defer dc.Close()
			if _, err := dc.ContainerUnpause(context.WithoutCancel(ctx), id, client.ContainerUnpauseOptions{}); err != nil {
				t.Errorf("resume %s (%s): %v", service, id, err)
			}
		})
	}
	t.Cleanup(resume)
	return resume
}

// TestForgeTenantStatusReachesCachedKeys checks that a tenant status change
// reaches a key whose authorization ingot already holds. The key uploads,
// reads, lists and deletes twice while the tenant is active, so ingot caches
// its verification key, its action set and its proof chains, and the second
// round runs on the local fast path, without asking Hilt; it runs with Hilt
// paused to show it. Then:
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
	s, endpoint := sharedForgeStack(t)

	const tenant, bucket = "warmstatus", "warmstatus-bkt"
	ak, sk := hiltProvisionTenant(t, ctx, s, tenant)
	c := bigObjectClient(t, endpoint, ak, sk)
	_, err := c.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err, "create %s", bucket)

	// Each request runs under opCtx, which the cached round bounds.
	opCtx := ctx
	put := func(key string) error {
		_, err := c.PutObject(opCtx, &s3.PutObjectInput{
			Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(patternBytes(512)),
		})
		return err
	}
	get := func(key string) error {
		out, err := c.GetObject(opCtx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
		if err == nil {
			out.Body.Close()
		}
		return err
	}
	list := func() error {
		_, err := c.ListObjectsV2(opCtx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket)})
		return err
	}
	del := func(key string) error {
		_, err := c.DeleteObject(opCtx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
		return err
	}

	// Two rounds while active: the first goes to Hilt and fills ingot's
	// caches, the second is answered from them. The second runs with Hilt
	// paused, so it fails if any of its requests still needs Hilt: a request
	// that asks it waits for an answer until cachedRoundTimeout.
	round := func(n int) {
		scratch := fmt.Sprintf("scratch-%d", n)
		require.NoError(t, put(scratch), "PutObject, round %d", n)
		require.NoError(t, get("kept"), "GetObject, round %d", n)
		require.NoError(t, list(), "ListObjectsV2, round %d", n)
		require.NoError(t, del(scratch), "DeleteObject, round %d", n)
	}
	require.NoError(t, put("kept"), "PutObject kept")
	round(0)
	resume := pauseService(t, ctx, s, "hilt")
	var cancel context.CancelFunc
	opCtx, cancel = context.WithTimeout(ctx, cachedRoundTimeout)
	round(1)
	cancel()
	opCtx = ctx
	resume()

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
