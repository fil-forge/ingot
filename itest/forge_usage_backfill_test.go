//go:build itest

package itest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/fil-forge/smelt/pkg/stack"
	"github.com/stretchr/testify/require"
)

// TestForgeUsageBackfill runs `ingot usage backfill` inside the running
// Ingot container on a bucket that held versions and an open upload's part
// before its totals counted them, as a bucket that existed before 00038 and
// 00041 does, then took writes and deletes. Some of its catalog segments have
// retired, so the walk reads them from Forge with the tenant's access key.
// The backfilled totals match what S3 lists, and a second run changes
// nothing.
//
//	go test -tags itest ./itest -run TestForgeUsageBackfill -v -timeout 900s
func TestForgeUsageBackfill(t *testing.T) {
	ctx := t.Context()
	s, endpoint := forgeStack(t, stack.WithServiceConfig("ingot", "testdata/config-catalogusage.yaml"))
	accessKey, secretKey := hiltProvisionTenant(t, ctx, s, "usagebackfill")
	c := bigObjectClient(t, endpoint, accessKey, secretKey)

	const bucket = "usage-backfill"
	_, err := c.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err, "create bucket")
	_, err = c.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{
		Bucket:                  aws.String(bucket),
		VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled},
	})
	require.NoError(t, err, "enable versioning")
	put := func(key string, size int) string {
		t.Helper()
		out, err := c.PutObject(ctx, &s3.PutObjectInput{
			Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(patternBytes(size)),
		})
		require.NoError(t, err, "put %s (%d bytes)", key, size)
		return aws.ToString(out.VersionId)
	}

	// Before counting: versions, a delete marker, and an upload in progress.
	oldest := put("kept-0", 16<<10)
	put("kept-0", 20<<10)
	put("kept-1", 24<<10)
	_, err = c.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String("kept-1")})
	require.NoError(t, err, "delete kept-1")
	up, err := c.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String("big")})
	require.NoError(t, err, "create upload")
	_, err = c.UploadPart(ctx, &s3.UploadPartInput{
		Bucket: aws.String(bucket), Key: aws.String("big"), UploadId: up.UploadId,
		PartNumber: aws.Int32(1), Body: bytes.NewReader(patternBytes(5 << 20)),
	})
	require.NoError(t, err, "upload part")
	time.Sleep(3 * time.Second)
	ingotSQL(t, ctx, s, "UPDATE ingot.buckets SET objects_added = 0, objects_removed = 0, bytes_added = 0, bytes_removed = 0 WHERE name = '"+bucket+"'")

	// After: rounds of writes past seal_age, so segments ship and the first,
	// holding the old manifests, retires; and the removal of an old version
	// the totals never counted.
	for round := range 8 {
		put(fmt.Sprintf("obj-%d", round%3), 16<<10+round*100)
		time.Sleep(3 * time.Second)
	}
	_, err = c.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String("kept-0"), VersionId: aws.String(oldest)})
	require.NoError(t, err, "delete kept-0's oldest version")
	waitFor(t, 2*time.Minute, "every catalog segment to ship and the oldest to retire", func() bool {
		time.Sleep(2 * time.Second)
		pending, _ := strconv.Atoi(ingotSQL(t, ctx, s,
			"SELECT count(*) FROM ingot.segments WHERE bucket = '"+bucket+"' AND shipped_at IS NULL AND size_bytes > 0"))
		shipped, _ := strconv.Atoi(ingotSQL(t, ctx, s,
			"SELECT count(*) FROM ingot.segments WHERE bucket = '"+bucket+"' AND shipped_at IS NOT NULL"))
		return pending == 0 && shipped > len(catalogSegments(t, s, bucket))
	})

	// listed is what S3 lists: every version and delete marker, and every
	// part of the upload in progress, as objects and bytes.
	listed := func() [2]int64 {
		t.Helper()
		v, err := c.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: aws.String(bucket)})
		require.NoError(t, err, "list versions")
		objects, n := int64(len(v.Versions)+len(v.DeleteMarkers)), int64(0)
		for _, o := range v.Versions {
			n += aws.ToInt64(o.Size)
		}
		p, err := c.ListParts(ctx, &s3.ListPartsInput{Bucket: aws.String(bucket), Key: aws.String("big"), UploadId: up.UploadId})
		require.NoError(t, err, "list parts")
		for _, part := range p.Parts {
			objects++
			n += aws.ToInt64(part.Size)
		}
		return [2]int64{objects, n}
	}
	held := func() [2]int64 {
		t.Helper()
		row := ingotSQL(t, ctx, s, "SELECT (objects_added - objects_removed) || ' ' || (bytes_added - bytes_removed) FROM ingot.buckets WHERE name = '"+bucket+"'")
		var h [2]int64
		_, err := fmt.Sscan(row, &h[0], &h[1])
		require.NoError(t, err, "parse the totals %q", row)
		return h
	}
	require.NotEqual(t, listed(), held(), "the totals miss what the bucket held before counting")

	type line struct {
		Outcome      string `json:"outcome"`
		ObjectsAdded int64  `json:"objects_added"`
		BytesAdded   int64  `json:"bytes_added"`
	}
	backfill := func(env []string, flags ...string) line {
		t.Helper()
		args := append(append(append([]string{"env"}, env...), "/usr/bin/ingot", "usage", "backfill", "--config", "/etc/ingot/config.yaml"), flags...)
		out, errOut, err := s.Exec(ctx, "ingot", args...)
		require.NoError(t, err, "ingot usage backfill (stderr=%s)", errOut)
		lines := strings.Split(strings.TrimSpace(out), "\n")
		require.Len(t, lines, 1, "one line for the one bucket:\n%s", out)
		var l line
		require.NoError(t, json.Unmarshal([]byte(lines[0]), &l), "parse %s", lines[0])
		return l
	}
	key := []string{"AWS_ACCESS_KEY_ID=" + accessKey, "AWS_SECRET_ACCESS_KEY=" + secretKey}

	withoutKey := backfill(nil, "--apply")
	require.True(t, strings.HasPrefix(withoutKey.Outcome, "skipped:"), "without a key the retired blocks cannot be read: %+v", withoutKey)
	require.Equal(t, "dry-run", backfill(key).Outcome, "without --apply")
	require.NotEqual(t, listed(), held(), "neither run changed the totals")

	require.Equal(t, "applied", backfill(key, "--apply").Outcome)
	require.Equal(t, listed(), held(), "the backfilled totals against what S3 lists")
	require.Equal(t, line{Outcome: "up-to-date"}, backfill(key, "--apply"), "a second run")
}
