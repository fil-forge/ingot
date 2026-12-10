//go:build itest

package itest

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/fil-forge/smelt/pkg/stack"
	"github.com/stretchr/testify/require"
)

// TestForgeStoredBytes proves the stored bytes the gateway reports for
// billing: a bucket's bytes are the sizes S3 lists for its versions and its
// uploads' parts, whatever Forge holds for them, and the report carrying them
// is acknowledged by the auth service. The stack reports every two seconds.
func TestForgeStoredBytes(t *testing.T) {
	s, endpoint := forgeStack(t, withFastUsageReports())
	testStoredBytes(t, s, endpoint)
}

// withFastUsageReports reports usage every two seconds rather than every ten
// minutes, so a test sees its report acknowledged.
func withFastUsageReports() stack.Option {
	return stack.WithServiceEnv("ingot", map[string]string{"INGOT_USAGE_REPORT_INTERVAL": "2s"})
}

// testStoredBytes runs the stored bytes scenario on a stack that reports usage
// every few seconds.
func testStoredBytes(t *testing.T, s *stack.Stack, endpoint string) {
	ctx := t.Context()
	accessKey, secretKey := hiltProvisionTenant(t, ctx, s, "storedbytes")
	c := bigObjectClient(t, endpoint, accessKey, secretKey)

	const bucket = "stored-bytes"
	_, err := c.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err, "create bucket")
	space := bucketSpace(t, ctx, s, bucket)
	put := func(key string, size int) {
		t.Helper()
		_, err := c.PutObject(ctx, &s3.PutObjectInput{
			Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(patternBytes(size)),
		})
		require.NoError(t, err, "put %s (%d bytes)", key, size)
	}
	// stored is what S3 lists: every version and delete marker, and every
	// part of each upload in progress.
	stored := func() int64 {
		t.Helper()
		var n int64
		v, err := c.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: aws.String(bucket)})
		require.NoError(t, err, "list versions")
		for _, o := range v.Versions {
			n += aws.ToInt64(o.Size)
		}
		u, err := c.ListMultipartUploads(ctx, &s3.ListMultipartUploadsInput{Bucket: aws.String(bucket)})
		require.NoError(t, err, "list uploads")
		for _, up := range u.Uploads {
			p, err := c.ListParts(ctx, &s3.ListPartsInput{Bucket: aws.String(bucket), Key: up.Key, UploadId: up.UploadId})
			require.NoError(t, err, "list parts")
			for _, part := range p.Parts {
				n += aws.ToInt64(part.Size)
			}
		}
		return n
	}
	want := func(stage string) {
		t.Helper()
		added, removed := bucketBytes(t, ctx, s, bucket)
		require.Equal(t, stored(), added-removed, "%s: the bucket counts %d bytes added and %d removed", stage, added, removed)
		t.Logf("%s: %d bytes stored (%d added, %d removed)", stage, added-removed, added, removed)
	}

	// Unversioned: an overwrite and a delete take the replaced size away.
	put("small", 4<<10)
	put("large", 6<<20) // past the 5 MiB a coding region stripes from
	want("after two PUTs")
	put("small", 8<<10)
	want("after an overwrite")
	_, err = c.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String("small")})
	require.NoError(t, err, "delete small")
	want("after a delete")

	// Versioned: an overwrite keeps both sizes, a delete marker adds none, and
	// deleting a version takes its size away.
	_, err = c.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{
		Bucket: aws.String(bucket), VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled},
	})
	require.NoError(t, err, "enable versioning")
	put("v", 3<<10)
	put("v", 5<<10)
	want("after a versioned overwrite")
	_, err = c.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String("v")})
	require.NoError(t, err, "delete v")
	want("after a delete marker")
	v, err := c.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: aws.String(bucket), Prefix: aws.String("v")})
	require.NoError(t, err, "list versions of v")
	require.NotEmpty(t, v.Versions, "v has no versions")
	_, err = c.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String("v"), VersionId: v.Versions[0].VersionId})
	require.NoError(t, err, "delete a version of v")
	want("after deleting a version")

	// Multipart: parts count while the upload is open, a replaced part counts
	// its new size, and Complete counts the object instead.
	mp, err := c.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String("mp")})
	require.NoError(t, err, "create upload")
	part := func(n int32, size int) types.CompletedPart {
		t.Helper()
		out, err := c.UploadPart(ctx, &s3.UploadPartInput{
			Bucket: aws.String(bucket), Key: aws.String("mp"), UploadId: mp.UploadId,
			PartNumber: aws.Int32(n), Body: bytes.NewReader(patternBytes(size)),
		})
		require.NoError(t, err, "upload part %d (%d bytes)", n, size)
		return types.CompletedPart{PartNumber: aws.Int32(n), ETag: out.ETag}
	}
	part(1, 5<<20)
	p2 := part(2, 1<<10)
	want("with two parts uploaded")
	p1 := part(1, 6<<20)
	want("with part 1 uploaded again")
	_, err = c.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket: aws.String(bucket), Key: aws.String("mp"), UploadId: mp.UploadId,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: []types.CompletedPart{p1, p2}},
	})
	require.NoError(t, err, "complete upload")
	want("after Complete")

	// An aborted upload's parts stop counting.
	ab, err := c.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String("aborted")})
	require.NoError(t, err, "create upload to abort")
	_, err = c.UploadPart(ctx, &s3.UploadPartInput{
		Bucket: aws.String(bucket), Key: aws.String("aborted"), UploadId: ab.UploadId,
		PartNumber: aws.Int32(1), Body: bytes.NewReader(patternBytes(2 << 10)),
	})
	require.NoError(t, err, "upload a part to abort")
	want("with a part to abort")
	_, err = c.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String("aborted"), UploadId: ab.UploadId})
	require.NoError(t, err, "abort upload")
	want("after Abort")

	// The space's latest hour holds the bucket's totals, and the auth service
	// acknowledges them.
	added, removed := bucketBytes(t, ctx, s, bucket)
	wantRow := fmt.Sprintf("%d %d %d %d", added, removed, added, removed)
	q := fmt.Sprintf("SELECT bytes_added || ' ' || bytes_removed || ' ' || bytes_added_reported || ' ' || bytes_removed_reported"+
		" FROM ingot.object_usage WHERE space = '%s' ORDER BY hour DESC LIMIT 1", space)
	var got string
	require.Eventually(t, func() bool {
		got = ingotSQL(t, ctx, s, q)
		return got == wantRow
	}, time.Minute, time.Second, "the space's latest hour, as added removed added_reported removed_reported")
	t.Logf("reported and acknowledged: %s", got)
}

// bucketBytes returns the bytes the bucket has gained and lost.
func bucketBytes(t *testing.T, ctx context.Context, s *stack.Stack, bucket string) (added, removed int64) {
	t.Helper()
	row := ingotSQL(t, ctx, s, fmt.Sprintf("SELECT bytes_added || ' ' || bytes_removed FROM ingot.buckets WHERE name = '%s'", bucket))
	_, err := fmt.Sscan(row, &added, &removed)
	require.NoError(t, err, "parse the bucket's byte totals %q", row)
	return added, removed
}

