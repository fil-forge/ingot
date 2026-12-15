//go:build itest

package itest

import (
	"bytes"
	"net/http"
	"slices"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/stretchr/testify/require"
)

// TestForgeRoutePermissions proves, through the real hilt, that a request
// with a subresource is authorized as the operation the gateway performs:
//
//   - a key holding s3:CreateBucket but none of the configuration
//     permissions is refused PutBucketVersioning and DeleteObjects on an
//     existing bucket, since each is authorized on its own permission and
//     against that bucket's scope;
//   - DeleteObjects is authorized on s3:DeleteObject, and a batch with an
//     entry naming a version is refused as a whole, nothing in it deleted,
//     unless the key also holds s3:DeleteObjectVersion: hilt decides the
//     request on its body, where S3 would refuse the entry alone.
//
// Each denied key first makes an allowed request, so the second attempt at a
// denial runs against ingot's caches and the local fast path must refuse
// what hilt refuses.
//
//	go test -tags itest ./itest -run TestForgeRoutePermissions -v -timeout 900s
func TestForgeRoutePermissions(t *testing.T) {
	ctx := t.Context()
	s, endpoint := sharedForgeStack(t)
	const tenant, bucket = "route-perms", "versioned"
	accessKey, secretKey := hiltProvisionTenant(t, ctx, s, tenant)
	full := sdkClient(forgeS3Conf(endpoint, accessKey, secretKey))
	_, err := full.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err, "CreateBucket")
	_, err = full.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{
		Bucket:                  aws.String(bucket),
		VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled},
	})
	require.NoError(t, err, "PutBucketVersioning with the permission")
	put := func(key string) string {
		t.Helper()
		out, err := full.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(patternBytes(1 << 10))})
		require.NoError(t, err, "PutObject %q", key)
		return aws.ToString(out.VersionId)
	}
	client := func(name string, permissions []string) *s3.Client {
		ak, sk := hiltCreateAccessKey(t, ctx, s, tenant, name, permissions, nil)
		return sdkClient(forgeS3Conf(endpoint, ak, sk))
	}
	denied := func(t *testing.T, what string, do func() error) {
		t.Helper()
		for attempt := 1; attempt <= 2; attempt++ {
			code, status := apiErrorOf(t, do())
			require.Equal(t, "AccessDenied", code, "%s (attempt %d): %s/%d", what, attempt, code, status)
			require.Equal(t, http.StatusForbidden, status, "%s (attempt %d): %s/%d", what, attempt, code, status)
		}
	}
	deleteObjects := func(c *s3.Client, ids ...types.ObjectIdentifier) (*s3.DeleteObjectsOutput, error) {
		return c.DeleteObjects(ctx, &s3.DeleteObjectsInput{Bucket: aws.String(bucket), Delete: &types.Delete{Objects: ids}})
	}

	t.Run("bucket create does not reach an existing bucket", func(t *testing.T) {
		creator := client("creator", []string{"s3:CreateBucket", "s3:ListAllMyBuckets"})
		_, err := creator.ListBuckets(ctx, &s3.ListBucketsInput{})
		require.NoError(t, err, "ListBuckets")
		denied(t, "create-only key suspending versioning", func() error {
			_, err := creator.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{
				Bucket:                  aws.String(bucket),
				VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusSuspended},
			})
			return err
		})
		denied(t, "create-only key deleting objects", func() error {
			_, err := deleteObjects(creator, types.ObjectIdentifier{Key: aws.String("any")})
			return err
		})
	})

	// The CORS writes are authorized on s3:PutBucketCORS, not on the read or
	// on CreateBucket.
	t.Run("the CORS writes need the CORS write permission", func(t *testing.T) {
		reader := client("cors-reader", []string{"s3:CreateBucket", "s3:GetBucketCORS"})
		if _, err := reader.GetBucketCors(ctx, &s3.GetBucketCorsInput{Bucket: aws.String(bucket)}); err != nil {
			// The gateway-wide document, or NoSuchCORSConfiguration when the
			// stack runs without one: either way the read was authorized.
			code, _ := apiErrorOf(t, err)
			require.Equal(t, "NoSuchCORSConfiguration", code, "GetBucketCors with the read permission: %v", err)
		}
		rule := types.CORSRule{AllowedOrigins: []string{"https://app.example"}, AllowedMethods: []string{"GET"}}
		denied(t, "read-only key writing CORS", func() error {
			_, err := reader.PutBucketCors(ctx, &s3.PutBucketCorsInput{
				Bucket: aws.String(bucket), CORSConfiguration: &types.CORSConfiguration{CORSRules: []types.CORSRule{rule}},
			})
			return err
		})
		denied(t, "read-only key deleting CORS", func() error {
			_, err := reader.DeleteBucketCors(ctx, &s3.DeleteBucketCorsInput{Bucket: aws.String(bucket)})
			return err
		})
		writer := client("cors-writer", []string{"s3:PutBucketCORS"})
		_, err := writer.PutBucketCors(ctx, &s3.PutBucketCorsInput{
			Bucket: aws.String(bucket), CORSConfiguration: &types.CORSConfiguration{CORSRules: []types.CORSRule{rule}},
		})
		require.NoError(t, err, "PutBucketCors with the write permission")
		_, err = writer.DeleteBucketCors(ctx, &s3.DeleteBucketCorsInput{Bucket: aws.String(bucket)})
		require.NoError(t, err, "DeleteBucketCors with the write permission")
	})

	t.Run("an entry naming a version needs the version permission", func(t *testing.T) {
		withoutVersion := slices.DeleteFunc(slices.Clone(hiltAllPermissions), func(p string) bool { return p == "s3:DeleteObjectVersion" })
		deleter := client("deleter", withoutVersion)
		v1 := put("kept")
		put("marked")
		// An allowed request first, so the key's action set and chains are
		// cached and the second denial below runs against them.
		_, err := deleteObjects(deleter, types.ObjectIdentifier{Key: aws.String("probe")})
		require.NoError(t, err, "priming DeleteObjects with s3:DeleteObject")

		// The mixed batch is refused as a whole, once through hilt and once
		// against the caches, with nothing in it deleted.
		denied(t, "delete-only key naming a version", func() error {
			_, err := deleteObjects(deleter,
				types.ObjectIdentifier{Key: aws.String("kept"), VersionId: aws.String(v1)},
				types.ObjectIdentifier{Key: aws.String("marked")},
			)
			return err
		})
		_, err = full.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String("kept"), VersionId: aws.String(v1)})
		require.NoError(t, err, "refused version is gone")
		_, err = full.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String("marked")})
		require.NoError(t, err, "\"marked\" was deleted by a refused batch")

		// The plain batch is authorized on s3:DeleteObject alone.
		out, err := deleteObjects(deleter, types.ObjectIdentifier{Key: aws.String("marked")})
		require.NoError(t, err, "DeleteObjects with s3:DeleteObject")
		require.Empty(t, out.Errors, "result = deleted %+v, errors %+v; want a delete marker for \"marked\"", out.Deleted, out.Errors)
		require.Len(t, out.Deleted, 1, "result = deleted %+v, errors %+v; want a delete marker for \"marked\"", out.Deleted, out.Errors)
		require.Equal(t, "marked", aws.ToString(out.Deleted[0].Key), "result = deleted %+v, errors %+v; want a delete marker for \"marked\"", out.Deleted, out.Errors)
		require.True(t, aws.ToBool(out.Deleted[0].DeleteMarker), "result = deleted %+v, errors %+v; want a delete marker for \"marked\"", out.Deleted, out.Errors)

		versionDeleter := client("version-deleter", []string{"s3:DeleteObject", "s3:DeleteObjectVersion"})
		out, err = deleteObjects(versionDeleter, types.ObjectIdentifier{Key: aws.String("kept"), VersionId: aws.String(v1)})
		require.NoError(t, err, "DeleteObjects with s3:DeleteObjectVersion")
		require.Empty(t, out.Errors, "result = deleted %+v, errors %+v", out.Deleted, out.Errors)
		require.Len(t, out.Deleted, 1, "result = deleted %+v, errors %+v", out.Deleted, out.Errors)
		require.Equal(t, v1, aws.ToString(out.Deleted[0].VersionId), "result = deleted %+v, errors %+v", out.Deleted, out.Errors)
	})
}
