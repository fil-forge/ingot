package s3frontend

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/stretchr/testify/require"
)

// countAtRoot counts the versions of bucket bk's catalog at its root.
func countAtRoot(t *testing.T, b *Backend) VersionTotals {
	t.Helper()
	ctx := context.Background()
	st, err := b.reg.Get(ctx, "bk")
	require.NoError(t, err, "registry get")
	got, err := CountVersions(ctx, b.read, st.Space, st.Root)
	require.NoError(t, err, "CountVersions")
	return got
}

func TestCountVersionsFindsWhatTheBucketsTotalsHold(t *testing.T) {
	b, mem := newCountingBackend(t)
	const mib = 1024 * 1024

	putObjV(t, b, "plain", make([]byte, 1000))
	putObjV(t, b, "plain", make([]byte, 700)) // replaces the null version
	putObjV(t, b, "gone", make([]byte, 300))
	_, err := deleteObjV(t, b, "gone", "")
	require.NoError(t, err, "DeleteObject unversioned")

	setVersioning(t, b, types.BucketVersioningStatusEnabled)
	first := putObjV(t, b, "kept", make([]byte, 2000))
	putObjV(t, b, "kept", make([]byte, 3000))
	putObjV(t, b, "kept", make([]byte, 4000))
	_, err = deleteObjV(t, b, "kept", first.VersionID)
	require.NoError(t, err, "DeleteObject of one version")
	_, err = deleteObjV(t, b, "plain", "") // a delete marker over the null version
	require.NoError(t, err, "DeleteObject versioned")

	setVersioning(t, b, types.BucketVersioningStatusSuspended)
	putObjV(t, b, "kept", make([]byte, 500)) // a null version, current

	uploadID := mpCreate(t, b, "big", "", "")
	p1, err := mpUploadPart(t, b, "big", uploadID, 1, make([]byte, 5*mib), nil)
	require.NoError(t, err, "UploadPart 1")
	p2, err := mpUploadPart(t, b, "big", uploadID, 2, make([]byte, 1024), nil)
	require.NoError(t, err, "UploadPart 2")
	one, two := int32(1), int32(2)
	_, err = mpComplete(t, b, "big", uploadID, []types.CompletedPart{{PartNumber: &one, ETag: p1.ETag}, {PartNumber: &two, ETag: p2.ETag}}, nil)
	require.NoError(t, err, "Complete")

	objectsAdded, objectsRemoved := mem.objectTotals(t, "bk")
	bytesAdded, bytesRemoved := mem.byteTotals(t, "bk")
	require.Equal(t,
		VersionTotals{Objects: objectsAdded - objectsRemoved, Bytes: bytesAdded - bytesRemoved},
		countAtRoot(t, b))
}

func TestCountVersionsFindsNothingInAnEmptyBucket(t *testing.T) {
	b, _ := newCountingBackend(t)

	require.Equal(t, VersionTotals{}, countAtRoot(t, b))
}
