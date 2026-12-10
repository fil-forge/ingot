package s3frontend

import (
	"bytes"
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/stretchr/testify/require"
)

// A bucket counts its stored bytes as AWS bills them: the size of every
// version from its commit until it is removed, and of every part of a
// multipart upload in progress, never the bytes its blobs or pieces take on
// the network. It keeps them as two totals, the bytes it has gained and the
// bytes it has lost, beside its object totals (objectcount_test.go).

// wantBytes asserts how many bytes the bucket has gained and lost.
func wantBytes(t *testing.T, mem *testStore, added, removed int64, msg string) {
	t.Helper()
	gotAdded, gotRemoved := mem.byteTotals(t, "bk")
	require.Equal(t, [2]int64{added, removed}, [2]int64{gotAdded, gotRemoved}, "bytes gained and lost: %s", msg)
}

func TestPutCountsTheObjectsSize(t *testing.T) {
	b, mem := newCountingBackend(t)

	putObjV(t, b, "a", make([]byte, 1000))

	wantBytes(t, mem, 1000, 0, "one version of 1000 bytes")
}

func TestOverwriteUnversionedRemovesTheReplacedSize(t *testing.T) {
	b, mem := newCountingBackend(t)

	putObjV(t, b, "a", make([]byte, 1000))
	putObjV(t, b, "a", make([]byte, 500))

	wantBytes(t, mem, 1500, 1000, "the replaced 1000 bytes are removed")
}

func TestOverwriteVersionedKeepsBothSizes(t *testing.T) {
	b, mem := newCountingBackend(t)
	setVersioning(t, b, types.BucketVersioningStatusEnabled)

	putObjV(t, b, "a", make([]byte, 1000))
	putObjV(t, b, "a", make([]byte, 3000))

	wantBytes(t, mem, 4000, 0, "the noncurrent version is still stored")
}

func TestDeleteMarkerAddsNoBytes(t *testing.T) {
	b, mem := newCountingBackend(t)
	setVersioning(t, b, types.BucketVersioningStatusEnabled)

	putObjV(t, b, "a", make([]byte, 1000))
	_, err := deleteObjV(t, b, "a", "")
	require.NoError(t, err, "DeleteObject")

	wantBytes(t, mem, 1000, 0, "a delete marker holds nothing")
}

func TestUnversionedDeleteRemovesTheObjectsSize(t *testing.T) {
	b, mem := newCountingBackend(t)

	putObjV(t, b, "a", make([]byte, 1000))
	_, err := deleteObjV(t, b, "a", "")
	require.NoError(t, err, "DeleteObject")

	wantBytes(t, mem, 1000, 1000, "the key is gone")
}

func TestVersionScopedDeleteRemovesThatVersionsSize(t *testing.T) {
	b, mem := newCountingBackend(t)
	setVersioning(t, b, types.BucketVersioningStatusEnabled)

	first := putObjV(t, b, "a", make([]byte, 1000))
	putObjV(t, b, "a", make([]byte, 3000))
	_, err := deleteObjV(t, b, "a", first.VersionID)
	require.NoError(t, err, "DeleteObject(versionId)")

	wantBytes(t, mem, 4000, 1000, "the first version is gone")
}

func TestSuspendedWriteRemovesTheNullVersionItReplaces(t *testing.T) {
	b, mem := newCountingBackend(t)
	setVersioning(t, b, types.BucketVersioningStatusEnabled)
	putObjV(t, b, "a", make([]byte, 1000))
	setVersioning(t, b, types.BucketVersioningStatusSuspended)

	putObjV(t, b, "a", make([]byte, 2000))
	putObjV(t, b, "a", make([]byte, 700))
	wantBytes(t, mem, 3700, 2000, "the 700-byte null version replaced the 2000-byte one")

	_, err := deleteObjV(t, b, "a", "")
	require.NoError(t, err, "DeleteObject")
	wantBytes(t, mem, 3700, 2700, "the null delete marker replaced the 700-byte null version")
}

// A part number uploaded again keeps the object count but changes the bytes:
// the new part's size is added and the replaced part's removed.
func TestMultipartPartsCountTheirSizeUntilTheUploadEnds(t *testing.T) {
	b, mem := newCountingBackend(t)
	const mib = 1024 * 1024

	uploadID := mpCreate(t, b, "big", "", "")
	_, err := mpUploadPart(t, b, "big", uploadID, 1, make([]byte, 5*mib), nil)
	require.NoError(t, err)
	_, err = mpUploadPart(t, b, "big", uploadID, 2, make([]byte, 5*mib), nil)
	require.NoError(t, err)
	p1, err := mpUploadPart(t, b, "big", uploadID, 1, bytes.Repeat([]byte("a"), 6*mib), nil)
	require.NoError(t, err)
	wantBytes(t, mem, 16*mib, 5*mib, "part 1 replaced at a new size")

	p3, err := mpUploadPart(t, b, "big", uploadID, 3, make([]byte, 1024), nil)
	require.NoError(t, err)

	one, three := int32(1), int32(3)
	parts := []types.CompletedPart{{PartNumber: &one, ETag: p1.ETag}, {PartNumber: &three, ETag: p3.ETag}}
	_, err = mpComplete(t, b, "big", uploadID, parts, nil)
	require.NoError(t, err)
	// Complete removes all three parts, part 2 left out included, and adds the object of parts 1 and 3.
	wantBytes(t, mem, 16*mib+1024+6*mib+1024, 5*mib+11*mib+1024, "one object of parts 1 and 3")

	_, err = mpComplete(t, b, "big", uploadID, parts, nil)
	require.NoError(t, err)
	wantBytes(t, mem, 16*mib+1024+6*mib+1024, 5*mib+11*mib+1024, "a repeated Complete counts nothing more")
}

func TestAbortedMultipartPartsStopCountingTheirSize(t *testing.T) {
	b, mem := newCountingBackend(t)
	const mib = 1024 * 1024

	uploadID := mpCreate(t, b, "big", "", "")
	_, err := mpUploadPart(t, b, "big", uploadID, 1, make([]byte, 5*mib), nil)
	require.NoError(t, err)
	_, err = mpUploadPart(t, b, "big", uploadID, 2, make([]byte, 1024), nil)
	require.NoError(t, err)

	bucket, key := "bk", "big"
	require.NoError(t, b.AbortMultipartUpload(context.Background(), &s3.AbortMultipartUploadInput{
		Bucket: &bucket, Key: &key, UploadId: &uploadID,
	}))
	wantBytes(t, mem, 5*mib+1024, 5*mib+1024, "the parts went with the upload")
}

func TestStoredBytesAreKeptByTheHourForTheReport(t *testing.T) {
	b, mem := newCountingBackend(t)

	putObjV(t, b, "a", make([]byte, 1000))
	putObjV(t, b, "a", make([]byte, 400))

	due, err := mem.DueObjects(context.Background(), 10)
	require.NoError(t, err)
	require.NotEmpty(t, due)
	last := due[len(due)-1]
	require.Equal(t, [2]int64{1400, 1000}, [2]int64{last.BytesAdded, last.BytesRemoved})
}
