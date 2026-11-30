package s3frontend

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/fil-forge/versitygw/s3response"
	"github.com/gofiber/fiber/v3"
	"github.com/stretchr/testify/require"

	"github.com/fil-forge/ingot/internal/tracing"
)

// TestPutObjectCountsCatalogReadsOnRequest: the catalog blocks a PutObject
// reads to commit into a bucket that already has objects are counted on its
// request, where the request metrics' catalog network reads come from.
func TestPutObjectCountsCatalogReadsOnRequest(t *testing.T) {
	b, _ := newSweepBackend(t)
	bucket := sweepBucket
	body := bytes.Repeat([]byte{'a'}, 100)

	app := fiber.New()
	app.Use(tracing.Middleware())
	var reads int64
	app.Put("/:key", func(c fiber.Ctx) error {
		key := c.Params("key")
		_, err := b.PutObject(c.RequestCtx(), s3response.PutObjectInput{Bucket: &bucket, Key: &key, Body: bytes.NewReader(body), ContentLength: byteLen(body)})
		if err != nil {
			return err
		}
		reads = 0
		for _, src := range []tracing.ReadSource{tracing.BlockLocal, tracing.BlockLog, tracing.BlockCache, tracing.BlockNetwork} {
			reads += tracing.Reads(c.RequestCtx(), src)
		}
		return c.SendStatus(http.StatusOK)
	})
	put := func(key string) int64 {
		t.Helper()
		res, err := app.Test(httptest.NewRequest(http.MethodPut, "/"+key, nil))
		require.NoError(t, err, "PUT %s", key)
		require.Equal(t, http.StatusOK, res.StatusCode, "PUT %s", key)
		return reads
	}
	put("first")
	// The bucket's MST now has a root, which the second commit reads.
	require.Positive(t, put("second"), "catalog reads counted on the second PUT's request")
}
