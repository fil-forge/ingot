package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/fil-forge/ucantone/did"
	block "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"

	"github.com/fil-forge/ingot/bucket"
	"github.com/fil-forge/ingot/internal/pgtest"
	"github.com/fil-forge/ingot/registry"
	"github.com/fil-forge/ingot/s3frontend"
)

// backfillFixture is a bucket the gateway counted for a while after it
// already held data: its totals hold one object of 200 bytes, and an upload
// in progress holds one part of 50 bytes, counted too.
type backfillFixture struct {
	pool  *pgxpool.Pool
	dsn   string
	space did.DID
	root  cid.Cid
}

func newBackfillFixture(t *testing.T) *backfillFixture {
	t.Helper()
	ctx := context.Background()
	pool, dsn := pgtest.NewWithDSN(t)
	reg := registry.NewPostgres(pool)
	space, err := did.Parse("did:web:any-space.example")
	require.NoError(t, err)
	require.NoError(t, reg.Create(ctx, "any-bucket", space, registry.CreateState{Tenant: space}), "Create")
	root := cborBlock(t, "any-root").Cid()
	_, err = pool.Exec(ctx, `UPDATE ingot.buckets SET root_cid = $1 WHERE name = 'any-bucket'`, root.Bytes())
	require.NoError(t, err, "set the root")
	f := &backfillFixture{pool: pool, dsn: dsn, space: space, root: root}
	f.count(t, registry.UsageChange{ObjectsAdded: 2, ObjectsRemoved: 1, BytesAdded: 300, BytesRemoved: 100})

	require.NoError(t, reg.CreateSession(ctx, registry.MultipartSession{
		UploadID: "any-upload", Bucket: "any-bucket", ObjectKey: "any-key", Space: space,
	}), "CreateSession")
	digest, err := multihash.Sum([]byte("any-part"), multihash.SHA2_256, -1)
	require.NoError(t, err)
	w, err := reg.PartWrites(ctx, registry.MultipartPart{
		UploadID: "any-upload", PartNumber: 1, Size: 50, ETagMD5: make([]byte, 16),
		BlobDigests: []multihash.Multihash{digest}, SpanLengths: []int64{50},
	}, nil)
	require.NoError(t, err, "PartWrites")
	for _, st := range append(w.Guards, w.Statements...) {
		_, err := pool.Exec(ctx, st.SQL, st.Args...)
		require.NoError(t, err, "write the part")
	}
	return f
}

// count adds c to the bucket's totals, as a commit does.
func (f *backfillFixture) count(t *testing.T, c registry.UsageChange) {
	t.Helper()
	for _, st := range registry.SpaceObjectCountWrites(f.space, c) {
		_, err := f.pool.Exec(context.Background(), st.SQL, st.Args...)
		require.NoError(t, err, "count")
	}
}

// held is what the bucket's totals say it holds: objects, then bytes.
func (f *backfillFixture) held(t *testing.T) [2]int64 {
	t.Helper()
	var objects, bytes int64
	require.NoError(t, f.pool.QueryRow(context.Background(),
		`SELECT objects_added - objects_removed, bytes_added - bytes_removed FROM ingot.buckets WHERE space = $1`,
		f.space.String()).Scan(&objects, &bytes), "read the totals")
	return [2]int64{objects, bytes}
}

// walkFinding returns a walk that finds totals in any catalog.
func walkFinding(totals s3frontend.VersionTotals) catalogWalk {
	return func(context.Context, string, did.DID, cid.Cid) (s3frontend.VersionTotals, error) { return totals, nil }
}

// backfill runs the command's work and returns its lines.
func (f *backfillFixture) backfill(t *testing.T, walk catalogWalk, apply bool) []backfillLine {
	t.Helper()
	var out bytes.Buffer
	require.NoError(t, usageBackfill(context.Background(), f.pool, walk, apply, &out), "usageBackfill")
	var lines []backfillLine
	dec := json.NewDecoder(&out)
	for dec.More() {
		var l backfillLine
		require.NoError(t, dec.Decode(&l), "decode a line")
		lines = append(lines, l)
	}
	return lines
}

// catalogHolds is what the fixture's catalog holds at its root: four
// versions of 1000 bytes in all.
var catalogHolds = s3frontend.VersionTotals{Objects: 4, Bytes: 1000}

func TestUsageBackfillAddsWhatTheTotalsMissed(t *testing.T) {
	f := newBackfillFixture(t)

	lines := f.backfill(t, walkFinding(catalogHolds), true)

	require.Equal(t, [2]int64{4 + 1, 1000 + 50}, f.held(t), "the catalog's versions and the open part")
	require.Equal(t, []backfillLine{{
		Space: f.space.String(), Outcome: "applied",
		WalkedObjects: 4, WalkedBytes: 1000, OpenParts: 1, OpenPartBytes: 50,
		CountedObjects: 2, CountedBytes: 250, ObjectsAdded: 3, BytesAdded: 800,
	}}, lines)
}

func TestUsageBackfillCountsAChangeDuringTheWalkOnce(t *testing.T) {
	f := newBackfillFixture(t)
	walk := func(context.Context, string, did.DID, cid.Cid) (s3frontend.VersionTotals, error) {
		f.count(t, registry.UsageChange{ObjectsAdded: 1, BytesAdded: 70}) // an upload after the snapshot
		return catalogHolds, nil
	}

	f.backfill(t, walk, true)

	require.Equal(t, [2]int64{4 + 1 + 1, 1000 + 50 + 70}, f.held(t))
}

func TestUsageBackfillChangesNothingOnASecondRun(t *testing.T) {
	f := newBackfillFixture(t)
	f.backfill(t, walkFinding(catalogHolds), true)

	lines := f.backfill(t, walkFinding(catalogHolds), true)

	require.Equal(t, [2]int64{4 + 1, 1000 + 50}, f.held(t))
	require.Equal(t, "up-to-date", lines[0].Outcome)
}

func TestUsageBackfillWritesNothingWithoutApply(t *testing.T) {
	f := newBackfillFixture(t)

	lines := f.backfill(t, walkFinding(catalogHolds), false)

	require.Equal(t, [2]int64{2, 250}, f.held(t))
	require.Equal(t, "dry-run", lines[0].Outcome)
}

func TestUsageBackfillSkipsABucketWhoseCatalogCannotBeRead(t *testing.T) {
	f := newBackfillFixture(t)
	walk := func(context.Context, string, did.DID, cid.Cid) (s3frontend.VersionTotals, error) {
		return s3frontend.VersionTotals{}, errMissingBlock
	}

	lines := f.backfill(t, walk, true)

	require.Equal(t, [2]int64{2, 250}, f.held(t))
	require.Equal(t, "skipped: "+errMissingBlock.Error(), lines[0].Outcome)
}

func TestUsageBackfillSkipsABucketWhoseTotalsCountMoreThanItsCatalog(t *testing.T) {
	f := newBackfillFixture(t)

	lines := f.backfill(t, walkFinding(s3frontend.VersionTotals{Objects: 0, Bytes: 10}), true)

	require.Equal(t, [2]int64{2, 250}, f.held(t))
	require.Equal(t, "skipped: the totals count more than the catalog holds", lines[0].Outcome)
}

func TestUsageBackfillWalksEachBucketAtItsSnapshotRoot(t *testing.T) {
	f := newBackfillFixture(t)
	type walked struct {
		bucket string
		space  did.DID
		root   cid.Cid
	}
	var got []walked
	walk := func(_ context.Context, bucket string, space did.DID, root cid.Cid) (s3frontend.VersionTotals, error) {
		got = append(got, walked{bucket, space, root})
		return catalogHolds, nil
	}

	f.backfill(t, walk, false)

	require.Equal(t, []walked{{"any-bucket", f.space, f.root}}, got)
}

func TestUsageBackfillLeavesTheNewTotalsDueForTheReport(t *testing.T) {
	f := newBackfillFixture(t)

	f.backfill(t, walkFinding(catalogHolds), true)

	var objects, bytes int64
	require.NoError(t, f.pool.QueryRow(context.Background(), `
		SELECT added - removed, bytes_added - bytes_removed FROM ingot.object_usage
		 WHERE space = $1 AND (added <> added_reported OR bytes_added <> bytes_added_reported)
		 ORDER BY hour DESC LIMIT 1`, f.space.String()).Scan(&objects, &bytes), "read the hour's row")
	require.Equal(t, [2]int64{4 + 1, 1000 + 50}, [2]int64{objects, bytes})
}

func TestCatalogReaderReadsABlockFromTheSegmentHoldingIt(t *testing.T) {
	ctx := context.Background()
	b := cborBlock(t, "any-block")
	r := &catalogReader{blocks: map[cid.Cid]block.Block{}, fetch: func(context.Context, cid.Cid) ([]block.Block, error) {
		return []block.Block{b}, nil
	}}

	var got bucket.ObjectValue
	err := r.Get(ctx, did.Undef, b.Cid(), &got)

	// The block is no value block, so its decode fails; it was found.
	require.False(t, errors.Is(err, errMissingBlock), "the block was fetched: %v", err)
}

func TestCatalogReaderRefusesABlockNoSegmentHolds(t *testing.T) {
	r := &catalogReader{blocks: map[cid.Cid]block.Block{}}

	var got bucket.ObjectValue
	err := r.Get(context.Background(), did.Undef, cborBlock(t, "any-block").Cid(), &got)

	require.ErrorIs(t, err, errMissingBlock)
}

func TestUsageBackfillAppliesThroughAPoolOfOneConnection(t *testing.T) {
	f := newBackfillFixture(t)
	cfg, err := pgxpool.ParseConfig(f.dsn)
	require.NoError(t, err)
	cfg.MaxConns = 1 // as pool_max_conns=1 in postgres_dsn
	one, err := pgxpool.NewWithConfig(context.Background(), cfg)
	require.NoError(t, err)
	t.Cleanup(one.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = usageBackfill(ctx, one, walkFinding(catalogHolds), true, io.Discard)

	require.NoError(t, err)
	require.Equal(t, [2]int64{4 + 1, 1000 + 50}, f.held(t))
}
