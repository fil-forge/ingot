package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/fil-forge/ucantone/did"
	block "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/spf13/cobra"
	cbg "github.com/whyrusleeping/cbor-gen"

	"github.com/fil-forge/ingot"
	"github.com/fil-forge/ingot/config"
	"github.com/fil-forge/ingot/logstore"
	"github.com/fil-forge/ingot/registry"
	"github.com/fil-forge/ingot/s3frontend"
)

func newUsageCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "usage",
		Short: "Maintain the buckets' usage totals",
	}
	cmd.AddCommand(newUsageBackfillCmd())
	return cmd
}

func newUsageBackfillCmd() *cobra.Command {
	var apply bool
	cmd := &cobra.Command{
		Use:   "backfill",
		Short: "Add what each bucket held before its totals were counted to its object and byte totals",
		Long: `Add to each bucket's object and byte totals what it held before they were
counted: a bucket that existed before them starts both at zero, so its totals
miss every version and part it held then.

The command snapshots every bucket's catalog root, its totals and its open
multipart parts in one statement, into a temporary table, so each row is one
consistent moment. It then walks each bucket's catalog at that root, reading
every manifest, and adds to the totals what the root and the parts hold less
what the totals had counted by then. Writes after the snapshot land on the
totals as they always do, so the gateway keeps serving throughout. A bucket
whose totals are right already gains nothing, so a second run changes
nothing.

It prints one JSON line per bucket, labeled by its space DID, and writes
nothing without --apply. A bucket whose catalog cannot be read in full is
skipped. Catalog blocks of retired segments are read from Forge with the
authority of the access key in AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY,
as catalog usage reads them; without it, or for a bucket the key may not
list, they cannot be read. The walk holds one bucket's catalog in memory at
a time.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(cfgFile)
			if err != nil {
				return err
			}
			if cfg.DataDir == "" || cfg.PostgresDSN == "" {
				return errors.New("usage backfill needs data_dir and postgres_dsn")
			}
			key, withKey, err := accessKeyFromEnv()
			if err != nil {
				return err
			}
			pool, err := openPool(cmd.Context(), cfg.PostgresDSN)
			if err != nil {
				return err
			}
			defer pool.Close()
			var segments segmentSource
			if withKey {
				if segments, err = newForgeSegments(*cfg, registry.NewPostgres(pool), key); err != nil {
					return err
				}
			}
			walk := walkCatalogs(ingot.SegmentsDir(cfg.DataDir), segments)
			return usageBackfill(cmd.Context(), pool, walk, apply, cmd.OutOrStdout())
		},
	}
	cmd.Flags().BoolVar(&apply, "apply", false, "add the differences to the totals; without it, only print them")
	return cmd
}

// catalogWalk counts what bucket's catalog at root holds.
type catalogWalk func(ctx context.Context, bucket string, space did.DID, root cid.Cid) (s3frontend.VersionTotals, error)

// walkCatalogs walks a bucket's catalog over its segments on disk under
// segmentsDir and, with segments, the shipped ones retired from it.
func walkCatalogs(segmentsDir string, segments segmentSource) catalogWalk {
	return func(ctx context.Context, bucket string, space did.DID, root cid.Cid) (s3frontend.VersionTotals, error) {
		blocks, _, err := logstore.LoadCatalogBlocks(segmentsDir, bucket)
		if err != nil {
			return s3frontend.VersionTotals{}, err
		}
		r := &catalogReader{blocks: blocks}
		if segments != nil {
			r.fetch = segments(bucket, space)
		}
		return s3frontend.CountVersions(ctx, r, space, root)
	}
}

// errMissingBlock is a catalog block neither the segments on disk nor
// Forge gave.
var errMissingBlock = errors.New("catalog block not found")

// catalogReader reads catalog blocks from a bucket's segments on disk, and
// from the shipped segment holding one they lack.
type catalogReader struct {
	blocks map[cid.Cid]block.Block
	fetch  logstore.FetchSegment
}

func (r *catalogReader) Get(ctx context.Context, _ did.DID, c cid.Cid, out any) error {
	b, ok := r.blocks[c]
	if !ok && r.fetch != nil {
		fetched, err := r.fetch(ctx, c)
		if err != nil {
			return fmt.Errorf("fetch the segment holding %s: %w", c, err)
		}
		for _, fb := range fetched {
			r.blocks[fb.Cid()] = fb
		}
		b, ok = r.blocks[c]
	}
	if !ok {
		return fmt.Errorf("%w: %s", errMissingBlock, c)
	}
	u, ok := out.(cbg.CBORUnmarshaler)
	if !ok {
		return fmt.Errorf("decode %s: %T is not a CBOR type", c, out)
	}
	return u.UnmarshalCBOR(bytes.NewReader(b.RawData()))
}

// backfillLine is one bucket's line of the report.
type backfillLine struct {
	Space string `json:"space"`
	// Outcome is applied, dry-run, up-to-date, or skipped with the reason.
	Outcome string `json:"outcome"`
	// WalkedObjects and WalkedBytes are the versions the catalog held at the
	// snapshot's root; OpenParts and OpenPartBytes the parts of the uploads
	// then in progress.
	WalkedObjects int64 `json:"walked_objects"`
	WalkedBytes   int64 `json:"walked_bytes"`
	OpenParts     int64 `json:"open_parts"`
	OpenPartBytes int64 `json:"open_part_bytes"`
	// CountedObjects and CountedBytes are what the totals held then.
	CountedObjects int64 `json:"counted_objects"`
	CountedBytes   int64 `json:"counted_bytes"`
	// ObjectsAdded and BytesAdded are the differences added to the totals.
	ObjectsAdded int64 `json:"objects_added"`
	BytesAdded   int64 `json:"bytes_added"`
}

// usageBackfill snapshots every bucket into a temporary table, walks each
// one's catalog at its snapshot root, and with apply adds what the totals
// missed, writing a line for each bucket to out.
func usageBackfill(ctx context.Context, pool *pgxpool.Pool, walk catalogWalk, apply bool, out io.Writer) error {
	// The temporary table lives on a connection of its own, outside the
	// pool, which the corrections and the Forge reads draw on meanwhile.
	conn, err := pgx.ConnectConfig(ctx, pool.Config().ConnConfig.Copy())
	if err != nil {
		return fmt.Errorf("connect for the snapshot: %w", err)
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	// One statement, so every row is one moment: a commit writes a bucket's
	// root with its totals, and a part's write and an upload's end change
	// the parts with them.
	if _, err := conn.Exec(ctx, `
		CREATE TEMP TABLE usage_backfill AS
		SELECT b.name AS bucket, b.space, b.root_cid,
		       b.objects_added - b.objects_removed AS counted_objects,
		       b.bytes_added - b.bytes_removed     AS counted_bytes,
		       coalesce(p.parts, 0)::bigint         AS open_parts,
		       coalesce(p.part_bytes, 0)::bigint    AS open_part_bytes,
		       NULL::bigint AS walked_objects, NULL::bigint AS walked_bytes, NULL::text AS outcome
		  FROM ingot.buckets b
		  LEFT JOIN (SELECT s.space, count(*) AS parts, sum(pt.size) AS part_bytes
		               FROM ingot.multipart_sessions s
		               JOIN ingot.multipart_parts pt USING (upload_id)
		              WHERE s.state = $1
		              GROUP BY s.space) p ON p.space = b.space`, registry.SessionOpen); err != nil {
		return fmt.Errorf("snapshot the buckets: %w", err)
	}

	type snapshot struct {
		bucket string
		line   backfillLine
		root   []byte
	}
	rows, err := conn.Query(ctx, `
		SELECT bucket, space, root_cid, counted_objects, counted_bytes, open_parts, open_part_bytes
		  FROM usage_backfill ORDER BY space`)
	if err != nil {
		return fmt.Errorf("read the snapshot: %w", err)
	}
	var buckets []snapshot
	for rows.Next() {
		var s snapshot
		if err := rows.Scan(&s.bucket, &s.line.Space, &s.root, &s.line.CountedObjects, &s.line.CountedBytes,
			&s.line.OpenParts, &s.line.OpenPartBytes); err != nil {
			rows.Close()
			return fmt.Errorf("read the snapshot: %w", err)
		}
		buckets = append(buckets, s)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read the snapshot: %w", err)
	}

	enc := json.NewEncoder(out)
	for _, s := range buckets {
		line := s.line
		line.Outcome = backfillBucket(ctx, pool, walk, s.bucket, s.root, &line, apply)
		if _, err := conn.Exec(ctx,
			`UPDATE usage_backfill SET walked_objects = $2, walked_bytes = $3, outcome = $4 WHERE space = $1`,
			line.Space, line.WalkedObjects, line.WalkedBytes, line.Outcome); err != nil {
			return fmt.Errorf("record bucket %s: %w", line.Space, err)
		}
		if err := enc.Encode(line); err != nil {
			return err
		}
	}
	return nil
}

// backfillBucket walks one bucket and, with apply, adds its differences,
// filling in line and returning its outcome. A bucket it cannot finish is
// skipped, never partly applied.
func backfillBucket(ctx context.Context, pool *pgxpool.Pool, walk catalogWalk, bucket string, rawRoot []byte, line *backfillLine, apply bool) string {
	space, err := did.Parse(line.Space)
	if err != nil {
		return "skipped: space: " + err.Error()
	}
	root := cid.Undef
	if rawRoot != nil {
		if root, err = cid.Cast(rawRoot); err != nil {
			return "skipped: root: " + err.Error()
		}
	}
	held, err := walk(ctx, bucket, space, root)
	if err != nil {
		return "skipped: " + err.Error()
	}
	line.WalkedObjects, line.WalkedBytes = held.Objects, held.Bytes
	line.ObjectsAdded = held.Objects + line.OpenParts - line.CountedObjects
	line.BytesAdded = held.Bytes + line.OpenPartBytes - line.CountedBytes
	// The totals have counted a subset of what the bucket holds, so they
	// never hold more than it: a negative difference is a miscount, which
	// a backfill must not paper over.
	if line.ObjectsAdded < 0 || line.BytesAdded < 0 {
		return "skipped: the totals count more than the catalog holds"
	}
	change := registry.UsageChange{ObjectsAdded: line.ObjectsAdded, BytesAdded: line.BytesAdded}
	if change.IsZero() {
		return "up-to-date"
	}
	if !apply {
		return "dry-run"
	}
	if err := applyChange(ctx, pool, space, change); err != nil {
		return "skipped: " + err.Error()
	}
	return "applied"
}

// applyChange adds change to the totals of the bucket in space, and copies
// them to the hour's row for the report, in one transaction, as a commit
// does. A bucket deleted since the snapshot takes no change.
func applyChange(ctx context.Context, pool *pgxpool.Pool, space did.DID, change registry.UsageChange) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	for _, st := range registry.SpaceObjectCountWrites(space, change) {
		if _, err := tx.Exec(ctx, st.SQL, st.Args...); err != nil {
			return fmt.Errorf("apply: %w", err)
		}
	}
	return tx.Commit(ctx)
}
