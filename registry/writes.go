package registry

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multiformats/go-multihash"

	"github.com/fil-forge/ingot/blockstore"
)

// DirectWrites is a blockstore.Writes for a caller outside a task: it keeps
// the writes listed on it and runs them in one transaction at each
// Checkpoint, as a task's checkpoint would.
type DirectWrites struct {
	pool   *pgxpool.Pool
	writes []Statement
}

// NewDirectWrites returns a DirectWrites over pool.
func NewDirectWrites(pool *pgxpool.Pool) *DirectWrites {
	return &DirectWrites{pool: pool}
}

// Write lists a statement for the next Checkpoint.
func (d *DirectWrites) Write(_ context.Context, sql string, args ...any) error {
	d.writes = append(d.writes, Statement{sql, args})
	return nil
}

// Checkpoint runs the writes listed since the last one in one transaction.
func (d *DirectWrites) Checkpoint(ctx context.Context) error {
	if len(d.writes) == 0 {
		return nil
	}
	tx, err := d.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("registry: begin direct writes: %w", err)
	}
	defer tx.Rollback(ctx)
	for _, w := range d.writes {
		if _, err := tx.Exec(ctx, w.SQL, w.Args...); err != nil {
			return fmt.Errorf("registry: direct write: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("registry: commit direct writes: %w", err)
	}
	d.writes = nil
	return nil
}

// MarkSegmentShippedNow runs MarkSegmentShipped's writes in one transaction,
// for a caller outside a task.
func (r *Postgres) MarkSegmentShippedNow(ctx context.Context, plane blockstore.Plane, seq uint64, shippedAt int64, indexDigest multihash.Multihash, deadBytes int64, opRoots []blockstore.OpRoot) error {
	w := NewDirectWrites(r.pool)
	if err := r.MarkSegmentShipped(ctx, w, plane, seq, shippedAt, indexDigest, deadBytes, opRoots); err != nil {
		return err
	}
	return w.Checkpoint(ctx)
}
