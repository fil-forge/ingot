package migrations_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	"github.com/fil-forge/ingot/internal/pgtest"
	"github.com/fil-forge/ingot/migrations"
)

// TestStoredBytesDownSettlesARowDueOnlyForItsBytes rolls 00041 back over an
// hour whose object counts are acknowledged and whose bytes are not, as after
// a part uploaded again: with the bytes gone the row is up to date.
func TestStoredBytesDownSettlesARowDueOnlyForItsBytes(t *testing.T) {
	ctx := context.Background()
	pool, _ := pgtest.NewEmpty(t)
	require.NoError(t, migrations.Up(ctx, pool, zaptest.NewLogger(t)), "migrations.Up")

	_, err := pool.Exec(ctx, `
		INSERT INTO ingot.object_usage
		  (space, hour, added, removed, added_reported, removed_reported,
		   bytes_added, bytes_added_reported, dirty_since)
		VALUES ('did:key:any-space', date_trunc('hour', now()), 1, 0, 1, 0,
		        200, 100, now())`) // due: bytes_added is ahead of what was acknowledged
	require.NoError(t, err, "insert a row due only for its bytes")

	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()
	require.NoError(t, goose.DownToContext(ctx, db, "sql", 40), "roll back 00041")

	var settled bool
	require.NoError(t, pool.QueryRow(ctx,
		`SELECT dirty_since IS NULL FROM ingot.object_usage WHERE space = 'did:key:any-space'`).Scan(&settled))
	require.True(t, settled, "the row is no longer due once its bytes are gone")
}
