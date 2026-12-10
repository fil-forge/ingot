package registry

import (
	"context"
	"fmt"
	"time"

	"github.com/fil-forge/ucantone/did"
)

// ObjectCount is the objects one bucket's space has gained and lost over its
// life, as of one hour.
type ObjectCount struct {
	// Space is the bucket's space.
	Space did.DID
	// Hour is the start of the hour, in UTC.
	Hour time.Time
	// Added is the objects the space had ever gained.
	Added int64
	// Removed is the objects the space had ever lost.
	Removed int64
	// BytesAdded is the bytes the space had ever gained: the size of each
	// version it committed and each part of a multipart upload it stored, as
	// S3 bills them.
	BytesAdded int64
	// BytesRemoved is the bytes the space had ever lost: the size of each
	// version it removed for good and each part it replaced, left out at
	// Complete or aborted.
	BytesRemoved int64
}

// ObjectBacklog is the object counts waiting to be reported.
type ObjectBacklog struct {
	// Counts is how many counts have changed since they were last
	// acknowledged.
	Counts int64
	// Oldest is when the longest-waiting of them became due, as in
	// [EgressBacklog]. It is the zero time when Counts is zero.
	Oldest time.Time
}

// ObjectUsageStore holds each space's object counts by the hour, and which of
// them the auth service has acknowledged.
//
// A bucket counts every version of every key, delete markers included, and
// every part of a multipart upload still in progress, as two totals over its
// life: the objects it has gained and the objects it has lost. It counts
// their bytes the same way, as S3 bills them: the size of each version and
// part, never what its blobs or pieces take on the network. The writes that change them ([ObjectCountWrites]) copy the totals to
// the current hour's count. Both only grow, and the service keeps the largest
// of each it is sent for an hour. So a count is due for reporting whenever it
// differs from the one last acknowledged, and reporting one twice, or two
// instances reporting it in either order, does no harm.
type ObjectUsageStore interface {
	// DueObjects returns up to limit counts that have changed since they were
	// last acknowledged, oldest hour first.
	DueObjects(ctx context.Context, limit int) ([]ObjectCount, error)
	// AcknowledgeObjects records that the service holds each count's totals.
	// A count that has grown since it was read stays due, as of the
	// acknowledgement. Totals below the ones already acknowledged change
	// nothing: the service holds the larger.
	AcknowledgeObjects(ctx context.Context, reported []ObjectCount) error
	// PruneObjects deletes the counts that are up to date and were last
	// acknowledged before the given time, and returns how many it deleted.
	PruneObjects(ctx context.Context, before time.Time) (int64, error)
	// ObjectBacklog returns how many object counts are waiting to be
	// reported.
	ObjectBacklog(ctx context.Context) (ObjectBacklog, error)
}

// UsageStore holds the usage counts the gateway reports to the auth service.
type UsageStore interface {
	EgressUsageStore
	ObjectUsageStore
}

var _ UsageStore = (*Postgres)(nil)

// UsageChange is what one change adds to a bucket's totals: the objects and
// bytes it gains and the objects and bytes it loses.
type UsageChange struct {
	ObjectsAdded, ObjectsRemoved int64
	BytesAdded, BytesRemoved     int64
}

// IsZero reports whether the change adds to none of the totals.
func (c UsageChange) IsZero() bool { return c == UsageChange{} }

// ObjectCountWrites returns the writes that add c to bucket name's totals of
// objects and bytes added and removed, and copy the totals to the current
// hour's usage count, for the task that changes the bucket's objects to
// commit with the change. It returns none when c is zero.
//
// The hour is the database's, so instances sharing it agree on which hour a
// change falls in. A bucket already gone is counted nowhere: its space's
// counts stand as its last change left them.
func ObjectCountWrites(name string, c UsageChange) []Statement {
	return objectCountWrites("name", name, c)
}

// SpaceObjectCountWrites is [ObjectCountWrites] for the bucket whose space is
// space, for a change that knows its bucket by the space it began in, such as
// one to a multipart upload: a bucket created later under the same name is
// another space, and is not counted for it.
func SpaceObjectCountWrites(space did.DID, c UsageChange) []Statement {
	return objectCountWrites("space", space.String(), c)
}

// objectCountWrites counts for the bucket whose column, name or space, holds
// value.
func objectCountWrites(column, value string, c UsageChange) []Statement {
	if c.IsZero() {
		return nil
	}
	return []Statement{
		{
			SQL: `UPDATE ingot.buckets
			         SET objects_added = objects_added + $2, objects_removed = objects_removed + $3,
			             bytes_added = bytes_added + $4, bytes_removed = bytes_removed + $5
			       WHERE ` + column + ` = $1`,
			Args: []any{value, c.ObjectsAdded, c.ObjectsRemoved, c.BytesAdded, c.BytesRemoved},
		},
		{
			// The totals only grow and this transaction holds the bucket's
			// row, so the hour's count is behind them. The condition keeps
			// a count that is not from being marked due.
			SQL: `INSERT INTO ingot.object_usage AS u (space, hour, added, removed, bytes_added, bytes_removed, dirty_since)
			      SELECT space, date_trunc('hour', now(), 'UTC'), objects_added, objects_removed, bytes_added, bytes_removed, now()
			        FROM ingot.buckets WHERE ` + column + ` = $1
			      ON CONFLICT (space, hour) DO UPDATE
			      SET added = GREATEST(u.added, EXCLUDED.added),
			          removed = GREATEST(u.removed, EXCLUDED.removed),
			          bytes_added = GREATEST(u.bytes_added, EXCLUDED.bytes_added),
			          bytes_removed = GREATEST(u.bytes_removed, EXCLUDED.bytes_removed),
			          dirty_since = COALESCE(u.dirty_since, now())
			      WHERE u.added < EXCLUDED.added OR u.removed < EXCLUDED.removed
			         OR u.bytes_added < EXCLUDED.bytes_added OR u.bytes_removed < EXCLUDED.bytes_removed`,
			Args: []any{value},
		},
	}
}

func (r *Postgres) DueObjects(ctx context.Context, limit int) ([]ObjectCount, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT space, hour, added, removed, bytes_added, bytes_removed
		FROM ingot.object_usage
		WHERE added <> added_reported OR removed <> removed_reported
		   OR bytes_added <> bytes_added_reported OR bytes_removed <> bytes_removed_reported
		ORDER BY hour, space
		LIMIT $1
	`, limit)
	if err != nil {
		return nil, fmt.Errorf("registry: due objects: %w", err)
	}
	defer rows.Close()
	var due []ObjectCount
	for rows.Next() {
		var (
			space string
			c     ObjectCount
		)
		if err := rows.Scan(&space, &c.Hour, &c.Added, &c.Removed, &c.BytesAdded, &c.BytesRemoved); err != nil {
			return nil, fmt.Errorf("registry: due objects: %w", err)
		}
		if c.Space, err = did.Parse(space); err != nil {
			return nil, fmt.Errorf("registry: due objects: space %q: %w", space, err)
		}
		c.Hour = c.Hour.UTC()
		due = append(due, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("registry: due objects: %w", err)
	}
	return due, nil
}

func (r *Postgres) AcknowledgeObjects(ctx context.Context, reported []ObjectCount) error {
	if len(reported) == 0 {
		return nil
	}
	spaces := make([]string, len(reported))
	hours := make([]time.Time, len(reported))
	added := make([]int64, len(reported))
	removed := make([]int64, len(reported))
	bytesAdded := make([]int64, len(reported))
	bytesRemoved := make([]int64, len(reported))
	for i, c := range reported {
		spaces[i] = c.Space.String()
		hours[i] = c.Hour.UTC()
		added[i] = c.Added
		removed[i] = c.Removed
		bytesAdded[i] = c.BytesAdded
		bytesRemoved[i] = c.BytesRemoved
	}
	// A row that grew after it was read stays due, from now, as in
	// AcknowledgeEgress: the age counts how long the unreported remainder
	// waits, not how long the row has been busy. The totals of one report are
	// recorded together, and only when none is behind what is already
	// acknowledged, so another instance's older report, acknowledged late,
	// leaves the row alone.
	_, err := r.pool.Exec(ctx, `
		UPDATE ingot.object_usage AS u
		SET added_reported = c.added,
		    removed_reported = c.removed,
		    bytes_added_reported = c.bytes_added,
		    bytes_removed_reported = c.bytes_removed,
		    reported_at = now(),
		    dirty_since = CASE WHEN u.added = c.added AND u.removed = c.removed
		                        AND u.bytes_added = c.bytes_added AND u.bytes_removed = c.bytes_removed
		                       THEN NULL ELSE now() END
		FROM unnest($1::text[], $2::timestamptz[], $3::bigint[], $4::bigint[], $5::bigint[], $6::bigint[])
		     AS c(space, hour, added, removed, bytes_added, bytes_removed)
		WHERE u.space = c.space AND u.hour = c.hour
		  AND c.added >= u.added_reported AND c.removed >= u.removed_reported
		  AND c.bytes_added >= u.bytes_added_reported AND c.bytes_removed >= u.bytes_removed_reported
		  AND (c.added > u.added_reported OR c.removed > u.removed_reported
		       OR c.bytes_added > u.bytes_added_reported OR c.bytes_removed > u.bytes_removed_reported)
		  AND c.added <= u.added AND c.removed <= u.removed
		  AND c.bytes_added <= u.bytes_added AND c.bytes_removed <= u.bytes_removed
	`, spaces, hours, added, removed, bytesAdded, bytesRemoved)
	if err != nil {
		return fmt.Errorf("registry: acknowledge objects: %w", err)
	}
	return nil
}

func (r *Postgres) PruneObjects(ctx context.Context, before time.Time) (int64, error) {
	tag, err := r.pool.Exec(ctx, `
		DELETE FROM ingot.object_usage
		WHERE added = added_reported AND removed = removed_reported
		  AND bytes_added = bytes_added_reported AND bytes_removed = bytes_removed_reported
		  AND reported_at < $1
	`, before.UTC())
	if err != nil {
		return 0, fmt.Errorf("registry: prune objects: %w", err)
	}
	return tag.RowsAffected(), nil
}

func (r *Postgres) ObjectBacklog(ctx context.Context) (ObjectBacklog, error) {
	var (
		b      ObjectBacklog
		oldest *time.Time
	)
	err := r.pool.QueryRow(ctx, `
		SELECT count(*), min(dirty_since)
		FROM ingot.object_usage
		WHERE added <> added_reported OR removed <> removed_reported
		   OR bytes_added <> bytes_added_reported OR bytes_removed <> bytes_removed_reported
	`).Scan(&b.Counts, &oldest)
	if err != nil {
		return ObjectBacklog{}, fmt.Errorf("registry: object backlog: %w", err)
	}
	if oldest != nil {
		b.Oldest = oldest.UTC()
	}
	return b, nil
}
