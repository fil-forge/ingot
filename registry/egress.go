package registry

import (
	"context"
	"fmt"
	"time"

	"github.com/fil-forge/ucantone/did"
	"github.com/google/uuid"
)

// EgressCount is the bytes of object data sent to clients from one bucket's
// space in one hour.
type EgressCount struct {
	// Space is the bucket's space.
	Space did.DID
	// Hour is the start of the hour, in UTC.
	Hour time.Time
	// Bytes is the bytes sent. In [EgressUsageStore.AddEgress] it is what
	// was sent since the last add; everywhere else it is the hour's total.
	Bytes int64
}

// EgressBacklog is the egress waiting to be reported.
type EgressBacklog struct {
	// Counts is how many counts have changed since they were last
	// acknowledged.
	Counts int64
	// Oldest is when the longest-waiting of them became due: when it was
	// first added to since its last acknowledgement, or, for a count that
	// grew while it was being reported, when that report was acknowledged.
	// It is the zero time when Counts is zero.
	Oldest time.Time
}

// EgressUsageStore holds the egress GetObject sent, by space and hour, and
// which of it the auth service has acknowledged.
//
// The counts are totals that only grow, and the service keeps the largest it
// is sent for an hour. So a count is due for reporting whenever it differs
// from the one last acknowledged, and reporting one twice, or two instances
// reporting it in either order, does no harm.
type EgressUsageStore interface {
	// AddEgress adds what was sent to each count's hour, as the flush with
	// the given ID. Instances sharing a database add into the same rows. A
	// count of zero bytes is ignored. The flush is recorded with the counts,
	// so adding a flush again adds nothing: a caller whose add failed retries
	// it with the same ID and counts, as the failed add may have committed.
	AddEgress(ctx context.Context, flush uuid.UUID, sent []EgressCount) error
	// DueEgress returns up to limit counts that have changed since they were
	// last acknowledged, each with its hour's total, oldest hour first.
	DueEgress(ctx context.Context, limit int) ([]EgressCount, error)
	// AcknowledgeEgress records that the service holds each count's total.
	// A count that has grown since it was read stays due, as of the
	// acknowledgement. A total below the one already acknowledged changes
	// nothing: the service holds the larger.
	AcknowledgeEgress(ctx context.Context, reported []EgressCount) error
	// PruneEgress deletes the counts that are up to date and were last
	// acknowledged before the given time, and returns how many it deleted.
	// It also forgets the flushes added before that time, so one retried
	// after it adds its counts again.
	PruneEgress(ctx context.Context, before time.Time) (int64, error)
	// EgressBacklog returns how much egress is waiting to be reported.
	EgressBacklog(ctx context.Context) (EgressBacklog, error)
}

var _ EgressUsageStore = (*Postgres)(nil)

func (r *Postgres) AddEgress(ctx context.Context, flush uuid.UUID, sent []EgressCount) error {
	spaces := make([]string, 0, len(sent))
	hours := make([]time.Time, 0, len(sent))
	bytes := make([]int64, 0, len(sent))
	for _, c := range sent {
		if c.Bytes == 0 {
			continue
		}
		if c.Bytes < 0 {
			return fmt.Errorf("registry: add egress: negative count for %s", c.Space)
		}
		spaces = append(spaces, c.Space.String())
		hours = append(hours, c.Hour.UTC())
		bytes = append(bytes, c.Bytes)
	}
	if len(spaces) == 0 {
		return nil
	}
	// One statement records the flush and adds its counts, so either both
	// commit or neither does. recorded holds the flush's ID only when this
	// statement inserted it. For an ID already in egress_flushes, ON
	// CONFLICT DO NOTHING skips the insert without an error, and RETURNING
	// returns only the rows inserted, so recorded is empty. WHERE EXISTS
	// then passes all the counts or none of them, and a flush already
	// recorded adds nothing. A retry that runs while the first add's commit
	// is still in progress, as one waiting for a synchronous standby is,
	// waits on the flush's key and then finds it.
	// Summed first: one statement cannot update a row twice, and two counts
	// may name the same space and hour.
	_, err := r.pool.Exec(ctx, `
		WITH recorded AS (
			INSERT INTO ingot.egress_flushes (id) VALUES ($1)
			ON CONFLICT (id) DO NOTHING
			RETURNING id
		)
		INSERT INTO ingot.egress_usage AS u (space, hour, bytes_sent, dirty_since)
		SELECT c.space, c.hour, SUM(c.bytes), now()
		FROM unnest($2::text[], $3::timestamptz[], $4::bigint[]) AS c(space, hour, bytes)
		WHERE EXISTS (SELECT 1 FROM recorded)
		GROUP BY c.space, c.hour
		ON CONFLICT (space, hour) DO UPDATE
		SET bytes_sent = u.bytes_sent + EXCLUDED.bytes_sent,
		    dirty_since = COALESCE(u.dirty_since, now())
	`, flush, spaces, hours, bytes)
	if err != nil {
		return fmt.Errorf("registry: add egress: %w", err)
	}
	return nil
}

func (r *Postgres) DueEgress(ctx context.Context, limit int) ([]EgressCount, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT space, hour, bytes_sent
		FROM ingot.egress_usage
		WHERE bytes_sent <> bytes_reported
		ORDER BY hour, space
		LIMIT $1
	`, limit)
	if err != nil {
		return nil, fmt.Errorf("registry: due egress: %w", err)
	}
	defer rows.Close()
	var due []EgressCount
	for rows.Next() {
		var (
			space string
			c     EgressCount
		)
		if err := rows.Scan(&space, &c.Hour, &c.Bytes); err != nil {
			return nil, fmt.Errorf("registry: due egress: %w", err)
		}
		if c.Space, err = did.Parse(space); err != nil {
			return nil, fmt.Errorf("registry: due egress: space %q: %w", space, err)
		}
		c.Hour = c.Hour.UTC()
		due = append(due, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("registry: due egress: %w", err)
	}
	return due, nil
}

func (r *Postgres) AcknowledgeEgress(ctx context.Context, reported []EgressCount) error {
	if len(reported) == 0 {
		return nil
	}
	spaces := make([]string, len(reported))
	hours := make([]time.Time, len(reported))
	bytes := make([]int64, len(reported))
	for i, c := range reported {
		spaces[i] = c.Space.String()
		hours[i] = c.Hour.UTC()
		bytes[i] = c.Bytes
	}
	// A row that grew after it was read stays due, from now: the service
	// holds all but what was added since the read, and the backlog's age
	// counts how long that remainder waits, not how long the row has been
	// busy. now() is the acknowledgement's time, a report's round trip after
	// the read, so the age it starts is that much short. Only a larger total
	// is recorded, as the service keeps only a larger one, so another
	// instance's older report, acknowledged late, leaves the row alone.
	_, err := r.pool.Exec(ctx, `
		UPDATE ingot.egress_usage AS u
		SET bytes_reported = c.bytes,
		    reported_at = now(),
		    dirty_since = CASE WHEN u.bytes_sent = c.bytes THEN NULL ELSE now() END
		FROM unnest($1::text[], $2::timestamptz[], $3::bigint[]) AS c(space, hour, bytes)
		WHERE u.space = c.space AND u.hour = c.hour
		  AND c.bytes > u.bytes_reported AND c.bytes <= u.bytes_sent
	`, spaces, hours, bytes)
	if err != nil {
		return fmt.Errorf("registry: acknowledge egress: %w", err)
	}
	return nil
}

func (r *Postgres) PruneEgress(ctx context.Context, before time.Time) (int64, error) {
	// One statement, so the counts and the flushes are pruned together. The
	// rows affected are the counts': the outer statement's.
	tag, err := r.pool.Exec(ctx, `
		WITH forgotten AS (
			DELETE FROM ingot.egress_flushes WHERE added_at < $1
		)
		DELETE FROM ingot.egress_usage
		WHERE bytes_sent = bytes_reported AND reported_at < $1
	`, before.UTC())
	if err != nil {
		return 0, fmt.Errorf("registry: prune egress: %w", err)
	}
	return tag.RowsAffected(), nil
}

func (r *Postgres) EgressBacklog(ctx context.Context) (EgressBacklog, error) {
	var (
		b      EgressBacklog
		oldest *time.Time
	)
	err := r.pool.QueryRow(ctx, `
		SELECT count(*), min(dirty_since)
		FROM ingot.egress_usage
		WHERE bytes_sent <> bytes_reported
	`).Scan(&b.Counts, &oldest)
	if err != nil {
		return EgressBacklog{}, fmt.Errorf("registry: egress backlog: %w", err)
	}
	if oldest != nil {
		b.Oldest = oldest.UTC()
	}
	return b, nil
}
