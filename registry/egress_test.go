package registry_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/fil-forge/ingot/internal/pgtest"
	"github.com/fil-forge/ingot/registry"
	"github.com/fil-forge/libforge/testutil"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

var (
	egressHour0 = time.Date(2026, 11, 25, 10, 0, 0, 0, time.UTC)
	egressHour1 = egressHour0.Add(time.Hour)
)

func egressStore(t *testing.T) *registry.Postgres {
	t.Helper()
	r, _ := egressStoreWithPool(t)
	return r
}

func egressStoreWithPool(t *testing.T) (*registry.Postgres, *pgxpool.Pool) {
	t.Helper()
	pool := pgtest.New(t)
	return registry.NewPostgres(pool), pool
}

// backdateDue moves back by an hour the time every due row in table became
// due, as if it had been waiting that long.
func backdateDue(t *testing.T, pool *pgxpool.Pool, table string) {
	t.Helper()
	_, err := pool.Exec(context.Background(),
		`UPDATE ingot.`+table+` SET dirty_since = dirty_since - interval '1 hour' WHERE dirty_since IS NOT NULL`)
	require.NoError(t, err, "backdate %s", table)
}

// backlogAge names how long a backlog's oldest count has waited, in the
// terms the tests can tell apart: none, a moment, or the hour backdateDue
// adds.
func backlogAge(oldest time.Time) string {
	switch age := time.Since(oldest); {
	case oldest.IsZero():
		return "none"
	case age < 10*time.Minute:
		return "a moment"
	case age >= time.Hour && age < 2*time.Hour:
		return "an hour"
	default:
		return "unexpected " + age.String()
	}
}

// addEgress adds the counts as a flush of their own.
func addEgress(t *testing.T, r *registry.Postgres, counts ...registry.EgressCount) {
	t.Helper()
	addEgressFlush(t, r, uuid.New(), counts...)
}

func addEgressFlush(t *testing.T, r *registry.Postgres, flush uuid.UUID, counts ...registry.EgressCount) {
	t.Helper()
	require.NoError(t, r.AddEgress(context.Background(), flush, counts), "AddEgress")
}

func dueEgress(t *testing.T, r *registry.Postgres, limit int) []registry.EgressCount {
	t.Helper()
	due, err := r.DueEgress(context.Background(), limit)
	require.NoError(t, err, "DueEgress")
	return due
}

func acknowledgeEgress(t *testing.T, r *registry.Postgres, counts ...registry.EgressCount) {
	t.Helper()
	require.NoError(t, r.AcknowledgeEgress(context.Background(), counts), "AcknowledgeEgress")
}

func egressBacklog(t *testing.T, r *registry.Postgres) registry.EgressBacklog {
	t.Helper()
	b, err := r.EgressBacklog(context.Background())
	require.NoError(t, err, "EgressBacklog")
	return b
}

func wantDue(t *testing.T, got []registry.EgressCount, want ...registry.EgressCount) {
	t.Helper()
	if len(got) == 0 && len(want) == 0 {
		return
	}
	require.Equal(t, want, got, "due egress")
}

// Adds to one space and hour accumulate, from one call or several, as the
// instances sharing a database add into the same rows.
func TestAddEgressAccumulates(t *testing.T) {
	r := egressStore(t)
	space := testutil.RandomDID(t)

	addEgress(t, r,
		registry.EgressCount{Space: space, Hour: egressHour0, Bytes: 10},
		registry.EgressCount{Space: space, Hour: egressHour0, Bytes: 5},
		registry.EgressCount{Space: space, Hour: egressHour1, Bytes: 7},
		registry.EgressCount{Space: space, Hour: egressHour1, Bytes: 0},
	)
	addEgress(t, r, registry.EgressCount{Space: space, Hour: egressHour0, Bytes: 100})

	wantDue(t, dueEgress(t, r, 10),
		registry.EgressCount{Space: space, Hour: egressHour0, Bytes: 115},
		registry.EgressCount{Space: space, Hour: egressHour1, Bytes: 7},
	)
}

func TestAddEgressIgnoresNothingAndRefusesANegativeCount(t *testing.T) {
	r := egressStore(t)
	space := testutil.RandomDID(t)

	addEgress(t, r)
	addEgress(t, r, registry.EgressCount{Space: space, Hour: egressHour0, Bytes: 0})
	wantDue(t, dueEgress(t, r, 10))

	require.Error(t, r.AddEgress(context.Background(), uuid.New(), []registry.EgressCount{{Space: space, Hour: egressHour0, Bytes: -1}}), "AddEgress accepted a negative count")
}

// Due counts come oldest hour first, within the limit, so a backlog is worked
// through in order across several reports. Spaces within one hour come in no
// promised order: the database sorts them by its own collation.
func TestDueEgressIsOldestFirstAndLimited(t *testing.T) {
	r := egressStore(t)
	a, b := testutil.RandomDID(t), testutil.RandomDID(t)
	addEgress(t, r,
		registry.EgressCount{Space: b, Hour: egressHour1, Bytes: 4},
		registry.EgressCount{Space: b, Hour: egressHour0, Bytes: 2},
		registry.EgressCount{Space: a, Hour: egressHour0, Bytes: 1},
	)

	wantDueOldestFirst(t, dueEgress(t, r, 2),
		registry.EgressCount{Space: a, Hour: egressHour0, Bytes: 1},
		registry.EgressCount{Space: b, Hour: egressHour0, Bytes: 2},
	)
	wantDueOldestFirst(t, dueEgress(t, r, 10),
		registry.EgressCount{Space: a, Hour: egressHour0, Bytes: 1},
		registry.EgressCount{Space: b, Hour: egressHour0, Bytes: 2},
		registry.EgressCount{Space: b, Hour: egressHour1, Bytes: 4},
	)
}

// wantDueOldestFirst checks got is in hour order and holds the same counts as
// want, ignoring the order of spaces within an hour.
func wantDueOldestFirst(t *testing.T, got []registry.EgressCount, want ...registry.EgressCount) {
	t.Helper()
	for i := 1; i < len(got); i++ {
		require.False(t, got[i].Hour.Before(got[i-1].Hour), "due egress out of hour order:\n got %v", got)
	}
	byHourThenSpace := func(c []registry.EgressCount) []registry.EgressCount {
		c = slices.Clone(c)
		slices.SortFunc(c, func(x, y registry.EgressCount) int {
			if n := x.Hour.Compare(y.Hour); n != 0 {
				return n
			}
			return strings.Compare(x.Space.String(), y.Space.String())
		})
		return c
	}
	wantDue(t, byHourThenSpace(got), byHourThenSpace(want)...)
}

// An acknowledged count is no longer due, until more is sent in its hour,
// when it is due again with its new total.
func TestAcknowledgedEgressIsDueAgainWhenItGrows(t *testing.T) {
	r := egressStore(t)
	space := testutil.RandomDID(t)
	addEgress(t, r, registry.EgressCount{Space: space, Hour: egressHour0, Bytes: 10})

	acknowledgeEgress(t, r, dueEgress(t, r, 10)...)
	wantDue(t, dueEgress(t, r, 10))
	b := egressBacklog(t, r)
	require.Zero(t, b.Counts, "backlog after acknowledging everything: %+v", b)
	require.True(t, b.Oldest.IsZero(), "backlog after acknowledging everything: %+v", b)

	addEgress(t, r, registry.EgressCount{Space: space, Hour: egressHour0, Bytes: 5})
	wantDue(t, dueEgress(t, r, 10), registry.EgressCount{Space: space, Hour: egressHour0, Bytes: 15})
}

// A count that grew between being read and being acknowledged stays due: the
// service holds the total that was sent to it, not the row's.
func TestAcknowledgeLeavesACountThatGrewDue(t *testing.T) {
	r := egressStore(t)
	space := testutil.RandomDID(t)
	addEgress(t, r, registry.EgressCount{Space: space, Hour: egressHour0, Bytes: 10})
	read := dueEgress(t, r, 10)

	addEgress(t, r, registry.EgressCount{Space: space, Hour: egressHour0, Bytes: 5})
	acknowledgeEgress(t, r, read...)

	wantDue(t, dueEgress(t, r, 10), registry.EgressCount{Space: space, Hour: egressHour0, Bytes: 15})
}

// The backlog's age is how long the unreported remainder has waited. A count
// that grows while it is being reported has waited only since that report
// was acknowledged, however long it has been busy, while an older report
// acknowledged late leaves the age as it was.
func TestAcknowledgeEgressSetsTheBacklogAge(t *testing.T) {
	space := testutil.RandomDID(t)
	count := func(bytes int64) registry.EgressCount {
		return registry.EgressCount{Space: space, Hour: egressHour0, Bytes: bytes}
	}
	cases := []struct {
		name string
		run  func(t *testing.T, r *registry.Postgres, pool *pgxpool.Pool)
		want string
	}{{
		name: "left unacknowledged",
		run: func(t *testing.T, r *registry.Postgres, pool *pgxpool.Pool) {
			addEgress(t, r, count(10))
			backdateDue(t, pool, "egress_usage")
		},
		want: "an hour",
	}, {
		name: "acknowledged in full",
		run: func(t *testing.T, r *registry.Postgres, pool *pgxpool.Pool) {
			addEgress(t, r, count(10))
			backdateDue(t, pool, "egress_usage")
			acknowledgeEgress(t, r, dueEgress(t, r, 10)...)
		},
		want: "none",
	}, {
		name: "grew between the read and the acknowledgement",
		run: func(t *testing.T, r *registry.Postgres, pool *pgxpool.Pool) {
			addEgress(t, r, count(10))
			read := dueEgress(t, r, 10)
			backdateDue(t, pool, "egress_usage")
			addEgress(t, r, count(5))
			acknowledgeEgress(t, r, read...)
		},
		want: "a moment",
	}, {
		name: "acknowledged late at a lower total",
		run: func(t *testing.T, r *registry.Postgres, pool *pgxpool.Pool) {
			addEgress(t, r, count(10))
			acknowledgeEgress(t, r, count(10))
			addEgress(t, r, count(5))
			backdateDue(t, pool, "egress_usage")
			acknowledgeEgress(t, r, count(5))
		},
		want: "an hour",
	}}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, pool := egressStoreWithPool(t)
			tc.run(t, r, pool)
			require.Equal(t, tc.want, backlogAge(egressBacklog(t, r).Oldest), "backlog age")
		})
	}
}

// Two instances may report one count at different totals, and the lower may
// be acknowledged last. The service keeps the larger, so the row stays as the
// larger acknowledgement left it.
func TestAcknowledgeAtALowerTotalChangesNothing(t *testing.T) {
	r := egressStore(t)
	space := testutil.RandomDID(t)
	addEgress(t, r, registry.EgressCount{Space: space, Hour: egressHour0, Bytes: 150})
	acknowledgeEgress(t, r, registry.EgressCount{Space: space, Hour: egressHour0, Bytes: 150})
	acknowledgeEgress(t, r, registry.EgressCount{Space: space, Hour: egressHour0, Bytes: 100})
	wantDue(t, dueEgress(t, r, 10))

	// The same while the row is still due: the larger total stays recorded.
	addEgress(t, r, registry.EgressCount{Space: space, Hour: egressHour0, Bytes: 50})
	acknowledgeEgress(t, r, registry.EgressCount{Space: space, Hour: egressHour0, Bytes: 100})
	wantDue(t, dueEgress(t, r, 10), registry.EgressCount{Space: space, Hour: egressHour0, Bytes: 200})
	acknowledgeEgress(t, r, registry.EgressCount{Space: space, Hour: egressHour0, Bytes: 200})
	wantDue(t, dueEgress(t, r, 10))
}

func TestEgressBacklogCountsWhatIsDue(t *testing.T) {
	r := egressStore(t)
	a, b := testutil.RandomDID(t), testutil.RandomDID(t)
	got := egressBacklog(t, r)
	require.Zero(t, got.Counts, "empty backlog")
	require.True(t, got.Oldest.IsZero(), "empty backlog: %+v", got)

	start := time.Now().Add(-time.Minute)
	addEgress(t, r,
		registry.EgressCount{Space: a, Hour: egressHour0, Bytes: 1},
		registry.EgressCount{Space: b, Hour: egressHour0, Bytes: 1},
	)
	got = egressBacklog(t, r)
	require.Equal(t, int64(2), got.Counts, "backlog counts")
	require.False(t, got.Oldest.Before(start), "backlog oldest %s is not around now", got.Oldest)
	require.False(t, got.Oldest.After(time.Now().Add(time.Minute)), "backlog oldest %s is not around now", got.Oldest)

	acknowledgeEgress(t, r, registry.EgressCount{Space: a, Hour: egressHour0, Bytes: 1})
	require.Equal(t, int64(1), egressBacklog(t, r).Counts, "backlog counts after one acknowledgement")
}

// Pruning takes only counts that are up to date and were acknowledged long
// enough ago; a count still due is never pruned, however old.
func TestPruneEgress(t *testing.T) {
	r := egressStore(t)
	settled, due := testutil.RandomDID(t), testutil.RandomDID(t)
	addEgress(t, r,
		registry.EgressCount{Space: settled, Hour: egressHour0, Bytes: 10},
		registry.EgressCount{Space: due, Hour: egressHour0, Bytes: 20},
	)
	acknowledgeEgress(t, r, registry.EgressCount{Space: settled, Hour: egressHour0, Bytes: 10})

	prune := func(before time.Time) int64 {
		t.Helper()
		n, err := r.PruneEgress(context.Background(), before)
		require.NoError(t, err, "PruneEgress")
		return n
	}
	n := prune(time.Now().Add(-time.Hour))
	require.Zero(t, n, "pruned counts acknowledged a moment ago")
	require.Equal(t, int64(1), prune(time.Now().Add(time.Hour)), "pruned counts, want the 1 that is settled")
	wantDue(t, dueEgress(t, r, 10), registry.EgressCount{Space: due, Hour: egressHour0, Bytes: 20})

}

// A flush added again, as one whose add failed at the caller but committed
// is retried, adds nothing more; another flush with the same counts adds them.
func TestAddEgressAddsEachFlushOnce(t *testing.T) {
	cases := map[string]struct {
		second func(first uuid.UUID) uuid.UUID
		want   int64
	}{
		"the same flush is added twice": {second: func(first uuid.UUID) uuid.UUID { return first }, want: 10},
		"two flushes are added":         {second: func(uuid.UUID) uuid.UUID { return uuid.New() }, want: 20},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			r := egressStore(t)
			space := testutil.RandomDID(t)
			count := registry.EgressCount{Space: space, Hour: egressHour0, Bytes: 10}
			first := uuid.New()

			addEgressFlush(t, r, first, count)
			addEgressFlush(t, r, tc.second(first), count)

			wantDue(t, dueEgress(t, r, 10), registry.EgressCount{Space: space, Hour: egressHour0, Bytes: tc.want})
		})
	}
}

// Pruning forgets the flushes added before the given time, and only those: a
// flush added again after it was forgotten adds its counts again.
func TestPruneEgressForgetsOldFlushes(t *testing.T) {
	cases := map[string]struct {
		before time.Time
		want   int64
	}{
		"the flush was added after the prune time":  {before: time.Now().Add(-time.Hour), want: 10},
		"the flush was added before the prune time": {before: time.Now().Add(time.Hour), want: 20},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			r := egressStore(t)
			space := testutil.RandomDID(t)
			count := registry.EgressCount{Space: space, Hour: egressHour0, Bytes: 10}
			flush := uuid.New()
			addEgressFlush(t, r, flush, count)

			_, err := r.PruneEgress(context.Background(), tc.before)
			require.NoError(t, err, "PruneEgress")
			addEgressFlush(t, r, flush, count)

			wantDue(t, dueEgress(t, r, 10), registry.EgressCount{Space: space, Hour: egressHour0, Bytes: tc.want})
		})
	}
}
