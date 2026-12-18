package registry

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/fil-forge/ucantone/did"
	"github.com/google/uuid"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"

	"github.com/fil-forge/libforge/taskrunner"
)

// CommitWrites is what a root commit or a part's record writes, for the task
// that runs it to commit with its outcome: its statements, the tasks it
// queues, the releases it owes and the expiries of the pending references it
// takes over. The releases and the expiries are listed by kind, a blob's or
// a stripe's, which says the queue their tasks are on.
type CommitWrites struct {
	// Guards are writes that must each affect a row, or the commit fails and
	// runs again (taskrunner.Exec.WriteConditional): the root's advance from
	// the root the commit read, a part's row, and the take-over of pending
	// references. They run first, in order.
	Guards []Statement
	// Statements are the other writes, in order, after the guards.
	Statements []Statement
	// Spawns are the tasks the commit queues.
	Spawns []taskrunner.Spec
	// Releases are the blobs the commit leaves unreferenced, whose releases
	// it owes: queue-space-shard tasks.
	Releases []BlobRelease
	// StripeReleases are the stripes the commit leaves unreferenced, whose
	// releases it owes: queue-space-stripe tasks. Each Digest is the
	// multihash of S.
	StripeReleases []BlobRelease
	// Expiries are the queue-space-shard.expire tasks of the pending
	// references to blobs the commit's claims take over, for it to cancel.
	Expiries []taskrunner.TaskID
	// StripeExpiries are the queue-space-stripe.expire tasks of the pending
	// references to stripes the commit's claims take over, for it to cancel.
	StripeExpiries []taskrunner.TaskID
}

// BlobRelease is a release a commit owes: of Digest in Space, due At.
type BlobRelease struct {
	// Space is the space the blob is released from.
	Space did.DID
	// Digest is the blob's digest.
	Digest multihash.Multihash
	// At is when the release is due.
	At time.Time
}

// Apply adds w's writes to the commit of the task ex runs: its guards, then
// its statements (a part's tree row follows the part row its guard writes),
// and its spawns. Its releases and expiries are queue-space-shard and
// queue-space-stripe tasks, for the caller to queue and cancel.
func (w CommitWrites) Apply(ctx context.Context, ex *taskrunner.Exec) error {
	for _, st := range w.Guards {
		if err := ex.WriteConditional(ctx, st.SQL, st.Args...); err != nil {
			return err
		}
	}
	for _, st := range w.Statements {
		if err := ex.Write(ctx, st.SQL, st.Args...); err != nil {
			return err
		}
	}
	_, err := ex.SubmitAll(ctx, w.Spawns)
	return err
}

// RootCommitWrites returns the writes that advance bucket name's root from
// expect to next and record c with it: c's catalog blocks journaled under
// their segment while it is unshipped, its object counts, its claims
// (taking over their pending references), its drops (queueing the release of
// each digest the space no longer claims afterwards, due c.ReleaseGrace from
// now) and gc, the catalog blocks the commit made garbage. It reads what it
// needs before any of them is written, so it runs under the bucket's subject,
// where nothing else changes the bucket's claims meanwhile. A pending
// reference already gone fails it with ErrReferenceExpired; one that goes
// before the writes commit fails their conditional take-over.
func (r *Postgres) RootCommitWrites(ctx context.Context, name string, expect, next cid.Cid, c RootCommit, gc []cid.Cid) (CommitWrites, error) {
	var w CommitWrites
	if j := c.Journal; len(j.Blocks) > 0 {
		cids := make([][]byte, len(j.Blocks))
		data := make([][]byte, len(j.Blocks))
		for i, b := range j.Blocks {
			cids[i] = b.Cid().Bytes()
			data[i] = b.RawData()
		}
		// A segment already shipped has its blocks on Forge, and its ship
		// runs on this subject too, so it cannot ship meanwhile. A bucket
		// already gone journals nothing, and its root's advance then fails.
		w.Statements = append(w.Statements, Statement{
			SQL: `INSERT INTO ingot.catalog_journal (seq, bucket, cid, data)
			      SELECT $1, $2, c, d FROM unnest($3::bytea[], $4::bytea[]) AS u(c, d)
			       WHERE EXISTS (SELECT 1 FROM ingot.segments WHERE seq = $1 AND shipped_at IS NULL)
			         AND EXISTS (SELECT 1 FROM ingot.buckets WHERE name = $2)
			      ON CONFLICT (seq, cid) DO NOTHING`,
			Args: []any{int64(j.Segment), name, cids, data},
		})
	}
	var expectBytes []byte
	if expect.Defined() {
		expectBytes = expect.Bytes()
	}
	w.Guards = append(w.Guards, Statement{
		SQL:  `UPDATE ingot.buckets SET root_cid = $1 WHERE name = $2 AND root_cid IS NOT DISTINCT FROM $3`,
		Args: []any{next.Bytes(), name, expectBytes},
	})
	w.Statements = append(w.Statements, ObjectCountWrites(name, c.usage())...)
	if err := r.claimWrites(ctx, &w, c.Claims); err != nil {
		return CommitWrites{}, err
	}
	if err := r.dropWrites(ctx, &w, c); err != nil {
		return CommitWrites{}, err
	}
	if len(gc) > 0 {
		raw := make([][]byte, len(gc))
		for i, c := range gc {
			raw[i] = c.Bytes()
		}
		w.Statements = append(w.Statements, Statement{
			SQL: `INSERT INTO ingot.gc_candidates (cid, bucket)
			      SELECT c, $2 FROM unnest($1::bytea[]) AS u(c)
			      ON CONFLICT (cid) DO NOTHING`,
			Args: []any{raw, name},
		})
	}
	return w, nil
}

// claimWrites adds the writes that record claims: the pending references
// they take over, all or none, and the claims themselves, which publish the
// space's intent for each digest (IntentPublished). The claims of one commit
// can be of blobs and of stripes, whose references' expiries are on different
// queues.
func (r *Postgres) claimWrites(ctx context.Context, w *CommitWrites, claims []BlobClaim) error {
	if len(claims) == 0 {
		return nil
	}
	n := len(claims)
	digests := make([][]byte, n)
	spaces := make([]string, n)
	buckets := make([]string, n)
	keys := make([]string, n)
	versions := make([]string, n)
	var refs, stripeRefs []taskrunner.TaskID
	for i, c := range claims {
		digests[i], spaces[i], buckets[i], keys[i], versions[i] = c.Digest, c.Space.String(), c.Bucket, c.ObjectKey, c.VersionID
		switch {
		case c.Ref == uuid.Nil:
		case c.Stripe:
			stripeRefs = append(stripeRefs, c.Ref)
		default:
			refs = append(refs, c.Ref)
		}
	}
	if err := r.refWrites(ctx, w, refs, false); err != nil {
		return err
	}
	if err := r.refWrites(ctx, w, stripeRefs, true); err != nil {
		return err
	}
	w.Statements = append(w.Statements,
		Statement{
			SQL: `INSERT INTO ingot.blob_refs (digest, bucket, object_key, version_id, space)
			      SELECT * FROM unnest($1::bytea[], $2::text[], $3::text[], $4::text[], $5::text[])
			      ON CONFLICT (digest, bucket, object_key, version_id) DO NOTHING`,
			Args: []any{digests, buckets, keys, versions, spaces},
		},
		Statement{
			SQL: `UPDATE ingot.upload_intents i SET state = $3, updated_at = now()
			        FROM (SELECT DISTINCT s, d FROM unnest($1::text[], $2::bytea[]) AS u(s, d)) u
			       WHERE i.space = u.s AND i.digest = u.d AND i.state <> $3`,
			Args: []any{spaces, digests, IntentPublished},
		},
	)
	return nil
}

// dropWrites adds the writes that delete c's drops, and queues a release for
// each dropped digest the space claims nothing else on once the commit lands:
// no claim outside the drops, and none among c's own claims that it does not
// drop too. The release is
// listed by the kind its drop names: a stripe's in w.StripeReleases, a
// blob's in w.Releases.
func (r *Postgres) dropWrites(ctx context.Context, w *CommitWrites, c RootCommit) error {
	if len(c.Drops) == 0 {
		return nil
	}
	n := len(c.Drops)
	digests := make([][]byte, n)
	spaces := make([]string, n)
	buckets := make([]string, n)
	keys := make([]string, n)
	versions := make([]string, n)
	for i, d := range c.Drops {
		digests[i], spaces[i], buckets[i], keys[i], versions[i] = d.Digest, d.Space.String(), d.Bucket, d.ObjectKey, d.VersionID
	}
	rows, err := r.pool.Query(ctx,
		`SELECT DISTINCT r.space, r.digest FROM ingot.blob_refs r
		   JOIN (SELECT DISTINCT s, d FROM unnest($1::text[], $2::bytea[]) AS u(s, d)) u ON r.space = u.s AND r.digest = u.d
		  WHERE (r.digest, r.bucket, r.object_key, r.version_id) NOT IN
		        (SELECT * FROM unnest($2::bytea[], $3::text[], $4::text[], $5::text[]))`,
		spaces, digests, buckets, keys, versions)
	if err != nil {
		return fmt.Errorf("registry: drop claims: remaining claims: %w", err)
	}
	claimed := map[string]bool{}
	for rows.Next() {
		var s string
		var d []byte
		if err := rows.Scan(&s, &d); err != nil {
			rows.Close()
			return fmt.Errorf("registry: drop claims: remaining claims: %w", err)
		}
		claimed[s+"\x00"+string(d)] = true
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("registry: drop claims: remaining claims: %w", err)
	}
	// A claim the commit also drops is gone when it lands: a generation
	// written and superseded in one commit, as two writes to a key landed
	// together are. It keeps no digest claimed.
	type claimRow struct{ digest, bucket, key, version string }
	droppedRows := make(map[claimRow]bool, n)
	for _, d := range c.Drops {
		droppedRows[claimRow{string(d.Digest), d.Bucket, d.ObjectKey, d.VersionID}] = true
	}
	for _, cl := range c.Claims {
		if droppedRows[claimRow{string(cl.Digest), cl.Bucket, cl.ObjectKey, cl.VersionID}] {
			continue
		}
		claimed[cl.Space.String()+"\x00"+string(cl.Digest)] = true
	}
	w.Statements = append(w.Statements, Statement{
		SQL: `DELETE FROM ingot.blob_refs r
		       USING unnest($1::bytea[], $2::text[], $3::text[], $4::text[]) AS u(d, b, k, v)
		       WHERE r.digest = u.d AND r.bucket = u.b AND r.object_key = u.k AND r.version_id = u.v`,
		Args: []any{digests, buckets, keys, versions},
	})
	// The grace runs from now, after the catalog fsync: a reader that
	// resolved the discarded version meanwhile is owed the whole of it. A
	// release already pending keeps the later time.
	due := time.Now().Add(c.ReleaseGrace)
	if c.ReleaseGrace <= 0 {
		due = DueNow()
	}
	seen := map[string]bool{}
	for _, d := range c.Drops {
		k := d.Space.String() + "\x00" + string(d.Digest)
		if claimed[k] || seen[k] {
			continue
		}
		seen[k] = true
		// The drop is the one place that knows the kind: it comes from the
		// discarded version's manifest.
		if r := (BlobRelease{Space: d.Space, Digest: d.Digest, At: due}); d.Stripe {
			w.StripeReleases = append(w.StripeReleases, r)
		} else {
			w.Releases = append(w.Releases, r)
		}
	}
	return nil
}

// PendingRefsHeld reports whether every one of refs, the IDs of the
// queue-space-shard.add tasks that took them, is still a pending reference.
func (r *Postgres) PendingRefsHeld(ctx context.Context, refs []taskrunner.TaskID) (bool, error) {
	refs = sortedRefs(refs)
	if len(refs) == 0 {
		return true, nil
	}
	var n int
	if err := r.pool.QueryRow(ctx,
		`SELECT count(*) FROM ingot.blob_pending_refs WHERE add_task = ANY($1)`, refs).Scan(&n); err != nil {
		return false, fmt.Errorf("registry: read pending references: %w", err)
	}
	return n == len(refs), nil
}

// sortedRefs returns refs sorted, each once.
func sortedRefs(refs []taskrunner.TaskID) []taskrunner.TaskID {
	refs = slices.Clone(refs)
	slices.SortFunc(refs, func(a, b taskrunner.TaskID) int { return bytes.Compare(a[:], b[:]) })
	return slices.Compact(refs)
}

// takeoverGuard is the guard that takes refs, pending references, over for
// the rows a commit writes: it deletes them and holds only if it deleted every
// one. An expiry that drops a reference after the commit read them, even while
// this statement runs, leaves fewer rows deleted than references: the
// statement then returns no row, the guard fails, and the commit rolls back
// with the rows it did delete.
func takeoverGuard(refs []taskrunner.TaskID) Statement {
	return Statement{
		SQL: `WITH taken AS (DELETE FROM ingot.blob_pending_refs WHERE add_task = ANY($1) RETURNING 1)
		      SELECT 1 WHERE (SELECT count(*) FROM taken) = $2`,
		Args: []any{refs, len(refs)},
	}
}

// Created is the write that records bucket name in space with its initial
// state, which queue-bucket.create commits. A name another bucket holds
// leaves it unwritten, so as a conditional write it fails the task's commit.
func Created(name string, space did.DID, init CreateState) (Statement, error) {
	// An undefined tenant would store "" — accepted by NOT NULL, rejected by
	// did.Parse on every later Get — so refuse it here rather than write an
	// unreadable row.
	if !init.Tenant.Defined() {
		return Statement{}, fmt.Errorf("registry: create %q: tenant required", name)
	}
	// root_cid stays NULL (empty bucket); created_at from the column default.
	v := init.Versioning
	if v == "" {
		v = VersioningUnversioned
	}
	return Statement{
		`INSERT INTO ingot.buckets (name, space, tenant, versioning, object_lock_config) VALUES ($1, $2, $3, $4, $5)
		 ON CONFLICT (name) DO NOTHING`,
		[]any{name, space.String(), init.Tenant.String(), string(v), init.ObjectLockConfig},
	}, nil
}

// RootEmptyWrites are the writes that empty a bucket's root (RootEmptied).
type RootEmptyWrites struct {
	// Lock takes the bucket's row before Journal drops its rows, as a ship
	// takes it before dropping a segment's (MarkSegmentShipped), so the two
	// never meet on the journal rows in opposite orders.
	Lock Statement
	// Swap moves the root to the empty tree and clears the forge root. It
	// is a guard: a root other than the one expected, or a bucket gone,
	// fails the task's commit.
	Swap Statement
	// Journal drops the bucket's journaled catalog blocks, which nothing
	// the empty tree reaches needs.
	Journal Statement
}

// RootEmptied is the writes that swap bucket name's root from expect to the
// empty tree, in the order given: queue-bucket.delete's first writes,
// checkpointed before it releases anything, so a delete that fails after
// them leaves a bucket that lists empty.
func RootEmptied(name string, expect cid.Cid) RootEmptyWrites {
	var expectBytes []byte
	if expect.Defined() {
		expectBytes = expect.Bytes()
	}
	return RootEmptyWrites{
		Lock: Statement{`SELECT 1 FROM ingot.buckets WHERE name = $1 FOR UPDATE`, []any{name}},
		Swap: Statement{`UPDATE ingot.buckets SET root_cid = NULL, forge_root_cid = NULL
			WHERE name = $1 AND root_cid IS NOT DISTINCT FROM $2`, []any{name, expectBytes}},
		Journal: Statement{`DELETE FROM ingot.catalog_journal WHERE bucket = $1`, []any{name}},
	}
}

// Deleted is the write that removes bucket name while it lives in space,
// which queue-bucket.delete commits. It is a guard: a bucket gone, or the
// name held by a bucket in another space, fails the task's commit.
func Deleted(name string, space did.DID) Statement {
	return Statement{`DELETE FROM ingot.buckets WHERE name = $1 AND space = $2`, []any{name, space.String()}}
}

// VersioningSet is the write that sets bucket name's versioning state, which
// must be enabled or suspended. It is a guard: a bucket gone fails the task's
// commit.
func VersioningSet(name string, v VersioningState) (Statement, error) {
	if v != VersioningEnabled && v != VersioningSuspended {
		return Statement{}, fmt.Errorf("registry: set versioning %q: invalid state %q", name, v)
	}
	return Statement{`UPDATE ingot.buckets SET versioning = $1 WHERE name = $2`, []any{string(v), name}}, nil
}

// LockConfigSet is the write that stores bucket name's object-lock
// configuration. It is a guard: a bucket gone fails the task's commit.
func LockConfigSet(name string, cfg []byte) Statement {
	return Statement{`UPDATE ingot.buckets SET object_lock_config = $1 WHERE name = $2`, []any{cfg, name}}
}

// TaggingSet is the write that stores bucket name's tag set; nil clears it.
// It is a guard: a bucket gone fails the task's commit.
func TaggingSet(name string, tags []byte) Statement {
	return Statement{`UPDATE ingot.buckets SET bucket_tagging = $1 WHERE name = $2`, []any{tags, name}}
}

// CORSSet is the write that stores bucket name's own CORS configuration
// document; nil clears it. It is a guard: a bucket gone fails the task's
// commit.
func CORSSet(name string, cfg []byte) Statement {
	return Statement{`UPDATE ingot.buckets SET cors_config = $1 WHERE name = $2`, []any{cfg, name}}
}

// EncryptionSet is the write that stores bucket name's default encryption;
// BucketEncryptionUnset clears it. It is a guard: a bucket gone fails the
// task's commit.
func EncryptionSet(name string, enc BucketEncryption) Statement {
	return Statement{`UPDATE ingot.buckets SET encryption = $1 WHERE name = $2`, []any{nullString(string(enc)), name}}
}

// ClosingSet is the write that marks bucket name closing, which
// queue-bucket.close commits. It is a guard: a bucket gone fails the task's
// commit.
func ClosingSet(name string) Statement {
	return Statement{`UPDATE ingot.buckets SET closing = true WHERE name = $1`, []any{name}}
}

// ClosingCleared is the write that reopens bucket name, which
// queue-bucket.delete checkpoints when Hilt refuses the delete. It is a
// guard: a bucket gone fails the task's commit.
func ClosingCleared(name string) Statement {
	return Statement{`UPDATE ingot.buckets SET closing = false WHERE name = $1`, []any{name}}
}
