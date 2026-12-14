package cmd

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/spf13/cobra"
	"go.uber.org/zap"

	"github.com/fil-forge/ingot/config"
	"github.com/fil-forge/ingot/queue/spacequeuelib"
	"github.com/fil-forge/ingot/queue/spaceshardqueue"
	"github.com/fil-forge/ingot/queue/spacestripequeue"
	"github.com/fil-forge/ingot/registry"
	"github.com/fil-forge/libforge/taskrunner"
)

// stalledPage is how many stalled intents one query lists.
const stalledPage = 500

// releaseQueues are the queues a release runs on: a blob's, and a stripe's.
var releaseQueues = []string{spaceshardqueue.Name, spacestripequeue.Name}

func newReleaseStalledCmd() *cobra.Command {
	var olderThan, wait time.Duration
	var limit int
	cmd := &cobra.Command{
		Use:   "release-stalled",
		Short: "Queue the release of uploads left in the uploading state, and report how each release ends",
		Long: `Queue the release of uploads left in the uploading state, and report how each
release ends.

An upload intent stays "uploading" from before a blob's first network call
until a row records the outcome. An add that failed, or a process that stopped,
after the provider accepted the blob could once leave it there for good, with
the provider keeping a blob nothing refers to, its spooled copy on this node's
disk, and the stalled-uploads gauge counting it. Adds now record what releases
their blob before they send the conclude, so no new upload ends up stalled;
this command clears the ones that already have.

For each intent still uploading since longer than --older-than ago, it queues
a release of the blob from the bucket's space, unless one is pending already,
then waits up to --wait for the releases to finish and prints a line for each:
released, or failed with the reason, or still pending. An intent with piece
rows is an erasure coding stripe's, and its release is a stripe's. The
releases run in the serving daemon, which must be up; this command only
queues them and watches. The intents are taken oldest first, up to --limit of
them.

A release carries the authority the write captured for it, taken from the
failed add that stranded the upload while that task is still in the queue:
the cleanup delegations the auth service issues with each write, which last
eight days. A release with none runs with the space's captured authority,
from its latest write within the hour, and one that finds none either keeps
retrying until a write to the space brings some; it is reported as still
pending. Run where the daemon runs, with its config. The command exits
non-zero when a release failed or is still pending at the deadline.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(cfgFile)
			if err != nil {
				return err
			}
			if cfg.PostgresDSN == "" {
				return errors.New("release-stalled needs postgres_dsn")
			}
			pool, err := openPool(cmd.Context(), cfg.PostgresDSN)
			if err != nil {
				return err
			}
			defer pool.Close()
			sum, err := releaseStalled(cmd.Context(), pool, time.Now().Add(-olderThan), limit, wait, cmd.OutOrStdout())
			if err != nil {
				return err
			}
			return sum.err()
		},
	}
	cmd.Flags().DurationVar(&olderThan, "older-than", time.Hour, "release uploads stalled for longer than this")
	cmd.Flags().DurationVar(&wait, "wait", 10*time.Minute, "how long to wait for the releases before reporting")
	cmd.Flags().IntVar(&limit, "limit", 10000, "the most uploads to release in one run")
	return cmd
}

// stalledSummary counts what releaseStalled queued and how it ended.
type stalledSummary struct {
	// Queued is the releases this run queued, WithAuthority those of them
	// carrying the authority their write captured, and Pending those a
	// stalled upload already had, which the run waited for too.
	Queued, WithAuthority, Pending int
	// Released, Failed and Unfinished are how the releases ended by the
	// deadline: a result recorded, a failure recorded, or neither yet.
	Released, Failed, Unfinished int
}

// err is the error the command exits with, for a release that failed or
// has not finished.
func (s stalledSummary) err() error {
	if s.Failed == 0 && s.Unfinished == 0 {
		return nil
	}
	return fmt.Errorf("%d releases failed and %d are still pending", s.Failed, s.Unfinished)
}

// stalledRelease is one stalled upload and the release that stands for it.
type stalledRelease struct {
	intent registry.UploadIntent
	task   taskrunner.TaskID
	queued bool
}

// releaseStalled queues a release for each upload stalled since before,
// oldest first up to limit, waits up to wait for the releases to finish, and
// writes a line for each to out. The releases run in the serving daemon; the
// runner here is never started, and registers the release action of each
// queue only so it may submit it.
//
// A stalled upload has no manifest to say whether it is a blob or a stripe,
// so its piece rows do: a stripe's add writes them with its intent, before
// it concludes. That decides the queue its release is built for.
func releaseStalled(ctx context.Context, pool *pgxpool.Pool, before time.Time, limit int, wait time.Duration, out io.Writer) (stalledSummary, error) {
	var sum stalledSummary
	reg := registry.NewPostgres(pool)
	r, err := taskrunner.New(pool, taskrunner.Options{
		Schema: ingotSchema,
		Queues: []taskrunner.QueueOptions{{Name: spaceshardqueue.Name}, {Name: spacestripequeue.Name}},
		Logger: zap.NewNop(),
	})
	if err != nil {
		return sum, err
	}
	for _, queue := range releaseQueues {
		err = r.Handle(queue, spacequeuelib.ReleaseAction, func(context.Context, *taskrunner.Exec, taskrunner.Task) ([]byte, error) {
			return nil, errors.New("the release runs in the serving daemon")
		})
		if err != nil {
			return sum, err
		}
	}

	stalled, err := listStalled(ctx, reg, before, limit)
	if err != nil {
		return sum, err
	}
	if len(stalled) == 0 {
		fmt.Fprintf(out, "no uploads stalled since before %s\n", before.Format(time.RFC3339))
		return sum, nil
	}
	subjects := make([]string, len(stalled))
	queues := make([]string, len(stalled))
	onQueue := map[string][]string{}
	for i, in := range stalled {
		subjects[i] = spacequeuelib.Subject(in.Space, in.Digest)
		pieces, err := reg.StripePieces(ctx, in.Space, in.Digest)
		if err != nil {
			return sum, fmt.Errorf("stripe pieces of %s: %w", subjects[i], err)
		}
		queues[i] = spaceshardqueue.Name
		if len(pieces) > 0 {
			queues[i] = spacestripequeue.Name
		}
		onQueue[queues[i]] = append(onQueue[queues[i]], subjects[i])
	}
	pending := map[string][]taskrunner.TaskID{}
	for _, queue := range releaseQueues {
		found, err := r.Pending(ctx, queue, onQueue[queue], taskrunner.WithActions(spacequeuelib.ReleaseAction))
		if err != nil {
			return sum, fmt.Errorf("pending releases: %w", err)
		}
		maps.Copy(pending, found)
	}
	releases := make([]stalledRelease, 0, len(stalled))
	var specs []taskrunner.Spec
	var toQueue []int
	for i, in := range stalled {
		if ids := pending[subjects[i]]; len(ids) > 0 {
			// The latest release stands for the upload: a release waiting to
			// retry is not replaced, so a blob can have more than one.
			releases = append(releases, stalledRelease{intent: in, task: ids[len(ids)-1]})
			sum.Pending++
			continue
		}
		build := blobRelease
		if queues[i] == spacestripequeue.Name {
			build = stripeRelease
		}
		spec, own, err := build(ctx, r, in)
		if err != nil {
			return sum, err
		}
		if own {
			sum.WithAuthority++
		}
		specs = append(specs, spec)
		toQueue = append(toQueue, len(releases))
		releases = append(releases, stalledRelease{intent: in, queued: true})
	}
	if len(specs) > 0 {
		ids, err := r.SubmitAll(ctx, specs)
		if err != nil {
			return sum, fmt.Errorf("queue releases: %w", err)
		}
		for j, i := range toQueue {
			releases[i].task = ids[j]
		}
		sum.Queued = len(ids)
	}
	fmt.Fprintf(out, "queued %d releases, %d with the write's own authority, %d pending already; waiting up to %s\n", sum.Queued, sum.WithAuthority, sum.Pending, wait)

	ended, err := awaitReleases(ctx, pool, releases, wait)
	if err != nil {
		return sum, err
	}
	for _, rel := range releases {
		o := ended[rel.task]
		switch {
		case o.state == "succeeded":
			sum.Released++
		case o.state == "failed":
			sum.Failed++
		default:
			sum.Unfinished++
		}
		fmt.Fprintf(out, "%-9s  %s  %s  %d bytes  %s\n", o.word(), rel.intent.Space, hex.EncodeToString(rel.intent.Digest), rel.intent.Size, o.detail())
	}
	fmt.Fprintf(out, "released %d, failed %d, pending %d\n", sum.Released, sum.Failed, sum.Unfinished)
	if sum.Unfinished > 0 {
		fmt.Fprintln(out, "a release still pending keeps retrying; one with no authority waits for a write to its space")
	}
	return sum, nil
}

// blobRelease returns the release, due now, of the stalled blob in, and
// whether it carries the authority the blob's write captured: that of the
// latest failed add of the blob that carries any. A release with none runs
// with the space's captured authority.
func blobRelease(ctx context.Context, r *taskrunner.Runner, in registry.UploadIntent) (taskrunner.Spec, bool, error) {
	var release spaceshardqueue.ReleaseTask
	var own bool
	err := failedAdds(ctx, r, spaceshardqueue.Name, spacequeuelib.Subject(in.Space, in.Digest), func(args []byte) {
		var add spaceshardqueue.AddTask
		if err := add.UnmarshalCBOR(bytes.NewReader(args)); err != nil {
			return
		}
		if len(add.Release.RemoveProofs) > 0 || len(add.Release.AbortProofs) > 0 {
			release, own = add.Release, true // the latest wins
		}
	})
	if err != nil {
		return taskrunner.Spec{}, false, err
	}
	spec, err := spaceshardqueue.ReleaseSpec(in.Space, in.Digest, registry.DueNow(), release)
	return spec, own, err
}

// stripeRelease is blobRelease for the stalled stripe in.
func stripeRelease(ctx context.Context, r *taskrunner.Runner, in registry.UploadIntent) (taskrunner.Spec, bool, error) {
	var release spacestripequeue.ReleaseTask
	var own bool
	err := failedAdds(ctx, r, spacestripequeue.Name, spacequeuelib.Subject(in.Space, in.Digest), func(args []byte) {
		var add spacestripequeue.AddTask
		if err := add.UnmarshalCBOR(bytes.NewReader(args)); err != nil {
			return
		}
		if len(add.Release.Proofs) > 0 {
			release, own = add.Release, true // the latest wins
		}
	})
	if err != nil {
		return taskrunner.Spec{}, false, err
	}
	spec, err := spacestripequeue.ReleaseSpec(in.Space, in.Digest, registry.DueNow(), release)
	return spec, own, err
}

// failedAdds calls each with the arguments of every failed add on queue and
// subject that has any, oldest first.
func failedAdds(ctx context.Context, r *taskrunner.Runner, queue, subject string, each func(args []byte)) error {
	var after taskrunner.TaskID
	for {
		failed, err := r.ListFailed(ctx, queue, subject, after, stalledPage)
		if err != nil {
			return fmt.Errorf("failed adds of %s: %w", subject, err)
		}
		for _, f := range failed {
			if f.Task.Action == spacequeuelib.AddAction && len(f.Task.Args) > 0 {
				each(f.Task.Args)
			}
		}
		if len(failed) < stalledPage {
			return nil
		}
		after = failed[len(failed)-1].Task.ID
	}
}

// listStalled lists the uploads stalled since before, oldest first, up to
// limit.
func listStalled(ctx context.Context, reg *registry.Postgres, before time.Time, limit int) ([]registry.UploadIntent, error) {
	var stalled []registry.UploadIntent
	var after *registry.UploadIntent
	for len(stalled) < limit {
		page, err := reg.StalledIntents(ctx, before, after, min(stalledPage, limit-len(stalled)))
		if err != nil {
			return nil, err
		}
		stalled = append(stalled, page...)
		if len(page) < stalledPage {
			break
		}
		after = &page[len(page)-1]
	}
	return stalled, nil
}

// releaseOutcome is a release task's row as last read.
type releaseOutcome struct {
	state    string
	result   []byte
	err      *string
	attempts int
	// gone is set for a task no row names any more: replaced by a later
	// release, or deleted past its retention.
	gone bool
}

func (o releaseOutcome) word() string {
	switch {
	case o.gone:
		return "gone"
	case o.state == "succeeded" && string(o.result) == spacequeuelib.ReleasedResult:
		return "released"
	case o.state == "succeeded":
		return "done"
	case o.state == "failed":
		return "failed"
	}
	return "pending"
}

func (o releaseOutcome) detail() string {
	switch {
	case o.gone:
		return "no task row: replaced by a later release, or finished and past retention"
	case o.state == "succeeded" && string(o.result) != spacequeuelib.ReleasedResult:
		return "nothing to release: " + string(o.result)
	case o.state == "failed" && o.err != nil:
		return *o.err
	case o.state == "pending" && o.attempts > 0 && o.err != nil:
		return fmt.Sprintf("retrying after %d failed attempts: %s", o.attempts, *o.err)
	}
	return ""
}

// awaitReleases reads the releases' rows until none is pending or wait has
// passed, and returns the last read of each by task ID.
func awaitReleases(ctx context.Context, pool *pgxpool.Pool, releases []stalledRelease, wait time.Duration) (map[taskrunner.TaskID]releaseOutcome, error) {
	ids := make([]taskrunner.TaskID, len(releases))
	for i, rel := range releases {
		ids[i] = rel.task
	}
	deadline := time.Now().Add(wait)
	for {
		ended, err := readReleases(ctx, pool, ids)
		if err != nil {
			return nil, err
		}
		pending := 0
		for _, o := range ended {
			if o.state == "pending" {
				pending++
			}
		}
		if pending == 0 || !time.Now().Before(deadline) {
			return ended, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(min(time.Second, time.Until(deadline))):
		}
	}
}

// readReleases reads the rows of the release tasks ids, each from the queue
// that holds it. A task without a row is reported gone.
func readReleases(ctx context.Context, pool *pgxpool.Pool, ids []taskrunner.TaskID) (map[taskrunner.TaskID]releaseOutcome, error) {
	out := make(map[taskrunner.TaskID]releaseOutcome, len(ids))
	for _, id := range ids {
		out[id] = releaseOutcome{gone: true}
	}
	for _, queue := range releaseQueues {
		rows, err := pool.Query(ctx, `SELECT id, state, result, error, attempts FROM `+taskrunner.TasksTable(ingotSchema, queue)+` WHERE id = ANY($1)`, ids)
		if err != nil {
			return nil, fmt.Errorf("read releases: %w", err)
		}
		for rows.Next() {
			var id taskrunner.TaskID
			var o releaseOutcome
			if err := rows.Scan(&id, &o.state, &o.result, &o.err, &o.attempts); err != nil {
				rows.Close()
				return nil, fmt.Errorf("read releases: %w", err)
			}
			out[id] = o
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	return out, nil
}
