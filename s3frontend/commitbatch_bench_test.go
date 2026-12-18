package s3frontend

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	msbucket "github.com/fil-forge/ingot/bucket"
	"github.com/fil-forge/ingot/queue/bucketqueue"
	"github.com/fil-forge/libforge/taskrunner"
)

// BenchmarkCommitsToOneBucket measures commits to one bucket from several
// writers at once: each alone in its own transaction, as a sync
// queue-bucket.commit, and queued for a worker to land together, as requests
// commit. Each commit puts one object with no body blobs, so the time is the
// commit's own: the splice, the append's fsync and the Postgres writes.
func BenchmarkCommitsToOneBucket(b *testing.B) {
	for _, writers := range []int{1, 8, 64} {
		for _, mode := range []string{"alone", "together"} {
			b.Run(fmt.Sprintf("%s/writers=%d", mode, writers), func(b *testing.B) {
				be, mem, _ := newRefTestBackend(b)
				ctx := context.Background()
				st, err := mem.Get(ctx, "bk")
				require.NoError(b, err, "bucket")
				node := testNode
				commit := func(n int64) error {
					key := fmt.Sprintf("key-%d", n)
					change := bucketqueue.KeyChange{Key: key, Put: &bucketqueue.PutChange{
						Manifest: &msbucket.ObjectManifest{Key: key, Created: time.Now().Unix(), Body: msbucket.Body{Size: 1}, ETag: "00000000000000000000000000000000"},
						HasBlobs: true,
					}}
					if mode == "together" {
						_, err := be.buckets.Commit(ctx, st, bucketqueue.Authority{}, change)
						return err
					}
					var buf bytes.Buffer
					if err := (&bucketqueue.BucketCommitTask{Bucket: st.Name, Changes: []bucketqueue.KeyChange{change}}).MarshalCBOR(&buf); err != nil {
						return err
					}
					_, err := mem.tasks.Run(ctx, taskrunner.Spec{
						Queue: bucketqueue.Name, Subject: bucketqueue.Subject(st.Space), Action: bucketqueue.CommitAction,
						Args: buf.Bytes(), Node: &node,
					})
					return err
				}

				var next atomic.Int64
				errs := make(chan error, writers)
				var wg sync.WaitGroup
				b.ResetTimer()
				for range writers {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for {
							n := next.Add(1)
							if n > int64(b.N) {
								return
							}
							if err := commit(n); err != nil {
								errs <- err
								return
							}
						}
					}()
				}
				wg.Wait()
				b.StopTimer()
				close(errs)
				for err := range errs {
					require.NoError(b, err, "commit")
				}
				b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "commits/s")
			})
		}
	}
}
