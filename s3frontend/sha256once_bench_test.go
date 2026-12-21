package s3frontend

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/fil-forge/ucantone/did"
	"github.com/fil-forge/versitygw/s3api/utils"
	"github.com/fil-forge/versitygw/s3response"
	"github.com/ipfs/go-cid"
	"github.com/stretchr/testify/require"

	msbucket "github.com/fil-forge/ingot/bucket"
	"github.com/fil-forge/ingot/internal/testfakes"
	"github.com/fil-forge/ingot/uploader"
)

// drainUploader is a provider that takes every streamed blob and drains it
// without hashing or keeping it, so a benchmark of the write path measures
// the gateway's own passes over the body.
type drainUploader struct {
	testfakes.NopUploader
	mu   sync.Mutex
	next uint64
}

func (d *drainUploader) StartBlob(_ context.Context, _ did.DID, size int64) (uploader.StreamedBlob, error) {
	d.mu.Lock()
	d.next++
	n := d.next
	d.mu.Unlock()
	var b [9]byte
	binary.BigEndian.PutUint64(b[1:], n)
	b[0] = 'a'
	add := cid.NewCidV1(cid.Raw, mustSum(b[:]))
	b[0] = 'c'
	accept := cid.NewCidV1(cid.Raw, mustSum(b[:]))
	return uploader.StreamedBlob{Size: size, AddTask: add, AcceptTask: accept, PutInvocation: b[:]}, nil
}

func (d *drainUploader) PutBlob(_ context.Context, _ uploader.StreamedBlob, body io.Reader) error {
	_, err := io.Copy(sink{}, body)
	return err
}

// cpuTime is the process's user and system CPU time, every goroutine's.
func cpuTime(tb testing.TB) time.Duration {
	var ru syscall.Rusage
	require.NoError(tb, syscall.Getrusage(syscall.RUSAGE_SELF, &ru))
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

// BenchmarkPutObjectSHA256 measures Backend.PutObject of one-blob bodies as
// the request reaches it: a header-signed payload is versitygw's SHA-256
// reader, x-amz-checksum-sha256 is set or not, and the bucket stores bodies
// as received or encrypted. The provider drains without hashing and no
// local copy is kept. cpu-ns/B is the process's CPU time over the timed
// operations, per body byte, so the background MD5 and the pipe to the
// provider count.
func BenchmarkPutObjectSHA256(b *testing.B) {
	for _, size := range []int64{64 << 20, 236 << 20} {
		for _, bc := range []struct {
			name      string
			signed    bool
			checksum  bool
			encrypted bool
		}{
			{"signed+checksum", true, true, false},
			{"signed", true, false, false},
			{"unsigned+checksum", false, true, false},
			{"encrypted/signed+checksum", true, true, true},
		} {
			b.Run(fmt.Sprintf("%dMiB/%s", size>>20, bc.name), func(b *testing.B) {
				ctx := context.Background()
				mem := newTestStore(b)
				be, _, _ := newRefTestBackendOver(b, mem, newRetainedLog(b, mem), msbucket.DefaultMaxBlobSize, func(d *Deps) {
					d.Streaming = &drainUploader{}
					d.DropAcceptedBodies = true
				})
				if !bc.encrypted {
					be.allowNoneEncryption = true
					require.NoError(b, be.PutBucketEncryption(ctx, "bk", sseConfig(sseNone)))
				}
				data := benchData(size)
				bucket := "bk"
				b.SetBytes(size)
				b.ReportAllocs()
				var cpu time.Duration
				b.ResetTimer()
				b.StopTimer()
				for i := 0; i < b.N; i++ {
					// Distinct bytes and keys, so no write meets another's
					// blob or supersedes another's version.
					binary.BigEndian.PutUint64(data, uint64(i)+1)
					sum := sha256.Sum256(data)
					in := s3response.PutObjectInput{Bucket: &bucket, ContentLength: &size, Body: bytes.NewReader(data)}
					key := fmt.Sprintf("k%d", i)
					in.Key = &key
					if bc.signed {
						hr, err := utils.NewHashReader(in.Body, hex.EncodeToString(sum[:]), utils.HashTypeSha256Hex)
						require.NoError(b, err)
						in.Body = hr
					}
					if bc.checksum {
						ck := base64.StdEncoding.EncodeToString(sum[:])
						in.ChecksumSHA256 = &ck
					}
					start := cpuTime(b)
					b.StartTimer()
					_, err := be.PutObject(ctx, in)
					b.StopTimer()
					cpu += cpuTime(b) - start
					require.NoError(b, err)
				}
				b.ReportMetric(float64(cpu.Nanoseconds())/float64(size)/float64(b.N), "cpu-ns/B")
			})
		}
	}
}
