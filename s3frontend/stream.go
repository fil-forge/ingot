package s3frontend

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"io"
	"sync"
	"time"

	"github.com/filecoin-project/go-fee"
	"github.com/filecoin-project/go-fee/aesstream"
	"github.com/multiformats/go-multihash"
	"go.opentelemetry.io/otel/attribute"
	"go.uber.org/zap"

	"github.com/fil-forge/ingot/blockstore"
	"github.com/fil-forge/ingot/internal/tracing"
	"github.com/fil-forge/ingot/uploader"
)

// This file is the streaming body write path (the trailer-hash RFC). A
// blob's plaintext length is known before its first byte, so its envelope
// length is known too, and it is allocated by size and hash function alone:
// its stored bytes go to the provider as the body arrives, and the digest is
// computed on the way. A write that keeps a local copy tees the same bytes
// into the cache (see localCopy).
//
// Until the upload is parked or accepted the provider knows it only by its
// /blob/add task. A stream that fails aborts its allocation there and then.
// One abandoned by a request that died is never concluded, and the provider
// expires it within a day: an unaccepted blob counts toward no space's usage
// and is never served, so nothing needs to abort it sooner.

// WriteSizedBlob implements bucket.SizedBlobWriter: r yields exactly n
// plaintext bytes, which go to the provider as they are read. A failed send
// fails the write, and its allocation is aborted.
func (w *bodyWriter) WriteSizedBlob(ctx context.Context, r io.Reader, n int64) (_ multihash.Multihash, err error) {
	if w.stripes != nil {
		return w.writeStripe(ctx, r, n)
	}
	ctx, span := tracing.Start(ctx, "blob.stream", attribute.Int64("ingot.blob.plaintext_bytes", n))
	defer func() { tracing.End(span, err) }()

	chunk, err := w.seal(r, n)
	if err != nil {
		return nil, err
	}
	defer chunk.Close()
	body, stored, desc, cek := chunk.body, chunk.size, chunk.desc, chunk.cek
	span.SetAttributes(attribute.Int64("ingot.blob.bytes", stored))

	sb, err := w.stream.StartBlob(ctx, w.space, stored)
	if err != nil {
		return nil, fmt.Errorf("s3frontend: start blob: %w", err)
	}
	local := w.localCopy(stored)
	// Every stored byte is written to the PUT, the hash and the local copy.
	// A failed PUT stops the copy, and a body that fails or ends early fails
	// the PUT with it, so the provider never receives a body that ends early
	// and looks complete.
	pr, pw := io.Pipe()
	putDone := make(chan error, 1)
	go func() {
		err := w.stream.PutBlob(ctx, sb, pr)
		// Nothing reads the pipe from here on; unblock the copy.
		if err != nil {
			pr.CloseWithError(err)
		} else {
			pr.CloseWithError(errPutFinished)
		}
		putDone <- err
	}()
	// A body stored as received that is this one blob has its SHA-256
	// computed by a reader of the request (see bodyWriter.wholeSHA256),
	// final once the copy has read the blob's end. Any other blob is hashed
	// here.
	var hasher hash.Hash
	whole := w.plaintext && w.wholeSHA256 != nil && n == w.wholeSize
	dst := io.MultiWriter(pw, local)
	if whole {
		span.SetAttributes(attribute.String("ingot.blob.digest_source", "body"))
	} else {
		hasher = sha256.New()
		dst = io.MultiWriter(pw, hasher, local)
		span.SetAttributes(attribute.String("ingot.blob.digest_source", "stream"))
	}
	got, err := io.Copy(dst, body)
	if err != nil {
		pw.CloseWithError(err)
		putErr := <-putDone
		local.discard()
		// The request may have ended with the body; the abort should not.
		w.abandon(context.WithoutCancel(ctx), sb)
		// net/http closes a failed PUT's body before PutBlob returns, so the
		// copy can fail on the closed pipe first and hide the PUT's own
		// error, a provider's 502 among them.
		if putErr != nil && errors.Is(err, io.ErrClosedPipe) {
			return nil, fmt.Errorf("s3frontend: put blob: %w", putErr)
		}
		return nil, fmt.Errorf("s3frontend: stream blob: %w", err)
	}
	pw.Close()
	if putErr := <-putDone; putErr != nil {
		local.discard()
		w.abandon(context.WithoutCancel(ctx), sb)
		return nil, fmt.Errorf("s3frontend: put blob: %w", putErr)
	}
	if got != sb.Size {
		local.discard()
		w.abandon(context.WithoutCancel(ctx), sb)
		return nil, fmt.Errorf("s3frontend: blob of %d bytes was allocated %d", got, sb.Size)
	}
	var sum []byte
	if whole {
		sum = w.wholeSHA256()
		w.wholeSHA256 = nil
		if len(sum) != sha256.Size {
			local.discard()
			w.abandon(context.WithoutCancel(ctx), sb)
			return nil, fmt.Errorf("s3frontend: blob digest: the body's SHA-256 is %d bytes, want %d", len(sum), sha256.Size)
		}
	} else {
		sum = hasher.Sum(nil)
	}
	digest, err := multihash.Encode(sum, multihash.SHA2_256)
	if err != nil {
		local.discard()
		w.abandon(context.WithoutCancel(ctx), sb)
		return nil, fmt.Errorf("s3frontend: blob digest: %w", err)
	}
	if err := w.record(ctx, digest, cek, encWrite{desc: desc, storedSize: got, streamed: sb, local: local.kept()}); err != nil {
		return nil, err
	}
	span.SetAttributes(attribute.String("ingot.blob.result", "streamed"))
	return digest, nil
}

// sealedChunk is one chunk of a body as it is stored: the plaintext itself,
// or its FEE envelope, the descriptor's header and then the ciphertext.
type sealedChunk struct {
	body io.Reader
	// size is the stored byte count, known before the first byte is read.
	size int64
	// desc and cek are the envelope's descriptor and key; a plaintext chunk
	// has neither.
	desc fee.BodyDescriptor
	cek  []byte
	enc  io.Closer
}

// Close ends the envelope's stream and wipes the key.
func (c *sealedChunk) Close() {
	if c.enc != nil {
		_ = c.enc.Close()
	}
	clear(c.cek)
}

// seal returns what is stored for the n plaintext bytes r yields. The caller
// closes it, which wipes the key.
func (w *bodyWriter) seal(r io.Reader, n int64) (*sealedChunk, error) {
	if w.plaintext {
		return &sealedChunk{body: r, size: n}, nil
	}
	cek := make([]byte, 32)
	if _, err := rand.Read(cek); err != nil {
		return nil, fmt.Errorf("s3frontend: generate CEK: %w", err)
	}
	// EncryptWithCEK internalizes the key before returning and the wrap
	// copies it; Close wipes this copy.
	rc, desc, err := fee.EncryptWithCEK(r, cek, w.recipients, fee.WithPlaintextLength(n))
	if err != nil {
		clear(cek)
		return nil, fmt.Errorf("s3frontend: encrypt blob: %w", err)
	}
	chunk := &sealedChunk{body: rc, desc: desc, cek: cek, enc: rc}
	chunkSize, err := desc.ChunkSize()
	if err != nil {
		chunk.Close()
		return nil, fmt.Errorf("s3frontend: encrypt blob: %w", err)
	}
	chunk.size = desc.HeaderLen + aesstream.EncryptedSize(n, chunkSize)
	return chunk, nil
}

// localCopy starts the copy in the cache of a blob that stores n bytes,
// when the write keeps one and the cache write limit admits it. The cache is
// only an optimisation, so a copy that is not admitted, cannot be started,
// or whose write fails, is dropped and the upload goes on without it.
func (w *bodyWriter) localCopy(n int64) *localCopy {
	if w.cache == nil {
		return &localCopy{}
	}
	if w.cacheLimit != nil && !w.cacheLimit.admit(n) {
		w.countCopy(copySkipped, n)
		return &localCopy{}
	}
	t, err := w.cache.CreateTemp()
	if err != nil {
		w.logger.Warn("could not start a blob's local copy; it is not cached", zap.Error(err))
		w.countCopy(copyDiscarded, n)
		return &localCopy{}
	}
	return newLocalCopy(t, n, w.logger, w.countCopy)
}

// countCopy records a copy's outcome, when the write counts them.
func (w *bodyWriter) countCopy(outcome string, n int64) {
	if w.copies != nil {
		w.copies(outcome, n)
	}
}

// copyBufferSize is the size of the writes a local copy makes to its file:
// a blob streams in the small reads of its body, and the file takes them in
// fewer, larger writes.
const copyBufferSize = 1 << 20

// localCopy writes to a blob's temporary file in the cache, through a
// buffer, until a write fails, then discards the file and what follows. It
// never fails itself, so the stream it tees from carries on.
type localCopy struct {
	t      *blockstore.TempBlob
	buf    *bufio.Writer // over t
	n      int64         // the blob's stored size, for the outcome count
	logger *zap.Logger
	count  func(outcome string, n int64) // nil counts nothing
}

// newLocalCopy returns a copy of a blob of n stored bytes into t. count, if
// set, records whether the copy was kept or discarded. The buffer is
// copyBufferSize, or n when the blob is smaller, so a small blob does not
// allocate a large buffer.
func newLocalCopy(t *blockstore.TempBlob, n int64, logger *zap.Logger, count func(outcome string, n int64)) *localCopy {
	return &localCopy{t: t, buf: bufio.NewWriterSize(t, int(min(n, copyBufferSize))), n: n, logger: logger, count: count}
}

func (l *localCopy) Write(p []byte) (int, error) {
	if l.t != nil {
		if _, err := l.buf.Write(p); err != nil {
			l.logger.Warn("writing a blob's local copy failed; it is not cached", zap.Error(err))
			l.discard()
		}
	}
	return len(p), nil
}

// discard drops the copy, and its buffer unwritten.
func (l *localCopy) discard() {
	if l.t == nil {
		return
	}
	l.t.Discard()
	l.t, l.buf = nil, nil
	l.counted(copyDiscarded)
}

// kept flushes and closes the finished copy and returns it, or nil when there
// is none: the copy waits for its object's other blobs without holding a
// file open.
func (l *localCopy) kept() *blockstore.TempBlob {
	if l.t == nil {
		return nil
	}
	if err := l.buf.Flush(); err != nil {
		l.logger.Warn("writing a blob's local copy failed; it is not cached", zap.Error(err))
		l.discard()
		return nil
	}
	if err := l.t.Close(); err != nil {
		l.logger.Warn("closing a blob's local copy failed; it is not cached", zap.Error(err))
		l.discard()
		return nil
	}
	t := l.t
	l.t, l.buf = nil, nil
	l.counted(copyKept)
	return t
}

func (l *localCopy) counted(outcome string) {
	if l.count != nil {
		l.count(outcome, l.n)
	}
}

// abandonTimeLimit bounds how long a request waits for a streamed upload's
// abort, which may run after the request's own context has ended. An abort cut
// short is left to the provider's expiry. Package-level so tests can shrink
// it.
var abandonTimeLimit = 10 * time.Second

// abandon releases a streamed upload's allocation on its provider. It is best
// effort, and waits at most abandonTimeLimit: an allocation whose abort fails
// is expired by the provider.
func (w *bodyWriter) abandon(ctx context.Context, sb uploader.StreamedBlob) {
	ctx, cancel := context.WithTimeout(ctx, abandonTimeLimit)
	defer cancel()
	if err := w.stream.AbortBlob(ctx, w.space, sb.AddTask); err != nil {
		w.logger.Warn("abandoning streamed upload failed; the provider expires it", zap.Stringer("add", sb.AddTask), zap.Error(err))
	}
}

// abandonStreamed releases the allocation of every blob the body has
// streamed, for a body that failed after streaming some: nothing will
// conclude them. The aborts run at once, so the wait is one abandon's at
// most, and outlive the request, as abandon's does.
func (w *bodyWriter) abandonStreamed(ctx context.Context) {
	ctx = context.WithoutCancel(ctx)
	var wg sync.WaitGroup
	for _, sb := range w.streamed() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.abandon(ctx, sb)
		}()
	}
	wg.Wait()
}

// errPutFinished closes the PUT's end of the pipe once the PUT has returned.
var errPutFinished = errors.New("s3frontend: put finished")
