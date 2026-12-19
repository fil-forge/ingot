# Rate-limited local copies in Ingot

Status: implemented, off by default.

With `cache_write_rate` set, a blob gets a local copy in the cache only if
a node-wide token bucket holds the blob's stored size. A blob the bucket
cannot cover keeps no copy, its reads go to the provider, and its PUT goes
on unaffected.

## The problem

A PUT tees each blob through one `io.MultiWriter` to the provider's PUT
pipe, the hash and a temporary file in the cache (`WriteSizedBlob` and
`localCopy`, `s3frontend/stream.go`). The write to the file is synchronous,
so when the cache disk cannot keep up and the filesystem throttles
`write()`, every PUT slows to the disk's rate. On one production node the
cache disk set the ingest rate. `cache_writes: false`
removes the cap but sends every read-after-write to the provider, which is
wrong for general traffic.

## Design

S3 requires a Content-Length, and `SplitSizedBody` calls `WriteSizedBlob`
with each blob's exact length, so a blob's stored size (its envelope, for
an encrypted blob) is known before its first byte. `localCopy` takes that
size.

The limiter (`s3frontend/cachelimit.go`) is a token bucket over
`golang.org/x/time/rate`: it starts full, refills continuously at
`cache_write_rate` bytes a second, and holds at most `cache_write_burst`
bytes. Before a blob's copy starts, the write asks it to admit the blob's
stored size. If the bucket holds that many tokens, it takes them and the
copy proceeds as it does with the limiter off. Otherwise the blob gets no
copy, counted `skipped`. Under sustained load above the rate, small blobs
take the tokens as they refill, so the blobs skipped are mostly the large
ones. Tokens are never returned, even when a copy is later discarded. One
limiter serves the node and is safe for concurrent PUTs; it reads an
injectable clock.

A copy writes through a `bufio.Writer` over its `TempBlob`, sized 1 MiB or
the blob's stored size when smaller, so the file takes writes of up to
1 MiB rather than the body's small reads: fewer
system calls, and writes that match 1 MiB records. `kept` flushes the
buffer before closing the file, and a failed flush discards the copy like
any failed write. `discard` drops the buffer without flushing it. The
buffer is on whether or not the limiter is: the bytes that reach the file
are the same either way, and one code path is simpler to test than two.
It holds up to 1 MiB of memory per blob being written, or the blob's size
when smaller.

`localCopy.Write` swallows its errors: a failed create, write,
flush or close discards the copy without failing the PUT.

## Why the PUT stops waiting

A filesystem buffers writes in memory and writes them to disk later.
`write()` returns at memory speed until the buffered bytes pass a
threshold, then the filesystem delays it. On ZFS that threshold is
`zfs_delay_min_dirty_percent` (60%) of `zfs_dirty_data_max`, and ZFS starts
writing back at `zfs_dirty_data_sync_percent` (20%) of it, or after
`zfs_txg_timeout` (5 s). Behind the Linux page cache the dirty limits apply
(`vm.dirty_background_ratio` and `vm.dirty_ratio`, or their `_bytes`
forms): writeback starts at the background limit, and writers are delayed
from about halfway between the two.

If the rate is below the cache disk's sustained write rate, the disk
drains the buffer faster than copies fill it, so the bytes waiting never
exceed the burst plus what the filesystem holds before it starts writing
back (on ZFS, 20% of `zfs_dirty_data_max`, or 5 s of writes). Tokens are
taken when a blob starts and its bytes reach the file as it streams, so
copies that stall and then resume together can briefly buffer more than
the burst. With the burst under the delay threshold less the writeback
start (on ZFS, 40% of `zfs_dirty_data_max`; behind the page cache, half the
gap between the background and dirty limits), `write()` returns at memory
speed and PUTs never wait on the disk. The limiter does not adapt to the
disk: the operator sets the rate from the disk's measured sustained
write rate, say 70 to 80% of it, and a disk slower than the setting fills
the buffer and throttles PUTs. A write that hangs in the kernel
still blocks its PUT, as it does with the limiter off.

## Configuration

| Key | Default | Meaning |
| --- | --- | --- |
| `cache_write_rate` | `0` | Bytes a second admitted into cache copies; 0 copies every blob |
| `cache_write_burst` | 1 GiB | Most bytes admitted at once |

Both are in bytes (the rate per second), and negative values are refused
at config load. With a rate set and `cache_writes` on, a burst below the largest blob a write stores (`max_blob_size`
and its encryption envelope) is refused too, since such a blob could never
be admitted. At the default `max_blob_size`, that blob is about 254 MiB.
Keep the burst under the filesystem's delay threshold less its writeback
start, less what other writers hold: on ZFS, every dataset in the pool;
behind the page cache, every filesystem on the host.

## Paths

The limiter applies to PutObject and to a CopyObject that writes a new
body: both reach `splitBody` through `ingestBody` (`s3frontend/object.go`,
`s3frontend/copy.go`) with the cache on. UploadPart and UploadPartCopy go
through `ingestPart` (`s3frontend/multipart.go`) with the cache off, and in
a region that codes `WriteSizedBlob` hands each piece to `writeStripe`
before any copy starts, so neither asks the limiter. Nor does any write
under `cache_writes: false`.

## Metrics

The README's local blob metrics table lists them:

| Metric | Meaning |
| --- | --- |
| `ingot.local_blobs.copies`, `ingot.local_blobs.copy_bytes` | Copies and their stored bytes, by `outcome`: `kept` (written whole; a write that then fails drops it uncounted), `skipped` or `discarded` |
| `ingot.local_blobs.copy_rate`, `ingot.local_blobs.copy_burst` | The configured rate and burst, while the limiter is on |
| `ingot.local_blobs.copy_tokens` | The bytes the limiter would admit now, reported only while the limiter is on |

A rising share of `skipped` bytes means writes outrun the rate.

## Open decisions

1. **Adjusting the rate from write latency.** The limiter could lower its
   rate when copy writes slow down. Recommendation: add it only if a fixed
   rate proves wrong in production.
2. **Defaults.** The rate is off and the burst is 1 GiB. Recommendation:
   keep the rate off by default, and set it per node from that node's
   measured cache disk rate; keep 1 GiB, which sits under 40% of
   `zfs_dirty_data_max` on hosts where it is at its 4 GiB cap, and under
   the page cache's delay point less its writeback start on hosts with
   about 20 GiB or more of free memory at the default ratios.
