# Adaptive local copies in Ingot

Status: proposed.

With `cache_writes_adaptive` on, a PUT hands its local copy to a writer that
runs beside the stream, so the stream never waits for the cache disk. Ingot
keeps copies while its own disk writes stay fast and starts fewer of them as
those writes slow down, and a blob without a copy reads from Piri, as an
evicted blob does today. With the key off, which is the default, a PUT
behaves exactly as it does today.

## 1. The problem

A PUT streams each body blob to Piri and writes the same bytes into a
`.tmp-*` file in the cache (`WriteSizedBlob`, `s3frontend/stream.go`). The
three destinations share one `io.MultiWriter`, which hands each chunk to the
Piri pipe, then to the hash, then to the file, in turn. The next chunk waits
for the file write, so a PUT runs no faster than the disk takes its copy, and
the two writes take turns instead of overlapping. The file is created
(`BlobCache.CreateTemp`) on the request goroutine before the first byte.

A production appliance measured on 2026-12-18:

| Measure | Value |
| --- | --- |
| Cache pool | Two NVMe drives, ZFS mirror, encrypted |
| Write rate per drive at 03:00 | 1.07 GB/s |
| Write rate per drive in the afternoon | 0.69 GB/s, drives about 75% busy throughout |
| Write transactions held in the ZFS write throttle | 99.5% |

A mirror writes every byte to both drives, so the node's ingest can never
exceed one drive's write rate, and that rate fell by a third over the day.
The catalog log and Postgres write to the same pool and wait in the same
throttle, so the copies also slow catalog commits and every Postgres write.

`cache_writes: false` removes the cap by keeping no copies at all. That suits
a node whose clients rarely read back what they write. For general traffic it
sends every read-after-write to Piri, even in the hours when the disk has
room for the copies.

## 2. How a PUT behaves with the key on

The stream never touches the filesystem. It copies each chunk into a buffer
taken from a node-wide queue budget and queues the buffer for the blob's
writer goroutine. The writer creates the temporary file on its first buffer,
writes the buffers in order, and closes the file at the end of the blob.

**The disk keeps up.** The writer drains the queue as fast as it fills. When
the blob ends, `WriteSizedBlob` records the blob with a handle to its pending
copy and goes on to the next blob. After Piri accepts the blob, `concludeBody`
asks the writer for the copy just before `Cache` adopts it. The writer has
long finished, so the copy is adopted under its digest before the PUT
answers, as today. A copy's last bytes overlap the object's later blobs and
Piri's accept.

**The disk falls behind.** Two things end a copy early, and the PUT waits for
neither:

- The queue budget is spent. The copy that cannot take a buffer is abandoned
  with reason `fell_behind`: it stops queuing and releases its buffers.
- The copy is still unfinished when `concludeBody` asks for it. It is
  abandoned with reason `unfinished`. This is how a small blob shows that the
  disk is behind, since its whole body fits in the queue.

An abandoned writer finishes the write it is in, closes and deletes its file,
and exits. Piri accepts the blob, which has no copy.

**The node is already backing off.** A node-wide limit caps how many copies
may be in flight (section 3). A blob that starts while the limit is reached
keeps no copy (reason `admission`), so it holds no queue memory and causes no
disk write.

**One owner per file.** Only the writer touches the `TempBlob`. Every way a
copy can end (kept, `fell_behind`, `unfinished`, a write error, a body error,
a Piri error, a size mismatch, a digest error) is a message to the writer.
The writer and the request settle the outcome with one compare-and-swap, and
a copy handed to adoption is one the writer has already closed. Today the
error branches of `WriteSizedBlob` call `Discard` on the request goroutine;
with a concurrent writer that would race a `Write` in progress and leave its
bytes on the in-flight count for good.

**Buffers.** The stream copies each chunk into a buffer it owns, because
`io.Copy` reuses its buffer as soon as `Write` returns. Buffers come from a
shared pool and are sized to the smaller of 1 MiB and the blob's stored size,
so a small blob charges the budget only its own bytes.

## 3. The signal and the limit

**Signal: the copies' own write delay.** The writer times each `write(2)`.
The node keeps, for each power-of-two write size, the lowest write time seen
in the last ten minutes (the base) and an exponentially weighted average of
recent write times. Pressure means the average exceeds twice the base. This
is the delay signal TCP Vegas and LEDBAT use. It compares a disk with itself,
so it needs no figure for any drive. It rises as soon as the filesystem starts
delaying ingot's writes, before any queue builds, and it does not depend on
how fast a client sends: many slow streams that together saturate a disk
raise it as surely as one fast stream does. On ZFS the write throttle delays
the `write(2)` call itself, and on Linux page-cache filesystems dirty-page
throttling does the same.

An abandonment for `fell_behind` or `unfinished` also counts as pressure. It
catches filesystems whose writes stay fast while the cost lands elsewhere,
such as NFS, where `write(2)` fills the client's page cache and `close(2)`
flushes the whole file.

**Limit: additive increase, multiplicative decrease.** The limit on copies in
flight starts uncapped.

- Pressure sets the limit to half the copies in flight at that moment, never
  below one, and starts a new epoch. Pressure is ignored until every copy in
  flight at the decrease has ended, so one burst of delay halves the limit
  once.
- A copy admitted in the current epoch that is kept, with no pressure during
  its life, raises the limit by 1/limit, and only if the copies in flight were
  at the limit when it was admitted. A node with spare room does not inflate
  its limit, so a surge after a lull starts from a limit near the last
  concurrency the disk sustained (the rule RFC 7661 sets for a sender that
  does not fill its window).
- Copies in flight include abandoned writers that have not yet exited. On a
  hung cache disk the limit falls to one, that slot stays held by the hung
  writer, and every later blob skips its copy. Today a hung cache disk hangs
  every PUT.

**Where it settles.** A disk that keeps up never shows pressure, so its limit
stays uncapped and every blob keeps a copy. Under sustained load the limit
climbs until ingot's writes start to be delayed, halves, and climbs again.
The pool therefore touches the edge of its throttle about once per cycle,
where today it stays deep inside. On ZFS the throttle's delay grows with dirty
data, so writes at its edge, ingot's and the other writers', wait far less
than at 99.5% held. The rule does not hold a fixed margin below the edge;
whether it should is open question 3.

The limit prefers nothing but arrival order: whichever blobs start while
there is room get copies, whatever their client, bucket or size.

## 4. Memory

The node-wide queue budget, `cache_write_queue_bytes` (default 64 MiB), bounds
all queued buffers together, whatever the number of concurrent PUTs (up to
4096 requests by default). When the budget is spent, the copy that needs a
buffer is abandoned. Queue memory is therefore at most the budget, plus the
pool's idle buffers, which the Go runtime frees. README "Sizing" states it.
Ingot sets no `GOMEMLIMIT`, so on a ZFS node this memory comes out of the ARC.

With the key off there is no queue and no budget.

## 5. Configuration

| Key | Default | Meaning |
| --- | --- | --- |
| `cache_writes_adaptive` | `false` | Write local copies beside the stream and back off when the disk slows. Off: today's behaviour. |
| `cache_write_queue_bytes` | `0` → 64 MiB | Bytes queued for local copies, node-wide. Used only with `cache_writes_adaptive`. |

Both apply only while `cache_writes` is on. Each key gets its environment
variable from its name, as every key does. The factor of two and the
ten-minute base window are constants until data argues for a key.

## 6. Metrics and spans

| Metric | Meaning |
| --- | --- |
| `ingot.local_blobs.copy_outcomes`, `ingot.local_blobs.copy_outcome_bytes` | Blobs, and their stored bytes, by `outcome`: `kept`, `admission`, `fell_behind`, `unfinished`, `write_error` (the file could not be created, written or closed; today this logs a warning and counts nothing) |
| `ingot.local_blobs.copy_wait_share` | Histogram of the share of a blob's stream time spent waiting on its local copy, buckets 0.01 to 1. Recorded with the key off too: it is the evidence for turning the key on. |
| `ingot.local_blobs.copy_write_seconds` | Histogram of the writer's `write(2)` times, buckets from 50 µs to 2 s |
| `ingot.local_blobs.copy_queue_bytes` | Bytes queued now, against the budget |
| `ingot.local_blobs.copy_limit` | The admission limit; not reported while uncapped |
| `ingot.local_blobs.copies_in_flight` | Copies in flight, including abandoned writers not yet exited |

The rate of `copy_outcomes` with an outcome other than `kept` is the one
query for "is the node backing off, and why". With the key off,
`copy_wait_share` near 1 means PUTs wait on the disk, which is the cue to
turn the key on.

The instruments come from `Deps.MeterProvider` beside the other
`ingot.local_blobs.*` ones, with explicit bucket bounds as
`ingot.s3.object_size` has. The gauges are unregistered in `CloseMetrics`,
and all of them go in the README's local disk metrics table. Panels and an
alert on the rate of `fell_behind` need a companion change in
fil-forge/infra-central.

The `blob.stream` span gains `ingot.blob.local`, one of the outcomes or `off`
(`cache_writes: false`).

## 7. Interactions

- **Read-after-write.** A blob without a copy is read from Piri through the
  layered blockstore's fallthrough, the path a blob whose copy failed or was
  evicted takes today (`TestStreamedPutObjectUncachedWhenTheCopyFails`). The
  PUT answers only after Piri accepts, and the reader resolves the blob from
  `blob_locations` (`registry.LocalLocator`, the only locator wired in
  `module.go`), written at accept. So a GET always finds the blob; only its
  latency changes, and `ingot.local_blobs.reads{tier}` shows how far the
  local share falls. With an indexer-backed locator the race on a digest not
  yet published would return, as `docs/architecture.md` records for
  `cache_writes: false`. Config validation refuses `cache_writes_adaptive`
  with such a locator if one lands.
- **Adoption stays on the PUT's path.** The rename and the access-time touch
  run in the `queue-shard.cache` task the PUT waits on. Each kept copy still
  pays them; under pressure there are fewer kept copies.
- **Budget.** In-flight bytes count toward `local_blob_max_bytes` as they land
  in the file, as today. Queued bytes are memory and count toward no disk
  budget. An abandoned copy's bytes leave the count when its writer deletes
  the file.
- **Eviction.** Unchanged. The sweeper never evicts a write in progress. A
  file left by a crash or a hung writer goes at startup or in the hourly
  orphan pass.
- **Shutdown.** No request waits for a writer, and `Drain` does not either.
  A writer still running at exit leaves a `.tmp-*` file, which nothing
  durable depends on and the next start deletes.
- **Crash.** Unchanged. A copy is never durable state.
- **`cache_writes: false`.** No copy, queue, writer or limit; the adaptive
  keys are ignored.
- **Other writes.** CopyObject's new body takes the same path as a PUT's.
  Multipart parts and stripes in a coding region keep no copy today and are
  unaffected. A duplicate digest still discards its copy at `record`.
- **Large objects.** Each blob is admitted on its own, so under load a
  multi-blob object can end up partly cached. Its uncached blobs read from
  Piri.

## 8. Out of scope

- Choosing what to cache by client, bucket, key or object size. Arrival order
  is the only preference.
- Filling the cache later for a blob stored without a copy.
- Measuring other writers directly. The signal is the delay of ingot's own
  writes; it reads no Postgres or catalog-log latency.
- Filesystem tuning, such as ZFS dirty-data limits or a separate log device.
- Durable copies. They stay unsynced.

## 9. Rollout

1. Release with the key off. Behaviour is unchanged; `copy_wait_share` is
   new. Read it on the appliance and on a node whose disk keeps up.
2. Turn the key on at the appliance. It works when:
   - ingest rises above one drive's write rate, 0.69 GB/s in the afternoon
     measurement;
   - most bytes stored without a copy are `admission`, and `fell_behind` and
     `unfinished` are a small share. A large share of either means the delay
     signal reacts too late on this pool;
   - the share of write transactions held in the ZFS write throttle falls
     well below 99.5%, and catalog commit and Postgres write latency fall
     toward their values at the 03:00 measurement;
   - the `reads{tier="local"}` share falls by about the share of bytes stored
     without a copy, and no read fails.
3. On a node whose disk keeps up, turn the key on. Nearly every copy is
   `kept`, `copy_limit` is never reported, and PUT latency does not rise.
4. Decide the default from steps 2 and 3.

Turning the key off rolls the change back; it leaves no state.

## 10. Tests

**Unit tests** run in `testing/synctest` bubbles, with no Postgres and no
sleeps. The writer takes its file through an unexported interface. The fake
disk wraps a real `TempBlob` in a temporary directory: it holds each write
until the test releases it, then delegates, so the cache's in-flight count is
real. Every test that holds the disk releases it in cleanup, since a bubble
fails if a goroutine is still blocked when the test returns.

- A copy whose disk keeps up writes every byte in order and is kept.
- A producer that reuses its buffer after `Write` returns, as `io.Copy`
  does, with the disk held: once released, the file holds the original bytes.
- With the disk held, a stream longer than the queue budget completes, the
  copy is `fell_behind`, and after release the file is gone and `InFlight()`
  is zero.
- With the disk held, a blob smaller than the budget completes, and asking
  for its copy returns at once with `unfinished`.
- Each error path (body error, Piri error, size mismatch, digest error, write
  error) with a write held, under `-race`: the file is gone and `InFlight()`
  returns to zero after release.
- Many concurrent copies on a held disk never queue more than the budget.
- The limit as a state machine: the uncapped start, halving to half the
  copies in flight, the floor of one, pressure ignored until the epoch's
  copies end, the 1/limit increase only at the limit and only in the current
  epoch, and `admission` at the limit.
- The delay signal: write times at the base raise no pressure; a held disk
  that releases writes at three times the base raises it; small blobs alone
  raise it.
- A hung writer counts toward the limit, so with the disk held forever (and
  released in cleanup) later blobs are `admission`.

Metric assertions read through a manual reader.

**Postgres-backed tests** in `s3frontend`, beside
`TestStreamedPutObjectUncachedWhenTheCopyFails`, with the key on and a held
fake disk released in cleanup. The streaming backend splits blobs at 300 KiB,
so one test sets the queue budget below that and one leaves it above:

- a body larger than the budget: the PUT is accepted, the cache holds
  nothing, a GET returns the body from the network tier, and the outcome is
  `fell_behind`;
- a body smaller than the budget: the same, with `unfinished`.

Each waits for the PUT on a bounded deadline. On today's code the PUT blocks
on the held write and both fail at the deadline.

**Integration.** The `itest` cache scenarios (`forge_eviction_test.go`,
`config-uncachedwrites.yaml`) gain a run with the key on, checking that a node
whose disk keeps up keeps and serves every copy. A real slow disk is not
repeatable, so the slow case stays with the fake disk.

## 11. Implementation map

- `s3frontend/stream.go`: `WriteSizedBlob` measures `copy_wait_share` on
  today's path, and with the key on hands chunks to the queued copy and
  records a pending copy.
- `s3frontend/localcopy.go` (new): the buffers, the queue budget, the writer,
  the delay signal and the limit, held on the `Backend` so they are
  node-wide.
- `s3frontend/object.go`: `concludeBody` collects each pending copy before
  `Cache`.
- `s3frontend/localblob_metrics.go`: the new instruments.
- `config/config.go`, `config/server.go`, `server.go`, `s3frontend/backend.go`:
  the keys and their wiring. The comments on `cache_writes` and
  `DropAcceptedBodies` say a write drops its copy once accepted; the code
  skips the copy, and the comments change with this work.
- Docs: README "Local disk" (behaviour, queue memory under Sizing, metrics),
  DESIGN_NOTES "Local blob storage", CLAUDE.md configuration and metrics,
  `docs/diagrams.md` "PutObject: stream and upload in the request" (which
  draws today's sequential tee as parallel) and "Blob lifecycle".

## 12. Open questions

1. **Default.** Off until steps 2 and 3 of the rollout hold, or on once they
   hold on one node?
2. **Floor of the limit.** A floor of one keeps a copy in flight even when
   every copy falls behind, which spends disk writes on files that are then
   deleted. A floor of zero needs a timed probe to find out when the disk
   recovers.
3. **Headroom.** The rule settles at the edge of the disk's throttle. Should
   it hold a margin below that, for example by growing the limit back only to
   a fraction of where pressure last fired? That trades kept copies for
   latency of the other writers on a shared pool.
4. **Constants.** A queue budget of 64 MiB and a pressure factor of two are
   unmeasured. The budget sets how long a burst rides out a pause; the factor
   sets how early the node backs off.
5. **Adoption.** Moving the rename off the PUT's path would remove the last
   disk operation a kept copy adds to a PUT, at the cost of a window where a
   read goes to Piri.
