# CLAUDE.md

Guidance for Claude Code when working in this repository. For *how the system
works*, read [`DESIGN_NOTES.md`](./DESIGN_NOTES.md); this file is about building,
testing, and the conventions/gotchas of the codebase.

## What this is

`github.com/fil-forge/ingot` is an **S3 gateway over the Forge network**. It runs
two ways: an embeddable Go **library** a host imports in-process, and a
standalone **daemon** (`ingot serve`, in `cmd/`). It presents each S3 bucket as
a per-bucket MST, uploads object bodies to Forge as content-addressed blobs
before a write is acked, journals the catalog (MST nodes + manifests) to a
local **per-bucket** log (`logstore`), and ships sealed catalog segments to
Forge (sprue → piri) as a guppy-style edge client, with **hilt** authorizing
every request and owning tenancy (versitygw's root account is disabled). See DESIGN_NOTES for the current
architecture, `docs/architecture.md` for the target, and `docs/diagrams.md`
for the as-built diagrams.

## Build, test, run

**Critical: use `GOWORK=off`** (or the Makefile, which sets it). The workspace
`go.work` at `…/fil-forge/go.work` exists for cross-repo work and drags sibling
modules in; ingot is a standalone module and must build on its own `go.mod`:

```bash
make build      # the daemon binary, ./ingot (GOWORK=off go build -o ingot ./cmd/ingot)
make test       # every package's tests, with Postgres and OpenBao in Docker
make itest      # integration tests: boots the Forge stack in Docker (~20 min)
make itest-group GROUP=auth   # one CI group: encryption|conformance|uploads|releases|auth|eviction|catalog|rest
make s3compat   # the S3 compatibility corpus, written as an HTML report
make gen        # regenerate the cbor-gen marshalers (go generate ./... runs gen/)
make gen-check  # make gen, then fail if bucket/cbor_gen*.go changed
GOWORK=off go vet ./...
GOWORK=off go test -tags itest ./itest -run 'TestForgeVersity/PutObject' -v  # one S3 category
GOWORK=off go build -o /tmp/ingot ./cmd/ingot               # the daemon binary
```

**go directive: 1.27.0.**

**The test pattern — the suite first, integration when you're ready to wait.**
`make test` (`scripts/test.sh`) runs every package's tests in a minute or two.
They need Postgres, and the region-key provider's need OpenBao: it starts both
in Docker unless `INGOT_TEST_DSN` and `INGOT_TEST_BAO_ADDR` name running ones,
and a test fails, rather than skips, without them. `internal/pgtest` gives
each test a database of its own, copied from a migrated template, so tests
share nothing; `internal/testfakes` stands in for the network. `make itest`
runs `itest/` (build tag `itest`): it boots the full smelt Forge stack in
Docker, mounts THIS working tree's binary over the published ingot image, and
validates the real network path — including the curated S3 conformance
partition (`itest/versity_*_test.go`); see `itest/README.md`. CI mirrors the
same ordering: the `itest-groups` jobs (one runner per `make itest-group`
group) and the `s3compat` job run only after the `test` job passes, and the
`itest` job reports the groups as one check (`.github/workflows/go-test.yml`).

## Dependency stack

ingot depends only on these — it must **never** import `fil-forge/sprue` or
`fil-forge/guppy` (guppy embeds ingot; importing it would cycle):

- **`ucantone`** — UCAN 1.0 primitives: `principal` (ed25519), `did`,
  `ucan/{delegation,invocation,receipt,command}`, `binding`, `client`, `execution`.
- **`libforge`** — Forge capability bindings + helpers:
  `commands/{blob,content,http,assert,ucan,index,provider,access}`, `blobindex`
  (sharded-dag-index), `ucan` (ProofStore), `ucan/retrieval`, `didmailto`, `receipt`.
- **`fil-forge/hilt/pkg/{client,rpc/service,s3perm,sigv4}`** — the auth/tenant
  service client: `/s3/request/authorize`, `/s3/bucket/*`, `/s3/usage/report`,
  SigV4 verification
  helpers, permission→command mapping.
- **`indexing-service/pkg/{client,types}`** — indexer query client (the
  indexer-backed locator compiles but is not wired; reads use the local tables).
- **`swarf/pkg/{client,api}`** — the UCAN revocation service client: the SSE
  revocation firehose the `revocation/` consumer subscribes to.
- **`fil-forge/versitygw`** — our fork of versity/versitygw, the S3 REST front
  end (we implement `backend.Backend`). The fork adds externally derived SigV4
  signing keys (`auth.Account.SigningKey`, `middlewares.RequestIAMService`) for
  the Hilt flow, and the `Blake3` object attribute (`s3response.Blake3Tree`)
  that GetObjectAttributes returns the object's CID and Bao outboard in.
- Plumbing: `go-cid`, `go-block-format`, `whyrusleeping/cbor-gen` (**not**
  go-ipld-prime), `multiformats/*`, `pgx/v5`, `goose/v3`, `spf13/{cobra,viper}`,
  `uber-go/fx`, `zap`.

UCAN uses the **binding pattern**: a capability is `binding.Bind[*Args,*OK](command)`
(e.g. `blob.Allocate`) with `.Invoke`/`.Delegate`; proof chains come from a
`libforge/ucan.ProofStore`. Materially different from go-ucanto — the UCAN code is
a real port, not an import rewrite.

## Package map

Public surface (what hosts import):

- **`ingot` (root)** — `Module(cfg) fx.Option`, `ServerModule`,
  `PreStartHook`; the non-fx `New(ctx, ServerConfig,
  ServerDeps)` + `Server.{Start,Stop}`. `module.go` (fx wiring), `server.go`
  (`New`, lifecycle, `newBucketFlushFunc`, the versitygw `s3api` mount, the
  local blob sweeper), `auditlog.go` (the versitygw audit-log sink, which
  names each request's span for its S3 action and logs failed requests).
- **`config/`** — the host `Config`, `Config.ServerConfig()` (the single
  mapping site), the `CatalogPlane` block, validation.

Internal:

- **`cmd/`** — the daemon (cobra/viper/fx): `serve`, `whoami`, `version`,
  `blake3` (hash / verify / range: client-side checks of `x-cid` and the
  `Blake3` attribute, over `blake3tree`), `catalog usage` (each bucket's
  catalog bytes on Forge, dead on arrival, and live via
  `logstore.WalkCatalog`, which reads segments retired from disk from Forge
  with an access key from the environment, as JSON, for benchmark runs),
  `footprint` (the `ingot` schema's tables, the WAL position, `data_dir`'s
  entries, and the release queue's timings and backlog, as JSON); those two
  are left out of the help unless `INGOT_DEV_COMMANDS` is true;
  `usage backfill` (adds to each bucket's object and byte totals what it
  held before they counted it: snapshots every bucket's root, totals and
  open parts in one statement into a temporary table, walks each catalog at
  its root with `s3frontend.CountVersions`, reading retired segments from
  Forge with an access key from the environment, and adds the difference;
  dry run without `--apply`, and a second run adds nothing);
  `deps.go` (agent identity from the PEM key + optional did:web, pgx pool).
- **`cmd/ingot-preload/`** + **`internal/preload`** — a separate binary, a
  plain S3 client that loads a gateway's catalog to estate scale for
  measuring it: zero-byte bulk objects plus a few pack-sized ones with
  deterministic pseudo-random bodies, keys and PUTs shaped as the pack
  server's (create-only, `x-amz-checksum-sha256`), progress in a state file it
  resumes from, reports as JSON lines (`load`); then timed, checked reads,
  listings, writes and deletes against what the state file says was loaded
  (`validate`). `internal/preload` imports nothing else from ingot.
- **`s3frontend/`** — versitygw `backend.Backend`: `object.go`
  (Put/Get/Head/Delete/List), `version.go` (resolveVersion, reading the
  per-key version tree), `bucketqueue.go` (the requests' commits through
  `queue/bucketqueue`), `conditions.go` (its errors' S3 answers),
  `bucketadmin.go` (bucket settings through `queue/bucketqueue`),
  `multipart.go` (the multipart verbs through `queue/multipartqueue`),
  `multipartqueue.go` (its errors' S3 answers), `bucket.go`
  (DeleteBucket: the close, the uploads' aborts, then
  `queue-bucket.delete`), `listversions.go`,
  `backend.go`, `stream.go` (each body blob streams to its
  provider as the body arrives, teeing an object's bytes into the cache; a
  failed stream fails the request and aborts its allocation, and an
  allocation a dead request leaves is expired by the provider), `stripe.go`
  (in a region that codes, each piece of a PutObject or CopyObject body
  and of a multipart part is stored as a stripe instead: coded from 5 MiB,
  three copies under it; a part's stripes are parked at UploadPart and
  concluded by their accepts, their records ride on the part row to the
  Complete's commit, and
  `stripeBodyOpener` reads them back for a Complete that hashes a part
  again, the only read of a stripe).
- **`bucketop/`** — `Coordinator`/`Tx`: per-bucket write transaction
  (snapshot root, staging buffer, `Mark`/`Restore` per change, `Append`:
  one fsynced batch to the log). It takes no lock: the bucket's
  `queue-bucket` subject serializes its commits.
- **`blockstore/`** — block I/O contracts + impls: `log.go` (`Log`, `Plane`
  [catalog-only], `OpRoot`, `SegmentBlob`: a blob a segment's ship stores,
  with the stripe its segment's row records it as stored as), `staging.go`
  (`OpStaging`), `blobcache.go`
  (`BlobCache`: copies the provider holds, and writes in progress as
  `TempBlob`s it adopts), `blobdir.go`,
  `layered.go`, `forge.go` (the network read tier), `cache.go` (`Cached` LRU),
  `locator/` (carried from guppy; the indexer-backed locator is never
  injected).
- **`logstore/`** — the per-bucket catalog log: `manager.go` (`Manager`, the
  production `blockstore.Log`), `store.go`, `planelog.go`, `segment.go`,
  `recovery.go`. See `logstore/README.md`.
- **`registry/`** — Postgres metadata: `postgres.go` (`Registry` + `State`;
  `EmptyRoot`, DeleteBucket's first write), `bucketcommit.go` (`RootCommitWrites`: the guarded root advance, claims, drops, GC
  candidates and the journal rows of each commit's catalog blocks in
  `ingot.catalog_journal` until their segment ships, written with the commit
  task), `segments.go` (`logstore.Meta`, and `CatalogUsage`, the per-bucket
  sums the catalog usage gauges report), `stores*.go` (intents, locations,
  inclusions, blob_refs and pending refs (`CountReferences`),
  multipart sessions/parts, parks, encryption params, the revocation
  cursor), `egress.go` (`EgressUsageStore`: the egress counted for each
  space and hour, and what of it hilt has acknowledged), `objects.go`
  (`ObjectCountWrites`, which a bucket commit writes with its root: the
  objects it adds and takes away, and their bytes, go onto the bucket's
  totals, gained and lost, and the totals into the hour's row; and
  `ObjectUsageStore`, the hourly rows and what of them hilt has
  acknowledged), `stripe.go` (`StripeStore`: a stripe's pieces in
  `stripe_pieces`, and the put state of a parked stripe's),
  `locallocator.go` (the read tier's `Locator`). One `*Postgres` satisfies
  all of them.
- **`queue/`** — one package per task queue, and `spacequeuelib` for what
  two of them share, each queue built over the runner
  with what its handlers need, registering them in its `New`, with typed
  calls for its sync tasks and specs for the async ones other queues spawn.
  `s3frontend.New` builds them from the end of the queue order back, each
  over the ones after it, which are the only queues a package imports; the
  bucket queue hands the catalog log its ship callback.
  The packages:
  `shardqueue` (`queue-shard`, the cache's copies), `spaceshardqueue`
  (`queue-space-shard`, the tasks on one blob in one space),
  `spacestripequeue` (`queue-space-stripe`, the tasks on one erasure coding
  stripe in one space), `spacequeuelib` (no queue: what those two do the
  same way, with no branch on which calls it: the subject, the pending
  reference an add takes, the checks a release makes, the crypto-shred, the
  action names, waits and retry policies, and `Authority`, the chains a
  request captures for the releases it leaves; what differs is written in
  each queue's package, its expiry, release, `Flush`, `ReleaseNow`,
  `DropRefsNow`, `DrainSpace` and accept calls included; the releases bucket
  commits and part writes owe come back from `registry` as data, the blobs'
  and the stripes' in lists of their own, and the task that applies those
  writes calls each queue's `QueueWrites` for its own),
  `bucketqueue` (`queue-bucket`,
  every change to a bucket: `.commit` applies an ordered list of key
  changes to one Tx under the version tree's write rule, failing a change
  on its own terms with one of a fixed set of errors; `.create`,
  `.set-versioning`, `.set-object-lock-config`, `.set-tagging`,
  `.set-cors`, `.set-encryption`, `.close`, `.admit-upload` and `.delete`;
  `.ship`, queued when a segment seals), `multipartqueue`
  (`queue-multipart-upload`, every change to a multipart upload: its create,
  parts, accept, Complete, abort and reap; the accept queues a
  `queue-space-shard.accept` per parked blob, or a
  `queue-space-stripe.accept` per stripe of a part stored as stripes, which
  concludes it while the client uploads, and Complete validates the part
  list, assembles the object and commits it as a `queue-bucket.commit`
  child).
- **`taskrunner`** (libforge's `github.com/fil-forge/libforge/taskrunner`, not a package of this repo) — durable task queues in Postgres (one tasks table and
  one leases table per queue), serialized per (queue, subject) by a lease
  row. A task's tree (its handler plus sync children in later queues) adds
  writes to an ordered list that commits in one transaction at the end, with
  the rows of the tasks it spawned; sibling children taking leases in
  opposite orders resolve by the younger tree giving way. Async tasks can be
  replacements (the later `NotBefore` wins), cancelled before they start,
  batched (`HandleBatch`, each task with its own outcome) and retried
  (`WithRetry`; `Permanent` stops retries). Failed tasks stay as the
  dead-letter queue (`ListFailed`, `Resubmit`); finished ones are deleted
  past their queue's `Retention`. `Spec.Node` places a task on the runner whose `Options.Node`
  matches. Metrics (`taskrunner.*`: ready, delayed and failed tasks, oldest
  ready age, lease waits and takeovers, task duration by outcome, busy
  workers and the worker limit) go to
  `Options.MeterProvider`, or the global provider when unset. Imports nothing
  else from ingot (a test enforces it), so it can ship as a library.
  `taskrunnertest` makes a fresh schema per test and runs a tree with writes
  held and applied straight away (`CheckOwnWrites`). The daemon runs one
  runner (`provideTaskRunner` in `module.go`) over the `ingot` schema; its
  tables are migrated in the migration hook, and `Server` starts and stops
  it. Queues in order: `queue-multipart-upload`, `queue-bucket`,
  `queue-space-shard`, `queue-space-stripe`, `queue-shard`.
  `queue-multipart-upload` (`queue/multipartqueue`), subject the
  upload ID: an upload's create, add-part, accept, complete, abort and reap,
  one at a time, the accept queuing a
  `queue-space-shard.accept` for each blob of the upload's parked parts
  and a `queue-space-stripe.accept` for each stripe of those stored as
  stripes;
  `queue-bucket` (`queue/bucketqueue`), subject the bucket's space
  DID: every change to a bucket, placed on the instance holding its catalog
  log; `queue-shard` (`queue/shardqueue`), subject the hex
  digest: a cached blob's time to live, `queue-shard.cache` scheduling its
  `queue-shard.evict` at `CacheTTL`, run again by reads with under half
  left, and the budget pass's evictions as sync `queue-shard.evict`s;
  `queue-space-shard` (`queue/spaceshardqueue`), subject space/hex digest: a blob's release,
  a parked blob's `queue-space-shard.accept` (its conclude), a write's sync
  `queue-space-shard.add` (its pending reference, in `blob_pending_refs`)
  and the reference's `queue-space-shard.expire` at 24 h;
  `queue-space-stripe` (`queue/spacestripequeue`), subject
  space/hex multihash of S: a stripe's sync `queue-space-stripe.add`
  (`Add`: its pending reference, its `stripe_pieces` rows and its
  conclude; `Park`: the same add with `AddTask.Park` set, which concludes
  nothing and stores each piece's put state on its row), a parked stripe's
  `queue-space-stripe.accept` (its conclude, from the stored put state),
  the reference's `queue-space-stripe.expire` and the stripe's
  release (`/stripe/remove`). The manifest says which digests are stripes'
  (`Body.Striped`), the commit that drops or claims them carries it
  (`ClaimDrop.Stripe`, `BlobClaim.Stripe`), and the registry lists what the
  commit owes each queue apart (`CommitWrites.StripeReleases`,
  `StripeExpiries`). Its own tests each use a schema of their own
  (`taskrunnertest`), so the runner tests need no Ingot tables.
- **`uploader/`** — `forge.go`/`blob.go`/`stream.go`/`upload.go`: `Forge`
  behind `Uploader` (`SubmitShard`), `DeferredBodyUploader` (`ConcludeBlobs`,
  `AbortBlob`), `StreamingBodyUploader` (`StartBlob`, `PutBlob`: allocate by
  digest code, send as the body arrives), `BlobRemover`, `StripeUploader`
  (`stripe.go`: `StartStripe`, `ConcludeStripe`, `RemoveStripe`;
  `ForgeConfig.CatalogStripes`, set in a region that codes, makes
  `SubmitShard` store each CAR and index blob as a stripe of
  `CatalogCopies` copies, the one `CatalogStripe` names; `CatalogStriper`,
  the optional `Uploader` seam that names both stripes of a shard, which
  the ship records on the segment's row before it sends anything), and
  `AuthorityCapturer` (`CaptureAuthority`/`PrepareAuthority`, the authority
  a task a request queues runs with later); captures the per-space
  ship authority (1h TTL) from in-request writes: `shipProofs` from body
  uploads (also the background releases' and aborts' fallback), and
  `commitProofs` from every request that queues a commit (`CaptureShipAuthority`), which
  the ship prefers. Both take only stores `reqscope.BorrowableProofStore`
  returns, and their chains skip revoked delegations.
- **`usage/`** — the usage counts only the gateway knows, reported to hilt:
  `counter.go` (`Counter`, which wraps each GetObject body and counts what is
  read from it by bucket space and hour) and `service.go` (`Service`: `Flush`
  adds the counts to `ingot.egress_usage`, `Report` sends the ones that have
  changed since hilt acknowledged them with `/s3/usage/report`, the hour in
  progress included, then the object counts the commits wrote to
  `ingot.object_usage` the same way, and prunes old ones). A bucket's object
  count is one per version, delete markers included, plus one per part of
  each multipart upload in progress (counted by `PartWrites`, taken away by
  the upload's Complete or Abort); Ingot registers nothing with the upload
  service for it. The same writes count the bucket's stored bytes, reported
  beside the object counts: each version's and part's size as S3 bills it,
  whatever the region's scheme, never its blobs' or pieces' bytes on Forge.
  A part uploaded again keeps the object count and changes the bytes. The usage sweeper in `server.go`
  runs both. Its instruments (`ingot.usage.*`) are created on the global
  meter provider.
- **`bucketauthority/`** — hilt bucket ops: forwards CreateBucket /
  DeleteBucket / ListBuckets to `/s3/bucket/*`, recovering the signed S3
  request from ctx.
- **`iam/`** — the hilt IAM integration over `fil-forge/hilt/pkg/client`:
  versitygw `IAMService`/`RequestIAMService` authorizing each request via
  `/s3/request/authorize` (derived SigV4 key, with a local fast
  path over cached delegations, which accepts only chains ending in a
  delegation the access key issued: Hilt's tenant-issued cleanup delegations
  outlive the key and must not authorize requests), plus `KeyProofs`/`DelegationCache` — per-
  access-key TTL caches of hilt-issued delegations that the uploader and the
  network read tier consume via `internal/reqscope`. `KeyProofs` also
  remembers every revoked CID for 48h past its last sighting; a response
  carrying one is not cached and its request is refused with SlowDown, for the client to send again. `AuthorizeSigned` authorizes a
  request signed in process (the catalog walk's Forge reads) into a store of
  its own.
- **`forgeclient/`** — carried-from-guppy sprue edge client: `/blob/add`
  (with a deferrable conclude, or by digest code for a streamed blob), `/ucan/conclude`, `/blob/abort`,
  `/blob/remove`, `/index/add`, `/stripe/add` (concluded through the
  `/stripe/accept` receipt), `/stripe/remove`, receipt polling. The `/access` login and
  `/provider/add` flows are dormant (no CLI drives them).
- **`revocation/`** — the Swarf firehose consumer (optional,
  `revocation_service_url`/`_did`): streams UCAN revocations, records each
  revoked CID and clears the affected access key's iam caches via
  `iam.Revoker`; resumes after the Swarf cursor token in the
  `registry.RevocationCursorStore` cursor (no cursor → Swarf's head, read from
  its own database and saved before the stream opens; a cursor Swarf refuses
  → its head again, after clearing every access key's iam caches with
  `iam.Revoker.ClearAll`).
- **`tokenstore/`** — carried-from-guppy delegation store (`tokens.cbor`);
  empty, read only by the dormant login paths.
- **`regionkey/`** — the region CEK wrap (`Provider`): `openbao` (the
  region's OpenBao transit engine, production) or `inprocess` (tests and
  development), selected by `regionkey.provider`.
- **`tenantkey/`** — resolves a tenant's wrap key, the FEE tenant recipient,
  from its did:plc document (`tenantkey.plc_directory_url`, cached for
  `tenantkey.cache_ttl`): X25519 (ECDH-ES recipient) or hybrid
  MLKEM1024-P384 (HPKE recipient), told apart by multicodec;
  `tenantkey.require_hybrid` refuses writes for tenants still on X25519.
- **`blake3tree/`** — the BLAKE3 Merkle-tree material of a body: the
  whole-object digest (the `x-cid` header), the block-aligned block chaining
  values the manifest records for verifying ranged reads, and the aligned
  subtrees of a range hashed at an offset (for assembling a multipart
  object's tree from its parts). Wraps `lukechampine.com/blake3/guts`.
- **`bucket/`** — the per-object model: `manifest.go` (`ObjectManifest`,
  `Body`), `leaf.go` (`ValueUnion`, `ObjectLeaf`, `VersionNode`),
  `chunker.go` (`SplitBody`, body readers), `sized.go` (`SplitSizedBody`, for
  a body of declared length), `stripes.go` (`StripeList`, the manifest's
  stripe list, and `StripedManifest`, the `"/objectmanifest/2"` form of a
  manifest whose body is striped), `cbor_gen.go`.
- **`mst/`** — the forked MST (deps: go-cid, blockstore, ucantone/did — trees
  carry their bucket's space for network-backed reads).
- **`internal/pgtest`** — a fresh, migrated Postgres database per test;
  **`internal/testfakes`** — the network's stand-ins (`NopBaseReader`,
  `NopUploader`, a bucket `Authority` in place of hilt). Both test-only.
- **`internal/authority`** — the authority queued tasks make their network
  calls with (`Resolver`): a store a request lends for the space while it
  waits on them, then the chain the task carries, then the space's captured
  ship authority.
- **`internal/cause`** — tags an error with the step of a request that
  failed (`blob_allocate`, `blob_put`, `blob_accept`, `forge_read`), without
  changing its message; `requestmetrics.go` reads it as a 5xx's `reason`.
- **`cars/`**, **`migrations/`**,
  **`internal/{reqscope,ucanexec,fasthttputil,cors,build}`**, **`gen/`**,
  **`testing/`** — CAR codec, goose SQL (`ingot` schema), request-scoped ctx
  keys, generic `Execute[T]`, fasthttp adapters, CORS, the version stamp, the
  cborgen driver, S3-client test glue.
- **`internal/blobhttp`** — the HTTP client for blob transfers with storage
  providers (HTTP/1.1 only, `blob_max_idle_conns_per_host` idle connections
  per host). One client serves the uploader's PUTs and the read tier's
  retrieval GETs, so they share idle connections. `blob_routes` sends the
  transfers for a provider's origin to another address, so a gateway beside
  the provider can skip the proxy in front of it.
- **`internal/tracing`** — OpenTelemetry: the per-request server span
  middleware and the instrumented HTTP client every outbound caller is built
  with. The daemon's exporter setup is `cmd/telemetry.go` (traces and, under
  the same `OTEL_EXPORTER_OTLP_*` variables, metrics). Local blob storage's
  instruments (`ingot.local_blobs.*`: usage by directory, budget and
  stalled-upload gauges, removals by reason, reads by tier), the multipart
  accept's (`ingot.multipart.*`: parked-part age, blob and stripe concludes by outcome,
  deferred Completes), the object read and write latencies (`ingot.s3.object_read.*`,
  `ingot.s3.object_write.duration`: by storage form, tier, outcome and size
  class), the catalog journal's (`ingot.catalog_journal.*`:
  blocks, bytes, oldest age) and the totals' (`ingot.buckets.count`,
  `ingot.objects.count`: read from the buckets' object counts at each
  collection) are created on the global meter provider,
  through `s3frontend.Deps.MeterProvider` and `Layered.CountBlobReads`, and
  the runner's `taskrunner.*` on it too; with no provider installed they are
  no-ops. So are the catalog usage gauges (`ingot.catalog.*`: each bucket's
  shipped catalog bytes and how much was dead on arrival, labeled by space
  DID, never bucket name), which a `server.go` sweep refreshes every five
  minutes from `registry.CatalogUsageStore`. The request counter
  (`ingot.s3.requests`, by S3 action and status class, and a 5xx by reason:
  its S3 error code, the step `internal/cause` tagged its error with, or
  postgres, canceled, timeout, panic or other) is versitygw's
  `metrics.Manager` (`requestmetrics.go`), which versitygw calls once per S3
  request, including the ones it rejects before routing. It also records a
  successful catalog write's network block reads
  (`ingot.s3.catalog_network_reads`), read from the request's read counts
  (`tracing.Reads`) once the backend has answered.
  versitygw passes
  the backend the bare `*fasthttp.RequestCtx` as its context, so the
  middleware stores the span as a request user value under the trace API's
  own key; `trace.SpanFromContext` on that context then finds it. A new
  outbound HTTP client should use `tracing.NewHTTPClient()`, or
  `tracing.NewHTTPClientWithTransport` when it needs its own connection
  settings: the blob PUTs and retrieval GETs to storage providers share one
  `internal/blobhttp` client (`provideBlobHTTPClient`), HTTP/1.1 only with
  `blob_max_idle_conns_per_host` idle connections per host, so concurrent
  transfers each get a connection instead of sharing one HTTP/2
  connection's flow-control window. Manual spans use
  `tracing.Start` / `tracing.End` (an S3 error table outcome does not mark a
  span failed); reads report their tier with `tracing.CountRead`, which lands
  on the server span as `ingot.reads.*`. A streamed response (GetObject) keeps
  its server span open until fasthttp has written the body. The local blob
  sweeper (`server.go`) starts a root span per run (`sweep.local_blobs`), so
  its registry queries, which `otelpgx` traces only under a recording span,
  show up too. A sync task runs in its caller's context, inside the request's
  span; an async task's handler has no parent span.

## Interface seams

| Contract | Production | Test |
|---|---|---|
| `versitygw/backend.Backend` | `s3frontend.Backend` | (same) |
| versitygw `auth.IAMService` + `middlewares.RequestIAMService` | `iam.Service` (versitygw's root account is disabled; every key resolves here) | (same; hilt-issued credentials) |
| `blockstore.Log` | `logstore.Manager` (one `Store` per bucket) | in-memory fake |
| `blockstore.BlockReader` | `blockstore.Forge` (in `Cached`) | `testfakes.NopBaseReader` |
| `registry.Registry` + the store seams + `logstore.Meta` | `*registry.Postgres` (all of them) | (same, on a database per test) |
| `locator.Locator` | `registry.LocalLocator` | (indexer-backed locator exists, unwired) |
| `uploader.{Uploader,StreamingBodyUploader,DeferredBodyUploader,BlobRemover,AuthorityCapturer}` | `uploader.Forge` | `testfakes.NopUploader` |
| `uploader.StripeUploader` + `registry.StripeStore` (a region that codes) | `uploader.Forge`, `*registry.Postgres` | (none; optional in `ServerModule`) |

## fx module

- **`ServerModule`** (composable core) — consumes `ServerConfig`,
  `*zap.Logger`, the `*taskrunner.Runner`, the agent `identity.Identity`, and
  the collaborator seams (`blockstore.BlockReader`; the six `uploader`
  seams, `StripeUploader` optional; `bucketauthority.BucketAuthority`; `registry.Registry` plus the
  intent/location/inclusion/blob-ref/GC/multipart/park/encryption-params
  stores and, optionally, `registry.StripeStore` (both optional ones are
  required in a region that codes); `logstore.Meta`; `auth.IAMService`; `regionkey.Provider`;
  `tenantkey.Source`; optionally `registry.CatalogUsageStore`, and
  `registry.EgressUsageStore` with `usage.Reporter`, which together turn on
  usage reporting) + a
  `PreStartHook` group; runs pre-start → `New` → `Start` on the fx
  lifecycle.
- **`Module(cfg)`** (production wrapper) — supplies Postgres as Registry +
  Meta + every store (one `*registry.Postgres` behind them all), the Forge
  reader (`LocalLocator` inside `Cached`), the task runner
  (`provideTaskRunner`), the sprue edge client + uploader, the hilt client (also the `usage.Reporter`) +
  `iam.Service` + `KeyProofs`, `bucketauthority`, the region-key provider,
  the tenant key source, the (empty) token store, and the migration
  `PreStartHook` (goose, then the runner's tables); with
  `revocation_service_url` set, the revocation consumer too. Empty option
  when `cfg.Enabled` is false.

A host provides `*zap.Logger`, `*pgxpool.Pool`, libforge's `identity.Identity` (the
agent) and sets `Config.UploadServiceURL`/`UploadServiceDID` (sprue) +
`AuthServiceURL`/`AuthServiceDID` (hilt). The non-fx escape hatch is
`New(ctx, ServerConfig, ServerDeps)`.

## Configuration (`config.Config`)

Viper/yaml-bindable (env prefix `INGOT_`, `.` → `_`; `Load` binds every
field, so each has a variable whether or not the YAML names it). Key fields:
`Enabled`, `Addr` (default `0.0.0.0:8080`), `DataDir`, `Region` (default
`us-east-1`), `MaxBlobSize` (0 → `bucket.DefaultMaxBlobSize`; at least
1 KiB, and its encrypted envelope must fit piri's blob ceiling),
`StripeK` and `StripeM` (the scheme setting, both 0 by default; set, the
region codes and stores bodies as erasure coding stripes), `StripeCellCap`
(0 → 1 MiB: the largest cell a coded stripe chunk is dealt out in),
`MultipartRehashBudget` (0 → 5 GiB; the re-read Complete allows for non-final
parts hashed at a wrong assumed offset, past which Complete is refused with
InvalidPartLayout; the final part is always re-hashed),
`CompleteMultipartKeepalive` (empty → 5s, negative → off; a Complete's
response commits to 200 with the version id once the request validates, as
S3 does, then sends a newline at this interval until the result), top-level
`SealBytes`/`SealAge`/`Retain` with a `CatalogPlane` `{SealBytes, SealAge,
Ship, Retain}` override block (the only plane), `ReadCacheBytes` (0 → 256 MiB,
<0 → off), `BlobMaxIdleConnsPerHost` (0 → 32, negative is an error: the
idle connections the blob client, shared by PUTs and retrieval GETs, keeps to
each storage provider's host; set it near the peak concurrent transfers to
one host), `BlobRoutes` (a list of `{origin, target}`, empty → every transfer
goes to the provider's own URL: the blob client sends requests for `origin` to
`target` with the path, query and Host header unchanged; config file only),
`ReadFirstByteTimeout`/`ReadStallTimeout` (empty → 5s/15s: how
long a storage node may take to send a read's first byte, and then pause,
before the read tier moves to the next location), `UploadServiceURL`/`UploadServiceDID`/`UploadReceiptsURL` (sprue),
`AuthServiceURL`/`AuthServiceDID`/`AuthServiceProofs` (hilt; proofs = file
path or string-encoded UCAN container, required alongside the URL and
validated at startup down to holding at least one delegation),
`RevocationServiceURL`/`RevocationServiceDID` (Swarf; optional, both or
neither), `TokenStoreDir` (→ `DataDir`), `MultipartSessionTTL` (empty → 7d,
negative → never: an open upload's auto-abort and a completed one's reap are
due this long out), `ReleaseGrace` (empty → 60s, negative → 0: how long a
blob's release waits after its last claim drops),
`UsageReportInterval` (empty → 10m, must be positive: how often the egress
counts that have changed are reported to hilt),
`LocalBlobMaxBytes` (0 → no budget for the cache, writes in progress
included) with
`CacheTTL` (1h: how long a body stays cached after it was cached or last
read) and
`LocalBlobOrphanAge` (24h, ≥ 1h) for the local blob sweeper
(`s3frontend.SweepLocalBlobs`), `CacheWrites` (unset → true; false drops
each body's local copy once accepted), `CacheWriteRate` (0 → off: bytes a
second admitted into the cache's copies by a node-wide token bucket, a blob
it cannot cover keeping no copy) with `CacheWriteBurst` (0 → 1 GiB; with a
rate, at least the largest stored blob),
`CORSAllowedOrigins`, `LogLevel` (default `info`), `PprofAddr` (`serve`
only: a loopback host:port for the `/debug/pprof/` listener, empty → off),
`PostgresDSN`,
`Identity` (`key_file`: the agent's PEM key; `service_id`: optional did:web
the key is wrapped with), `RegionKey` (`provider`: `openbao` with
`openbao.{address,token,mount,key}`, mount default `transit`, or
`inprocess` with `inprocess.{kek,version}`, version default `v1`),
`TenantKey` (`plc_directory_url`, required; `cache_ttl`, default 10m;
`require_hybrid`, default false) and
`Encryption.AllowNone` (lets PutBucketEncryption choose `none`).
`Config.ServerConfig()` is the single mapping site; `Config.Validate` checks
the daemon's required fields. The listener always serves the agent's DID
document at `/.well-known/did.json` — see `didDocumentHandler` in
`server.go`, mounted via versitygw's `s3api.WithRoute` ahead of the S3
route table.

## Testing

There is no in-memory ingot: the deployment under test is always the real
forge-mode daemon. Two tiers:

- **`make test`** (a minute or two, Postgres and OpenBao in Docker): every
  package's tests, the registry on Postgres and the network faked, plus the
  thin S3-client glue in `testing/` (`Config`/`NewS3Conf`, roundtrip helpers).
- **`make itest` — integration** (`itest/`, build tag `itest`, Docker):
  boots the smelt Forge stack with THIS working tree's binary mounted over
  the published image.
  - **`versity_{bucket,object,multipart,versioning,lock,tagging}_test.go`** — the S3
    conformance partition: per upstream versitygw group, a curated pass table (every case
    must pass) and an XFail table (known-failing, reported as SKIP; an
    *unexpected pass* fails the test — the cue to promote the row). One
    shared stack serves all categories (`TestForgeVersity`).
  - **`scenarios_test.go`** — ingot-unique behaviors upstream can't assert
    (blob-split/cache-by-digest, zero-byte objects, part-spans-blobs
    multipart, failed-Complete session recovery), on a small-`max_blob_size`
    config (`testdata/config-smallblob.yaml` via smelt's WithServiceConfig).
  - **`forge_*_test.go`** — forge-native behaviors on dedicated stacks:
    provisioning (`forge_native`), delete/release (`forge_delete`), the
    catalog rebuilt from the journal after a wiped volume
    (`forge_lost_volume`), deferred
    multipart accept (`forge_multipart_deferred`), catalog retention
    (`forge_retention`), `ingot catalog usage` inside the container
    (`forge_catalog_usage`), the read-after-eviction network tier and the
    local blob budget sweeper (`forge_eviction`), a real `aws s3 cp`
    multipart round trip from the official CLI image (`forge_awscli`), and
    encryption, authorization, object counts, stored bytes and their backfill, bucket deletes and the
    Complete keepalive in the other `forge_*_test.go` files.
  - **`forge_s3compat_test.go`** — the S3 compatibility corpus behind
    `make s3compat` (skips unless `INGOT_S3COMPAT` is set).
- **Suite-composition-sensitive upstream cases** — a few versitygw cases
  depend on run position rather than S3 semantics: `ListBuckets_truncated`
  names buckets from a process-global counter and asserts *creation-order*
  pagination (ingot lists lexicographically; whether they diverge depends on
  the counter's digit boundary), and the CompleteMultipartUpload racey cases
  depend on host load. Such cases carry a `skip` hook in their table row with
  the reason. Don't move them to the XFail table — that table fails on an
  *unexpected pass*, so a position-dependent case would flip there.
- **When bumping versitygw:** new upstream cases are not picked up
  automatically — diff `group-tests.go` dispatch lists against the itest
  tables and curate the additions (see `itest/README.md`).

## Code generation & migrations

- **cborgen:** `make gen` (`go generate ./...`, whose one directive runs
  `gen/`) regenerates `bucket/cbor_gen.go`, `bucket/cbor_gen_tuple.go` and
  the `cbor_gen.go` of each package under `queue/` (the task argument
  types). `mst/cbor_gen.go` is separate. `make gen-check` fails on a stale
  `bucket/cbor_gen*.go`; verify a no-op diff after touching any generated
  type.
- **migrations:** SQL in `migrations/sql/*.sql` (`go:embed`), applied by
  `migrations.Up` under the `ingot` schema at startup via a `PreStartHook`.
  Once a migration has merged, change the schema with a new migration, never
  by editing the merged one. The staging node (fil-forge/infra-nodes) deploys
  every image `main` publishes and keeps its database across deploys, and
  goose never re-runs a version it has recorded, so an in-place edit never
  reaches that database, and a later migration that assumes the edit fails
  there at startup. Editing a migration that hasn't merged is fine. Other dev
  data is still disposable: reshape stored formats in place and reset dev
  data rather than migrating it.

## Docker images & release

Three publishing paths, all to `ghcr.io/fil-forge/ingot`. Mirrors sprue's
pattern so smelt treats every forge service alike; where sprue and piri differ,
we follow **sprue** (goreleaser builds the release container; `publish-ghcr.yml`
stays main-only).

**`Dockerfile`** is multi-stage / multi-target: `build` (base) → `build-prod`
(stripped `-s -w`) / `build-dev` (`-gcflags=all=-N -l` + `dlv`) → runtime
targets `prod` and `dev`. Both are `debian:bookworm-slim` + `curl` (smelt's
healthcheck hits `/health`); `dev` adds a network/debug toolset + the `dlv`
debugger and EXPOSEs `2345`. ENTRYPOINT is the **bare binary** — the compose
`command:` supplies `serve …` (and lets the dev image run under dlv by
overriding `command`). BuildKit cache mounts speed the module + build cache.

- **On merge to `main`** (`.github/workflows/publish-ghcr.yml`): publishes
  `:main` + `:sha-<short>` (prod) and `:main-dev` + `:sha-<short>-dev` (dev),
  multi-arch amd64/arm64. PR pushes get a single-arch, no-push build-check
  of both targets. `:main-dev` slots into smelt's `compose.debug.yml` /
  `make debug-<svc>` flow.
- **On request from a PR** (`.github/workflows/forge-perf.yml`): a
  `/forge-perf` comment from an owner, member or collaborator builds the PR's
  head as the `prod` target, linux/arm64 only, and pushes
  `:pr-<n>-<sha7>` for fil-forge/forge-perf to benchmark against main. It
  never tags `:main` or `:sha-*`; the jobs live in forge-perf's `pr-run.yml`.

**Releases** produce immutable `:vX.Y.Z` multi-arch containers **and**
cross-platform binaries + a GitHub release, all via goreleaser. Cut one by
bumping **`version.json`** on `main`:

- `version.json` change → `releaser.yml` (ipdxco unified) tags `vX.Y.Z` +
  creates the release → `release-binaries.yml` runs `goreleaser release`
  (`.goreleaser.yaml` builds `./cmd/ingot`; the container uses
  `Dockerfile.release`, which only *packages* the prebuilt binary — no compile).
  `tagpush.yml` / `release-check.yml` are the tag / PR-bump checks.
- The version is stamped into **`internal/build`** via `-ldflags -X` and
  surfaced by `ingot version` / `--version`; a plain `go build` reports `dev`
  plus the VCS revision from `debug.ReadBuildInfo()`.
- After the first publish, set the GHCR package **Public** (like piri/sprue).

**No `GOWORK=off` in the container/release builds** — deliberate, don't re-add
it. CI checkouts and the Docker build context don't contain the parent `go.work`
(it lives above the repo), so those builds are already hermetic on ingot's own
`go.mod`. Only *local* `go`/`goreleaser` runs need it; to release from a
workspace checkout: `GOWORK=off goreleaser release --clean`.

## Observability

When a change adds or alters something operational, decide how on-call would
know it had broken, and add what is useful in the same PR: metrics, trace
spans, and an alert or dashboard panel in fil-forge/infra-central. Skip it for
changes nothing operational depends on. List each new metric in a metrics
table in the README, beside the local blob, multipart and catalog journal
ones. "Adding a
signal" in [`docs/observability.md`](docs/observability.md) says how to do
each.

## Conventions & gotchas

- **`GOWORK=off` for every *local* go command** (build/test/vet/run/tidy). The
  Docker and goreleaser builds intentionally omit it — their contexts have no
  `go.work` (see *Docker images & release*); don't re-add it there.
- **No `fil-forge/sprue` or `fil-forge/guppy` imports** (cycle). The carried
  copies — `forgeclient/`, `tokenstore/`, `blockstore/locator/`,
  `internal/ucanexec/` — are deliberate duplicates of guppy/sprue code; keep them
  in sync (header comments point at upstream). DESIGN_NOTES wants a shared
  `forge-client` lib to remove them.
- **The write path holds `blockstore.Log`; production wires `logstore.Manager`**
  (one per-bucket `Store`). Reads carry no bucket context, so `Manager.Get`
  linear-scans open bucket stores — the known hot spot.
- **The Bash tool buffers / returns out of order under load** — when verifying git
  or test state, prefer a single fresh `go test -count=1` run and read its result
  over trusting interleaved buffered output.
- Match the surrounding comment density and naming; this codebase is heavily
  doc-commented at the type/function level.

## Architecture diagrams

`docs/diagrams.md` is a living artifact; two of its diagrams live in
`logstore/README.md`. A PR that changes behavior a diagram draws updates the
diagram in the same PR. The package-to-diagram table at the bottom of
`docs/diagrams.md` maps changed packages to the diagrams to review; each
diagram's `Sources:` footer lists its ground-truth files. Diagrams draw the
code as built; target-state divergences are labeled notes, and the target
lives in `docs/architecture.md`.

## Companion docs
- [`DESIGN_NOTES.md`](./DESIGN_NOTES.md) — how the system operates today.
- [`docs/architecture.md`](./docs/architecture.md) — the target architecture +
  implementation status (§12).
- [`docs/diagrams.md`](./docs/diagrams.md) — the as-built diagram set (living).
- [`docs/s3-versioning.md`](./docs/s3-versioning.md) — the per-key
  version-tree design.
- [`docs/s3-cors.md`](./docs/s3-cors.md) — the gateway-wide CORS document
  and the per-bucket one that replaces it.
- [`docs/aggregation-gate.md`](./docs/aggregation-gate.md) — why this S3
  design is gated on Piri's aggregation.
- [`docs/IMPLEMENTATION_PLAN.md`](./docs/IMPLEMENTATION_PLAN.md) — the phase
  tracker for the architecture migration.
- [`logstore/README.md`](./logstore/README.md) — the catalog log internals.
- [`itest/README.md`](./itest/README.md) — the integration harness and the
  conformance ratchet.
- [`README.md`](./README.md) — orientation / deploy modes.
