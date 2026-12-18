# Ingot — upload, storage & delete architecture

How Ingot stores S3 objects on the Forge network: the layers it is built from, the data it keeps,
and the flows that move bytes through it. This is the target architecture. Its storage/delete/
retrieval core is **implemented in the tree**; the parts that remain deferred or stubbed are
enumerated in [§12 — Implementation status](#12-implementation-status--postponed-items).

Companion docs: [`diagrams.md`](./diagrams.md) — the as-built diagram set;
[`aggregation-gate.md`](./aggregation-gate.md) — why this S3 design is gated on
Piri's aggregation; and the [**pdp-sim**](https://github.com/fil-forge/pdp-sim) simulator — the
measured PDP gas model behind the size knobs, the source for future gas-usage calculations (top-line
analysis in [`analysis/SUMMARY.md`](https://github.com/fil-forge/pdp-sim/blob/main/analysis/SUMMARY.md);
headline figures inlined in [§2](#2-background--forces) / [§6](#6-the-forgechain-layer)). The
catalog-log internals live in the [`logstore`](../logstore) package.

> **Scope & relationship to the appliance release plan.** This is the **target architecture** — the
> full-vision topology (with the indexing-service, the read-after-write floor, the catalog plane). The
> staged **R0/R1/R2 appliance release plan** deliberately delivers a reduced topology first: R0/R1 may
> drop the indexing-service for a local Postgres location table, and layer encryption / Hilt auth /
> multipart per the FilOne Object Encryption RFC and the appliance plan. Where this doc and that plan
> diverge (indexer, read cache, encryption, auth), this doc is the north star and the reductions are
> deliberate, reversible simplifications — not contradictions. This doc deliberately scopes to
> **storage, delete, and retrieval**; encryption and authorization are owned by their own RFCs.

---

## 1. Overview & principles

Ingot is an **S3 gateway over the Forge network**. It runs as an embeddable Go library (a host like
piri/guppy/sprue imports it in-process) and as a standalone daemon (`ingot serve`). It presents each
S3 bucket as a per-bucket Merkle Search Tree (MST), stores object bodies on Forge storage nodes, and
serves reads back through the same network.

Each **bucket is associated with a Forge space**; the bucket's MST and the objects it references live
in that space. Ingot is a Forge **edge client**: it talks to **Sprue** (the control plane), which
brokers uploads to **Piri** (storage nodes that also run PDP proving and submit to chain), and
publishes blob locations to the **indexing-service**.

The architecture rests on five principles:

- **Object-aligned storage.** An object body is stored as an ordered list of content-addressed
  blobs that belong to that object alone — not interleaved with other objects. Small objects are a
  single blob; large ones are coarsely split.
- **Aggregation is a chain-only concern.** Piri batches blobs into on-chain proof "pieces" for gas
  efficiency, but it stores and serves each blob whole and by digest. Aggregation is therefore
  invisible to storage and retrieval — it matters only for proving and deletion.
- **The catalog names content; the indexer locates it.** Ingot's manifest pins body **digests**
  (stable across any chain-side reshuffling); the indexer maps a digest to its current physical
  location. A read joins the two.
- **Synchronous durability.** A `200` to the S3 client means the data is durable and accepted on
  Piri, not merely buffered locally.
- **Deduplicate, and reference-count to delete.** Identical bytes are stored once; a reverse index
  records which versions reference each digest so bytes are reclaimed only when nothing points at
  them.

---

## 2. Background & forces

The design is shaped by how the Forge upload pipeline works and by a handful of hard constraints.

**The Forge upload lifecycle.** To store a blob, a client drives Piri (via Sprue) through:
`allocate` → `PUT` → `accept`.
- `blob/allocate(digest, size)` reserves an upload slot. Piri returns an upload URL, or — if it
  already holds those bytes — nothing (dedup).
- The client `PUT`s the bytes to that URL. Piri verifies them against the declared digest and writes
  them to object storage (MinIO). The bytes are now **parked**: durable, but not yet proven.
- `blob/accept` commits the blob to Piri's **aggregation** pipeline, which folds blobs into proof
  **pieces**, registers each piece's Merkle root on chain (PDPVerifier), and proves possession over
  time. `accept` also publishes a **location commitment** to the indexer.

**The constraints this imposes:**

- **Digest before upload.** `allocate` requires the content hash and size up front; Piri verifies the
  `PUT` stream against them. A client must therefore know a blob's sha256 before sending it.
- **Bytes are content-addressed and global.** Piri keys blobs by digest in MinIO and dedups
  **across all spaces** (its `Has`/`Delete` take only a digest). Identical content from different
  buckets/spaces is stored once. On chain, all blobs — across every space and bucket — aggregate into
  a **single PDP data set per Piri node**; on-chain identity is node-wide, not per-tenant.
- **Accept is issued by the upload service.** Piri requires the `accept` invocation to come from the
  upload-service DID (Sprue). Today Sprue issues it the moment the client concludes the `PUT`
  receipt — so a client controls *when* accept happens by controlling when it concludes.
- **On-chain cost scales with piece *count*, not size, and nothing is O(live pieces).** Adding a
  piece costs ~120,700 gas at any size; the only size-dependent term is an **O(log cumulative-piece-
  count)** proving cost — i.e. O(log(dataset_bytes / piece_size)), the sumtree depth, monotonic so churn
  ratchets it up (measured — see pdp-sim). Many pieces are batched into one on-chain transaction.
- **On-chain deletion is whole-piece and asymmetric.** A standalone piece deletes in ~88,800 gas
  with no off-chain work. Removing one blob from a multi-blob aggregate has no on-chain primitive:
  the whole piece is removed, the survivors are re-hashed off-chain into a new aggregate, and that is
  re-registered. This asymmetry is why the size knobs ([§6](#6-the-forgechain-layer)) matter.
- **The blob ceiling is a knob, not a wall.** Piri currently caps a blob at 266338304 raw bytes
  (~254 MiB — a 256 MiB padded piece minus Fr32 padding) because it builds the commP Merkle tree in
  RAM; known improvements (streaming commP) lift this. Ingot treats it as a tunable maximum and
  splits larger objects, defaulting just under the cap so the encryption envelope still fits.
- **The delete primitives are built.** `/blob/remove` is handled end-to-end (Sprue forwards
  `/blob/release` to the nodes and deregisters; Piri releases the space's claim and defers physical
  deletion until the aggregate root retires on-chain via the signed `schedulePieceDeletions`
  path), and `/blob/abort` — translated by Sprue into `/blob/reject` on the node — retires a
  parked (never-accepted) blob — an upload ends in exactly one of accept or reject. The
  indexer still has no retraction. [§9](#9-the-system-contract-piri--sprue--indexer) enumerates
  the contract Ingot needs.

---

## 3. The S3 layer

Ingot implements the [versitygw](https://github.com/versity/versitygw/) `backend.Backend`. It presents standard S3 semantics; the
non-obvious parts:

**Versioning.** Buckets carry a versioning state — `Unversioned` (default), `Enabled`, or
`Suspended`.
- A key with a single version stores its manifest directly (one-block reads); once superseded it
  gains an `ObjectLeaf` grouping its versions: the current version inline, noncurrent versions in
  a per-key sub-MST ordered **newest-first**, version-scoped reads direct seeks — see *Versioned
  storage* below.
- `ListObjects` (V1/V2) returns only the current, non-delete-marked version per key (one head per
  key, skip to the next). `ListObjectVersions` walks all leaves. Delete markers are skipped by the
  former, surfaced by the latter (with the `x-amz-delete-marker` response header).
- Overwrite depends on state: `Enabled` creates a new version and retains the prior one;
  `Suspended`/`Unversioned` replaces the `null` version in place and drives the superseded data's
  delete through the reference index ([§5](#5-the-data-layer)).

**Versioned storage (the per-key version tree).** The full design is
**[`s3-versioning.md`](./s3-versioning.md)**. In brief: the top MST is keyed by the **plain object
key**, and every value block is a keyed union naming its own format. A single-version key's value
is its manifest under `"/objectmanifest/1"` (`"/objectmanifest/2"` when its body is stored as
erasure coding stripes); a superseded key's is an `ObjectLeaf`
`{current, prev, nullSeq}` under `"/objectleaf/0"`, where `current` is the head version
(single-seek reads) and `prev` is a per-key sub-MST of noncurrent versions keyed newest-first by
the inverted per-bucket ordinal (`seq`, from `buckets.next_version_seq`). `seq` (ordering,
internal) and `version_id` (identity, the client handle — a ULID token, or `"null"`) are
**separate fields**, so the null version's replace-in-place semantics fall out instead of needing
a sentinel. Object keys need no escaping and no terminator, and fit `MaxKeyBytes` as-is; the
seq-derived token reveals write ordering, which is accepted (S3 ids are opaque to clients).

**ETags.** The ETag is MD5-based, never the sha256 content digest. A whole-object ETag is the MD5 of
the body; a multipart object's ETag is `hex(md5(concat of the N part MD5s)) + "-N"` (matching
versitygw's `GetMultipartMD5`); each part's ETag is the hex of its MD5. MD5 is computed during ingest
alongside the BLAKE3 tree at no extra pass, and stored in the manifest.

**Conditional requests.** versitygw parses `If-Match`/`If-None-Match`/`If-(Un)Modified-Since` and
`x-amz-copy-source-if-*` but delegates evaluation to the backend. Ingot evaluates them against the
resolved version's ETag/Last-Modified (`412`/`304`). A precondition that gates a mutation
(`If-None-Match: *` create-if-absent, `If-Match` optimistic concurrency) is **re-checked at commit**
in the bucket's `queue-bucket.commit`, which runs one at a time per bucket, so it is race-safe.

**Multipart.** `CreateMultipartUpload` / `UploadPart` / `CompleteMultipartUpload` /
`AbortMultipartUpload` are first-class. The mechanism lives in [§7](#7-cross-cutting-durability-concurrency-retrieval).
A multipart object's BLAKE3 digest and block list are assembled at Complete from per-part trees
recorded by `UploadPart`, so they match a single PUT's without re-reading the parts (see
DESIGN_NOTES).

**Copy.** `CopyObject` within a space is a metadata-only operation: it resolves the source manifest,
writes a new version manifest pinning the **same** digests, and increments the reference index — no
bytes move, no Piri upload. Across spaces (every bucket has its own, and each blob's key is wrapped
bound to its space) the source's plaintext streams through the decrypting read path into new blobs
under the destination's space, as a PUT of those bytes would. `UploadPartCopy` always re-ingests: the
source's plaintext range becomes new parked blobs, exactly like an uploaded part. The source may be
any bucket of the tenant. Both honor `x-amz-copy-source-if-*` (every failure
a 412), require the source bucket to be the destination tenant's, and `CopyObject` honors
`MetadataDirective`.

**Multi-object delete.** `DeleteObjects` mixes delete-marker insertions and specific-version deletes
(each driving the reference path), caps at 1000 keys, supports Quiet mode, and returns a per-entry
result (not atomic). Hilt authorizes the request on `s3:DeleteObject`; an entry naming a version
also needs `s3:DeleteObjectVersion`, checked per entry against the key's action set, and fails with
AccessDenied without it.

**Zero-byte objects.** A 0-byte object stores no blob: Ingot writes a manifest with `size=0`, the
well-known empty MD5 ETag, and no body digest. (Piri's aggregator has no piece for empty content.)

**Checksums.** versitygw threads `x-amz-checksum-*` (CRC32/C, SHA1, SHA256) to the backend; Ingot
validates/echoes them, independent of the internal sha256 content address.

---

## 4. The catalog layer

The catalog is the per-bucket namespace: the MST plus the object manifests it points at.

**The MST** maps each plain object key to its value block, a keyed union — the manifest for a
single-version key, an `ObjectLeaf` once superseded ([§3](#3-the-s3-layer)). It is the forked,
go-cid-only MST. It is the
**source of truth for bucket state**, not merely a local index: because it is a content-addressed,
self-verifying Merkle structure shipped to Forge (the catalog plane), a bucket's entire namespace is
recoverable and portable from the network — the property a plain Postgres table (fast local index, but
not self-verifying, portable, or Forge-recoverable) cannot offer. That credible-exit/durability argument
is why the catalog is an MST; Postgres's wins (range/secondary queries, Object-Lock ergonomics, GC) are
deferred, and a hybrid (relational index *alongside* the MST source-of-truth) is the likely end state.

**The manifest** describes one object version: an envelope — key, version id, created/last-modified,
the S3 `etag` stored verbatim (a multipart ETag cannot be re-derived from the bytes), content-type,
system and user headers, and a delete-marker flag for tombstone versions — plus a `Body`. The `Body`
carries the whole-object `size`, the whole-object BLAKE3 digest that GET and
HEAD return as a raw-codec CID in the `x-cid` header, with the chaining values of its block-aligned
blocks (16 KiB blocks up to 8 MiB, then about sqrt(size / 32 B) blocks: 4096 blocks at 1 GiB, 128 KiB; capped at 32768 from 32 GiB) for verifying ranged reads, and an **ordered, contiguous list of body
blobs** — *shards*, in Forge terms — `[{ digest, offset, length }]` that together cover `[0, size)`:
one entry for a small object, N for a split or multipart object. Each `digest` is the sha256 multihash
Piri stores the shard under and the indexer resolves to a node URL — so this list is what lets a ranged
GET map a byte range to the covering shard(s); whether it *also* needs an external sharded-dag-index
depends on the single- vs multi-shard split in [§8](#8-retrieval-addressing-when-bodies-need-a-sharded-dag-index).

```shell
MST (bucket)
  leaf key = "photos/cat.jpg"           (plain object key)
     │
     └──▶ CID ──▶ single version: {"/objectmanifest/1": ObjectManifest} — one block, one fetch
              ──▶ superseded key:  {"/objectleaf/0": ObjectLeaf}   ← per-key version group
                    │                                                (s3-versioning.md §2)
                    ├ current  { seq, versionId, manifest CID }   (the head version, inline)
                    ├ prev     CID of the per-key sub-MST of noncurrent versions (nil if none)
                    └ nullSeq  a noncurrent null version's seq (0 = none)

                  ObjectManifest        ← one dag-cbor block, catalog plane
                    ├ key          "photos/cat.jpg"
                    ├ seq/versionId  "01J8QX…"          (identity; cached on the leaf's current)
                    ├ created      "2026-06-17T"…       (last-modified)
                    ├ etag         "9b2cf…-3"           (md5-of-md5s-N if multipart, else md5 hex)
                    ├ contentType + http headers + user metadata
                    ├ deleteMarker "false"              (true ⇒ tombstone, no body)
                    └ body
                        ├ size     629_145_600          (600 MiB total)
                        ├ blake3   <whole-body digest>  (the x-cid)
                        └ blobs ── ordered, contiguous, covers [0, size)
                            ├ head     [digest, offset] × up to 1,024, inline ──┐
                            └ extents  [offset, CID] → /blobextent/0 blocks of  │
                                       1,024 entries each, for the rest (none   │
                                       here: three blobs fit inline)            │
          ┌───────────────────────┬───────────────────────┬─────────────────────┘
          ▼                       ▼                       ▼
       blob #0                 blob #1                 blob #2
       digest D0               digest D1               digest D2
       offset 0                offset 256 MiB          offset 512 MiB
       (ends where #1 starts)  (ends where #2 starts)  (ends at size)
          │                       │                       │
   indexer.locate(Dn) ─────▶ Piri node URL ─────▶ ranged HTTP GET (per blob)
          │                       │                       │
   each blob: its own on-chain PIECE if ≥ min, else a subroot in an aggregate
```

*Example: a 600 MiB object split at the default `max_blob_size` (~254 MiB) into three blobs. This is the manifest
shape `bucket/manifest.go` implements (`Body.Blobs`, a stored S3 `etag`, an additional-checksum
field, the `deleteMarker` flag, and a reserved nullable `IndexRoot`). A body of more than 1,024 blobs keeps
the rest in extent blocks the manifest points to by offset, so a ranged GET reads the manifest and
only the extents its range covers (`bucket/blobs.go`). One manifest lists at most 8,389,632 blobs: the 48.8 TiB S3
maximum fits whenever `max_blob_size` is at least 6.11 MiB.*

**The catalog plane.** MST nodes and manifests are dag-cbor blocks. They are batched into CAR
segments and shipped to Piri so the catalog is recoverable, following the existing log-structured
plane model (`logstore`). A mutating operation ships **only the blocks it newly created** — the new
manifest and the MST nodes added by the splice — never MST nodes that already exist and are already
durable. The catalog plane is the per-operation delta. A commit also copies its blocks into
`catalog_journal` in its own transaction; when a segment seals, a `queue-bucket.ship` on the
bucket's subject ships every sealed, unshipped segment, oldest first, and drops their journal rows.
A ship that fails retries with no attempt limit, backing off from 1 s to 5 min, unless it has no authority to ship with: no retry can find any before the bucket's next write captures some, so it fails for good, and that write's commit queues the ship again rather than wait for its seal.

Because many tiny blocks share a CAR, catalog retrieval uses the indexer's **index-claim /
sharded-dag-index path** (block CID → byte range within its CAR shard). This two-level lookup is
retained for the catalog; object bodies do not use it ([§8](#8-retrieval-addressing-when-bodies-need-a-sharded-dag-index)).

**Superseded MST nodes** (from overwrites and deletes) are recorded in a `gc_candidates` table.
They are not collected in this iteration — the catalog accumulates on Piri with mutation volume,
an accepted cost until catalog GC exists ([§9](#9-the-system-contract-piri--sprue--indexer)).

---

## 5. The data layer

The data layer turns an object body into stored blobs and tracks who references them.

**Object → blobs.** A body is hashed (the BLAKE3 tree for the object digest, md5 for the ETag) in a
single streaming pass as it splits, and each blob streams to Piri as it arrives, hashed on the way for
its content address. It becomes an ordered list of content-addressed
blobs, each `≤ max_blob_size`: one blob for objects within the ceiling, a coarse split (e.g. 256 MiB
granularity, not fine chunking) for larger ones. Each blob is allocated on Piri by size and hash
function, and streamed there ([§7](#7-cross-cutting-durability-concurrency-retrieval)).
Streaming is required: the upload service must be able to add a blob by digest code.

**The local store (cache).** An object's blob is teed into a local copy as it streams to Piri, and
the copy is kept once the provider holds the blob. That copy does double duty:
- **Read-after-write (a latency/availability optimization, not a correctness backstop):** a
  just-written object is served from the local copy until the indexer resolves it network-wide. In the
  indexing-service's **production** config the cache TTLs are generous — a 30-day providers cache, a
  7-day claims cache, and a 24 h negative cache (`indexing-service/deploy/.env.production.local.tpl`;
  the ~1 h values are the local/staging block) — and the SP publishes to IPNI itself, so a location
  cached at `accept` has ample time for the IPNI advertisement to propagate. There is therefore no
  realistic expire-before-IPNI window in production, which is why this is an optimization rather than
  a mandatory backstop. The one genuine residual race is a *never-published*
  digest queried in the gap between the accept-time cache write and the SP's first IPNI advertisement,
  which 24 h negative caching could pin; serving from the local copy until **published** (or wiring the
  IPNI-sync notifier, `go-libstoracha/ipnipublisher/notifier`) closes it. *(In the R0/R1 appliance
  topology there is no indexing-service at all — reads resolve from the local Postgres location table —
  so this race doesn't arise there.)*
- **Read cache (optional, recommended):** beyond that floor, the local store serves hot reads
  directly, skipping the indexer→Piri round-trip. Read-after-write retains *recently written* data;
  a cache retains *recently read* data, so the two may use distinct eviction policies over a shared,
  bounded, size-configurable store. *(Built as one directory, a cache for copies the provider
  holds and the writes in progress teed into it, under one byte budget, `local_blob_max_bytes`; each cached copy has a time to live, `cache_ttl`, renewed by reads and
  kept as a `queue-shard.evict` task, and over the budget the least recently renewed copies go
  first; network reads do not fill the cache yet; see §12.)* The
  alternative — a near-stateless Ingot that resolves every read through the indexer — trades
  latency for simpler horizontal scaling; it is a supported mode, but the read-after-write floor
  holds regardless.

The `upload_intents` table records each blob Ingot has written, from ingest until its release:
`(space, digest) → { size, state: uploading│parked│accepted│published, bucket }`. It records how far each blob got for each space, which uploads and releases act on; local
reads and the cache's eviction go by the files themselves. A blob stored as received has the digest
of its bytes, so two spaces can hold one digest: one cached file, an intent per space, and the file
stays while any space still holds an intent for it. The Postgres schema for this and every other Ingot table is in **[Appendix C](#appendix-c--postgres-schema-the-ingot-schema)**.

**Dedup and the reference index.** Piri stores identical bytes once (it answers `allocate` with
"already have it" when the digest exists), so one blob can back many object versions — a re-PUT of
identical bytes, a `CopyObject`, the same content in two buckets. The reverse index makes deletion
safe: **dedup stores the bytes once; the index lets them be deleted once.**
- `blob_refs`: `(space, digest) → { referencing versions }`, in Postgres. It is the queryable
  reverse of what manifests already record.
- A commit adds `(bucket, key, versionId)` to `blob_refs[(space, digest)]` for each body digest.
  A version delete (or null-version overwrite, or lifecycle expiry) removes it; when the set empties
  for that space, the space releases its claim ([§9](#9-the-system-contract-piri--sprue--indexer)).

**Sprue's two dedup paths** (the data layer must model both):
- A **within-space** re-PUT short-circuits in Sprue, which replays the existing claim — no PUT, no
  new accept, same location returned. The reference index simply gains another version.
- A **cross-space** dedup hit (bytes present from another space) returns no upload URL but still
  mints a fresh per-space location claim.

Ingot calls `blob/add` uniformly and lets Sprue decide; the write path never assumes it re-accepts.

---

## 6. The Forge/chain layer

This layer is how blobs become proven storage, and how the size knobs govern deletion.

**Storage.** `allocate` → `PUT` parks a blob in MinIO keyed by its digest. `accept` commits it to
aggregation and publishes its location commitment to the indexer. Storage and retrieval are always
per-blob by digest; the chain layer below never moves bytes.

**Aggregation and the size knobs.** Two parameters, shared by Ingot and Piri, govern on-chain piece
composition (not storage — every blob is stored whole regardless):

- **`min_aggregate_size`** — the deletion-granularity knob (Piri's `min_aggregate_size`, 128 MiB by default). A blob
  **≥ min** becomes its **own** on-chain piece. A blob **< min** is folded with other small blobs
  into a shared aggregate piece (built up to ~min).
- **`max_blob_size`** — bounded by the largest blob Piri accepts (266338304 raw bytes ≈ 254 MiB —
  127/128 of its 256 MiB padded memtree ceiling — liftable). Ingot's default sits an envelope
  allowance under it (`bucket.DefaultMaxBlobSize`); larger objects are split into `≤ max` blobs by
  the data layer.

`min` is the central lever because on-chain cost is **count-driven, not size-driven** (pdp-sim). A
small `min` means most objects are their own piece, so most deletes are O(1) (below); the price is
more pieces — more `addPieces` transactions, a one-time registration tax, and an O(log) proving
ratchet under churn — all bounded, none a per-live-piece cost. The proposed knee is **8 MiB**
(with 16–32 MiB as a fallback if transaction count or base-fee spikes bite). The aggregator keeps
aggregates `≤ max`, and the batch submitter sizes each `addPieces` to the per-tx limit. As of
FWSS v1.3.0 / PDPVerifier v3.4.0 the contract sets no `extraData` cap; the limit is the FVM
`PiecesAdded` event size plus per-tx gas, and the production batch size is a measured value
(pdp-sim).

> **Design decision (for review).** `min`/`max` are the central knobs: `min` trades on-chain piece
> count (transactions, the one-time registration tax, the proving ratchet) against deletion
> granularity (how many objects get O(1) deletes vs. compaction). Starting proposals are `min` = 8 MiB
> and `max` = 256 MiB; ratify against the base-fee and transaction-count budget.

**Deletion has two regimes,** decided by which side of `min` a blob falls:
- **Regime A — blob ≥ `min` (its own piece): O(1) delete.** Schedule the piece for deletion
  (~88,800 gas); no off-chain re-hash. This is the path most objects take.
- **Regime B — blob < `min` (aggregated): compaction.** Schedule the aggregate piece for deletion,
  re-hash the surviving sub-`min` blobs into a fresh aggregate (cheap — ≤ ~`min`, e.g. 8 MiB, not
  256 MiB), and register the new piece. The bytes never move; compaction consumes the persisted
  survivor subroot commPs + offsets to recompute a fresh Merkle root (the old inclusion proofs are
  discarded). This is the sub-`min` tail.

**The delete primitives** are deliberately distinct:
- **`abort(digest)`** retires a **parked** blob (PUT, never accepted): delete the MinIO bytes
  and the allocation record. No chain involvement.
- **`remove(digest)`** releases a **space's claim** on an **accepted** blob. Because dedup is global,
  Piri deletes the bytes and retires the piece only when the per-`(digest, space)` claim count
  reaches zero across **all** spaces (Piri keeps per-`(digest, space)` allocation rows to count on).
  At zero, an own-piece blob takes Regime A and an aggregated blob takes Regime B.

**Bucket teardown.** All blobs share one node-wide PDP data set, so `deleteDataSet` would tear down
the entire node's storage — it is not a per-bucket operation. Deleting a bucket is the ordinary
machinery fanned out: drop the bucket's manifests (its MST nodes go to `gc_candidates`), and `remove`
each distinct body digest its versions reference — each taking Regime A or Regime B by blob size, and
each physically deleted only when no other space still claims it. A large bucket's deletes spread
across proving periods under the `MAX_ENQUEUED_REMOVALS` cap.

**Indexer.** `accept` publishes a per-blob location commitment (`Content = digest`, whole-blob
range). Deletion requires the indexer to retract a commitment keyed by `(space, digest)` — the cache
entry and IPNI advertisement are keyed by `contextID = encode(space, content)`, so a digest alone
cannot name what to remove.

`MAX_ENQUEUED_REMOVALS = 2000` per proving period bounds bulk deletes (spread across periods).

---

## 7. Cross-cutting: durability, concurrency, retrieval

The layers above are static structure; here is how requests flow through them. Every change to a
bucket runs as a task on `queue-bucket`, whose subject is the bucket's space, placed on the instance
that holds the bucket's catalog log, so one change to a bucket runs at a time. An object write is a
`queue-bucket.commit` run in its request, in its turn. Batching a bucket's commits is built and
switched off (`bucketqueue.Deps.BatchCommits`): in production a commit's time goes mostly to applying
its changes, which a batch still does once per commit, so batches saved little and each request
waited for the whole of its batch. With it on, an object write is a
`queue-bucket.commit-batch` the request queues and waits for: a worker lands the bucket's queued
commits together, up to 64 in one transaction (one fsynced append, one root advance), applying them
in the order queued and giving each its own result. A commit that fails leaves the transaction as it
found it, and the rest land. A multipart Complete's commit runs alone, as a `queue-bucket.commit`
sync child of its task, and so does a commit that stages many catalog blocks, in its request: one of several changes (a DeleteObjects), or a put of a body of more than 512 blobs. So does a commit that finds no other request committing to its bucket, which has nothing to share a transaction with. The root update is a **guarded root advance**: the
bucket's MST root moves only if it still equals the root the commit started from; on mismatch the
task runs again from the current root and repeats the (cheap) splice. A task finds its bucket by
name and acts only while the bucket's space is still its subject: a bucket deleted and recreated
under the same name has another space, so a task queued for the first answers `NoSuchBucket`, and
a ship ships nothing. A `queue-bucket.create` that runs again after recording the bucket finds its
own row, in its own space, and succeeds.

### 7.1 Write (single-shot `PutObject`)

```
0. PRECONDITIONS (request)   evaluate If-Match / If-None-Match / If-(Un)Modified-Since (§3)
1. INGEST  (request)         stream body → blake3 tree + md5 in one pass;
                             if size==0 store a manifest only (§3);
                             else split into ceil(size / max_blob_size) blobs
2. UPLOAD  (request, per blob, as the body arrives)
     blob/add(size) → PUT the bytes as they arrive, sha256 on the way (a local copy
       teed into the cache) → PARKED; a failed PUT aborts the allocation and fails the request
     queue-space-shard.add on the blob's subject (waits up to 30 s behind a release):
       conclude the PUT receipt → Sprue issues blob/accept
       → Piri publishes the location commitment; the blob enters aggregation
       (a blob the space holds already is reused and the new allocation aborted)
       record location + intent accepted; take a pending reference, expiring in 24 h
     adopt the local copy into the cache
3. COMMIT  (queue-bucket.commit on the bucket's subject, a Put change)
     load MST at base root; allocate versionId; re-check the preconditions
     write the manifest; splice key+versionId → manifest CID (new MST nodes)
     blob_refs[(space,digest)] += this version, taking over the pending reference
       (an expired reference fails the change with SlowDown)
     if Suspended/Unversioned and a prior null-version existed:
        blob_refs[(space,oldDigest)] -= it; on empty → queue its
        queue-space-shard.release, due after release_grace (default 60 s) → remove (§6)
     count the version as an object gained (and each version it discards as
        one lost): the bucket's totals and the hour's object_usage row
     record superseded MST nodes → gc_candidates
     append the catalog blocks to the bucket's log (one fsync);
     the journal rows, guarded root advance and the rows above commit with the task
4. ACK     return 200 + ETag(md5)   — data is durable+accepted in Piri
```

Ingest, hashing, and the Piri upload all run **in the request, before the commit** (a conclude
runs in the blob's `queue-space-shard.add`, under its space and digest only). The commit does no
large-body work: a manifest write, an MST splice, one fsynced append, a few Postgres writes, and the
guarded root advance. No object is ever held whole in RAM. The catalog manifest is written only after its body blobs are
durable and accepted in Piri, so a crash never leaves a catalog entry pointing at non-durable data.

### 7.2 Multipart

Parts upload concurrently, and each part's blobs are accepted while the client is still uploading.
Each upload's `queue-multipart-upload.accept` task queues a `queue-space-shard.accept` for each
blob of its parked parts, which concludes that blob under the blob's own subject, so `Complete` has
only the last few parts left to accept before it commits. In a region that codes a part is stored
as erasure coding stripes, parked and accepted the same way on `queue-space-stripe`: `UploadPart`
answers once the pieces are on their nodes, and each stripe's `queue-space-stripe.accept`
concludes it.

```
create, add-part, complete, abort and reap run on queue-multipart-upload (subject = uploadId; one at a time)
CreateMultipartUpload → queue-multipart-upload.create: queue-bucket.admit-upload (a closing
                        bucket refuses it); session (state=open); auto-abort scheduled one
                        session TTL out (multipart_session_ttl, default 7 days)
UploadPart(n)         → ingest + split; blob/add + PUT as the body arrives
                        queue-space-shard.add per blob → PARKED (park row + pending reference)
                        a region that codes: stripe/add + PUT per piece; queue-space-stripe.add
                        that parks per stripe → PARKED (put state on its piece rows + pending
                        reference); the part row carries the stripes' records
                        queue-multipart-upload.add-part: record part (parked), taking the
                        references over, and queue the upload's
                        queue-multipart-upload.accept in the same transaction;
                        waiting > 30 s → SlowDown; upload not open → NoSuchUpload
                        ETag = hex(part MD5); a part keeps no local copy
queue-multipart-upload.accept (on the upload's subject, in turn with its other changes)
     session not open → nothing to do
     queue, with its commit, a queue-space-shard.accept per blob of the parked parts, or a
        queue-space-stripe.accept per stripe of a parked part stored as stripes
        (a replacement due now: one pending per blob or stripe); a part with no blobs → accepted
queue-space-shard.accept (subject = space/digest: never beside the blob's release or adds)
     located → nothing to conclude; nothing in the space references it → left for its release
     parked → conclude it (one /ucan/conclude, 2 min timeout); writes commit with the task:
        park → location while the concluded park stands; intent → accepted;
        take the blob off its parts' lists of blobs still to accept; a part left with none → accepted
     a failed conclude fails the task, which records nothing; it retries with no attempt
        limit, from 5 s, up to 5 min apart
     the provider no longer holds the allocation → drop the park and fail for good;
        Complete answers InvalidPart for the part, and the client uploads it again
queue-space-stripe.accept (subject = space/multihash of S: never beside the stripe's release or adds)
     every piece located → nothing to conclude; nothing references it → left for its release
     parked → conclude the stored pieces (one /ucan/conclude, 2 min timeout); writes commit with
        the task: each piece located, the put state cleared; intent → accepted;
        take the stripe off its parts' lists; a part left with none → accepted
     a failed conclude retries as a blob's does
     the upload service does not accept the stripe → clear the put state and fail for good;
        Complete answers InvalidPart for the part, and the client uploads it again
CompleteMultipartUpload([parts]) → queue-multipart-upload.complete
     waiting > 10 s behind the upload's other changes → 409 OperationAborted
     upload already completed → replay its ETag and version id
     validate parts (S3 rules); check the re-hash budget; reserve and report the version id
     queue the accept of each blob or stripe of the named parts still parked (omitted parts
        cannot fail it), committed at once, then bring them forward and wait for them; their
        writes commit before Complete reads the parts and assembles the tree
     accepts not finished within 30 s → 409 OperationAborted, the upload stays open
     a named part still parked (its blob's or stripe's accept failed) → Complete fails, for a retry
     a named part not accepted with the same blobs or stripes → InvalidPart, and the client
        uploads it again
     COMMIT (queue-bucket.commit as a sync child, a Put change): manifest pins ordered
        [blobs..]+ranges; object ETag = hex(md5(concat part MD5s)) + "-N";
        splice; blob_refs += version per digest; guarded root advance;
        in the same transaction: session open→completed (guarded), part trees deleted,
        releases of the unlisted parts' blobs and stripes queued, each on the queue of its
        kind, queue-multipart-upload.reap scheduled one session TTL out
AbortMultipartUpload (or the auto-abort) → queue-multipart-upload.abort
     open uploads only; delete the session (parts cascade) and queue a release, due now,
        of each part blob or stripe still there to release
     parked blobs → abort;  accepted blobs → remove (§6);  stripes → /stripe/remove
queue-multipart-upload.reap
     delete the completed session and its parts; releases nothing
```

The part rows are the accept's queue (`multipart_parts.state`: `parked`, `accepted`), and the accept
is a durable task on the upload's queue, so nothing lives only in memory: a
process that stops mid-upload leaves the accept pending, and it runs again once its lease expires.
Each UploadPart queues the accept as a replacement due now, so an upload has at most one pending.

Accepting during the upload has a cost when an upload is abandoned. Its parts are already
accepted, so an abort or auto-abort removes them (`/blob/remove`) instead of aborting an
allocation, and the storage node has already computed their piece commitments and queued them
for aggregation. The node releases the space's claim and deletes the bytes once their aggregate
retires, as for any deleted object.

A completed multipart object is the ordered union of its parts' blobs plus a manifest of byte ranges;
parts are not restitched. Each part row records its blobs' plaintext lengths, so `Complete` lays out
the byte ranges from the part rows alone. The commit also records each part's byte length
(`Body.PartSizes`), so a later `GET`/`HEAD ?partNumber=N` can resolve part `N` to its byte span and
report `x-amz-mp-parts-count` without re-deriving boundaries from the blob list.

### 7.3 One change per upload (the Abort/Complete race)

`Complete` and `Abort` can arrive concurrently for one `uploadId`. Without coordination one would
commit an object over parts the other is releasing. Every change to an upload runs as a task on
`queue-multipart-upload` with the upload ID as its subject, so they run one at a time: a Complete
and an Abort never overlap, and no part lands beside either. The queue is first in the runner's
order, so a Complete can run its accept and its `queue-bucket.commit` from inside its task. Whichever runs second
sees what the first left: an Abort after a Complete finds the upload completed and answers
`NoSuchUpload`, and a Complete after an Abort finds no session. The Complete's commit moves the
session from `open` to `completed` in the same transaction as the version, guarded on it still
being open.

DeleteBucket first runs `queue-bucket.close`, which refuses a bucket that holds objects and marks
it closing (`buckets.closing`); from then on `queue-bucket.commit` and `queue-bucket.admit-upload`
refuse it with `OperationAborted`. The request then runs `queue-multipart-upload.abort` for each
open upload and `queue-multipart-upload.reap` for each completed one, from the request because the
multipart queue is above the bucket queue, and last runs `queue-bucket.delete`. A create holds the
bucket's subject through `queue-bucket.admit-upload` until it commits, so an upload either exists
before the close, and the delete aborts it, or is refused. In-flight uploads do not block the
delete, as on AWS. Only Hilt refusing the delete reopens the bucket. Hilt not finding the space
means an earlier delete removed it, so this one finishes, and a call that failed on its way leaves
the bucket closing until a retry settles it.

A blob's accept runs under the blob's subject, the one its releases and a write's adds run under,
so an abort, an auto-abort or a part re-upload that releases the blob never does so while it is
being concluded. A release that runs first aborts the allocation, and the accept then finds the park
gone and records nothing; one that runs after removes the accepted blob. Ingot records an
acceptance only while the park row it concluded stands, matched by its `/blob/add` task, swapping
the park for the location in the accept's commit; the release deletes the park and location rows
together in its commit, so a location is never written for a blob a release has taken, nor over a
later park of the same bytes. A part lists the blobs still to be accepted, and each blob's accept
takes itself off the list while it is located, so the part is marked accepted by the last of its
blobs to be accepted. A part replaced or dropped mid-conclude is not there to mark. Ingot treats a `/blob/remove` receipt as
final. If the upload service registers an accepted blob only after a remove that arrived earlier,
as it may when a conclude Ingot gave up on is still running there, that window is the upload
service's to fix, and Ingot does not guard it.

### 7.4 Read (`GetObject`)

```
GET key[?versionId]   (after §3 precondition checks)
   MST → manifest → ordered [blobDigest, byteRange] list  (catalog via the index-claim path)
   per covering blob:
     in local cache/store → serve locally
     else indexer.locate(space, digest) → Piri URL → UCAN /content/retrieve, ranged GET, length-check
   stream to client (concatenating across blobs for split/multipart objects)
```

Object-body retrieval is per-blob by digest and aggregation-invisible — compaction can move a blob
between pieces with no effect on a read. A ranged GET is a ranged fetch of the covering blob(s), not
a walk over sub-blocks.

### 7.5 Concurrency, durability, and failure modes

The only serialized work is the bucket's `queue-bucket` tasks: its commits run one at a time on its
subject, and under versioning two writes to the same key produce distinct versionIds. The guarded
root advance (a Postgres conditional update) is the backstop if a commit ever finds a root it did not
start from; `blob_refs` updates land in its transaction. `DeleteObjects` sends every key in one
commit, so up to 1,000 deletes cost one fsync and one root advance, and a key refused in the request
or by the commit fails alone.

| Case | Handling |
|---|---|
| Crash after PUT, before accept | Bytes parked, with no reference taken; the provider's expiry of the unconcluded allocation is the backstop ([§9](#9-the-system-contract-piri--sprue--indexer)). No `200` was sent. |
| Crash after accept, before commit | Blob durable, held by the pending reference its `queue-space-shard.add` committed; the reference's `queue-space-shard.expire` drops it after 24 h and releases the blob. A crash inside the add, after the conclude, leaves the blob accepted with no reference ([§12](#12-implementation-status--postponed-items)). |
| Guarded-root-advance mismatch | The commit task runs again from the current root and re-splices; blobs already durable, never re-uploaded. |
| Concurrent PUT, same key | Distinct versionIds; the commits run one at a time on the bucket's subject. |
| Concurrent PUT, same content | One blob; both versions reference it; `blob_refs` counts both. |
| Abort vs racing Complete | One change per upload at a time on `queue-multipart-upload` ([§7.3](#73-one-change-per-upload-the-abortcomplete-race)). |
| Abort, auto-abort or part re-upload during an accept's conclude | The upload service refuses whichever of accept and abort comes second; Ingot records the location only while the park row stands ([§7.3](#73-one-change-per-upload-the-abortcomplete-race)). |
| Delete of a digest still referenced by any space | Claim non-empty → no physical delete; only the version/MST entry removed. |
| 0-byte object | No blob; manifest-only, empty MD5 ETag. |
| Conditional request | Backend-evaluated; re-checked at commit for mutations. |

---

## 8. Retrieval addressing (when bodies need a sharded-dag-index)

A body shard (blob) resolves straight from its digest: `accept` publishes an `/assert/location`
commitment keyed by the shard's own digest with a whole-shard range. So the **single-shard** case needs
no index at all — the object digest *is* the shard digest, and a bare digest → location lookup
resolves it. This composes with the [Forge S3 sharding RFC](https://github.com/fil-one/RFC/blob/main/rfcs/2026-04-forge-s3-flat-file-sharding-strategy.md):
its 256 MiB shard threshold is this design's blob ceiling (Piri's `MaxMemtreeSize`), so a shard is a
body blob and — under no-aggregation — its own on-chain piece.

The **multi-shard** case (an object split at the ceiling, or a multipart object) does need an ordering
record, and here there is a deliberate choice. Ingot's manifest carries the ordered
`{digest, offset, length}` list (Ingot-private, lean, no extra index block). The sharding RFC's
alternative is a UnixFS File root node + a sharded-dag-index `nodes` property, which preserves
**credible exit**: `guppy retrieve <root-cid>` reassembles *and decrypts* the whole object with no Ingot
in the loop (guppy can decrypt via the FEE tenant-recipient/recovery path), where the flat manifest
cannot. So the open call for multi-shard objects is **flat manifest (lean, Ingot-only) vs. UnixFS root +
index (stock-tooling plaintext recovery)** — a deliberate trade, not settled here. The compromise:
**skip the index for single-shard objects; build it only for >1 shard.**

The **catalog** is different — many tiny MST/manifest blocks share a CAR — so catalog blocks resolve
via the indexer's index-claim / sharded-dag-index path (block CID → byte range in its shard). That path
is retained for the catalog regardless. *(In the R0/R1 appliance topology, catalog-block lookup is
served from the local Postgres mirror of that contract: `shard_inclusions` (block digest → shard
digest + byte range, recorded by the flush path before a segment is marked shipped) joined to the
shard's `blob_locations` row. A whole-blob location table alone cannot serve catalog blocks — they
are interior slices of shipped CARs, not stored blobs — which is exactly what breaks
retention-retired catalog reads without the inclusion table. Because the local mirror is what
ingot's own reads depend on, the network index publication (`/index/add` at ship time) is
best-effort: its failure is logged, not a ship failure — a wedged indexer must not wedge
retention. A retry queue for failed publications is a TODO.)*

Consuming a bare location commitment is a capability Ingot's locator must gain: today it surfaces a
location only via the inclusion → shard → commitment path and never returns a stored bare
commitment. The locator (`blockstore/locator/indexlocator.go`) and forge reader
(`blockstore/forge.go`) change so a query result whose commitment `Content` equals the queried digest
is surfaced directly as a location.

---

## 9. The system contract (Piri / Sprue / indexer)

Ingot's correct operation depends on these capabilities from the rest of the stack. Several exist;
several are partial or to-build (Ingot owns the whole stack, so these are design items, not
negotiations).

| Capability                                                                                     | Service                         | Status       | Notes                                                                                                                                                                                                               |
|------------------------------------------------------------------------------------------------|---------------------------------|--------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `allocate` / `PUT` / `accept` blob lifecycle                                                   | Piri/Sprue                      | **exists**   | The storage primitive Ingot builds on.                                                                                                                                                                              |
| Ingot-timed accept (PUT a part, conclude it later)                                              | Ingot + Sprue                   | **exists**   | `forgeclient.BlobAdd` with `WithConclude(false)` stops at the conclude seam (`BlobConcludeAll` finishes it, taking up to 1000 receipts per `/ucan/conclude`); UploadPart parks (durable, unaggregated), and each blob's `queue-space-shard.accept`, queued by the upload's `queue-multipart-upload.accept`, concludes it; Sprue's conclude handler already ran accept standalone, and a repeated conclude of the same put receipt is harmless. Ingot still does **not** issue `accept` (Piri requires the upload-service DID). |
| `abort(digest)` — drop a parked blob                                                           | Piri + Sprue + libforge         | **exists**   | `/blob/abort` on Sprue translates to `/blob/reject` on Piri, which refuses blobs the invoking space has accepted (`BlobAccepted`), deletes the space's allocation, and drops the bytes once no space holds an allocation or acceptance. Sprue recovers the provider from the `cause` receipt chain (a parked blob has no registration). Abort/TTL/supersede unwind through it.  |
| `remove(digest)` — per-space claim release; physical delete/piece-retire at zero global claims | Piri + Sprue + libforge         | **exists**   | `/blob/remove` on Sprue forwards `/blob/release` to Piri, which deletes the space's allocation/acceptance/claim; at zero claims bytes delete immediately (unaggregated) or via the pending-removal sweep once the whole aggregate root is dead (FIL-623/624). Sprue forwards to primary + replicas (FIL-522). |
| Configurable, adaptive size policy (`min`/`max`); batch guard for the `extraData` cap          | Piri                            | **partial**  | `MinAggregateSize` is configurable (`min_aggregate_size`, 128 MiB by default); lower it to ~8 MiB. The contract sets no cap on the `addPieces` batch (FWSS v1.3.0); size it to the FVM `PiecesAdded` event-size + per-tx gas — a measured ceiling (default `BatchSize=10` is safely within it) (pdp-sim). No contract change. |
| Compaction (Regime B) + complete the on-chain delete signature                                 | Piri                            | **partial**  | Whole-root delete is signed and wired (`schedulePieceDeletions` with `SignSchedulePieceRemovals` extraData); compaction (remove + re-hash survivors + re-add) is new.                                               |
| De-dup at accept (don't re-aggregate a digest already a live piece)                            | Piri                            | **to-build** | Backstops one-piece-per-content once accept timing is Ingot-driven.                                                                                                                                                 |
| Parked-allocation GC + honor `Expires`                                                         | Piri                            | **exists**   | The provider expires an allocation never concluded, which bounds leakage when an abort never arrives.                                                                                                               |
| Indexer delete by `(space, digest)` / location-claim CID                                       | Indexer + Sprue                 | **to-build** | IPNI removal mechanics are the indexer's.                                                                                                                                                                           |
| Bare location commitment served by blob digest                                                 | Indexer                         | **exists**   | `accept` publishes it; the indexer caches it. Ingot's locator must learn to consume it ([§8](#8-retrieval-addressing-when-bodies-need-a-sharded-dag-index)).                                                        |
| Batch `allocate`/`accept`                                                                      | libforge + Sprue + Piri + Ingot | **partial**  | `/ucan/conclude` takes up to 1000 blobs' put receipts, and Sprue issues the accepts to each node in one request, with a receipt per blob. Ingot concludes each blob on its own, under the blob's subject, as the blobs arrive. `allocate` is one RPC per blob. |
| Lift the 256 MiB blob ceiling (streaming commP)                                                | Piri                            | **optional** | Reduces large-object splitting; not required for the first cut.                                                                                                                                                     |
| `allocate-by-size` + bind-digest-after (streamed body writes)                                  | Piri + Sprue + Ingot            | **exists**   | [§10](#10-deployment-topology--the-digest-before-upload-cost). Every body blob is added by size and hash function (`/blob/add` by digest code) and its digest computed during the PUT.                              |

**Determinism / idempotency Ingot must preserve.** The `accept` invocation is built deterministically
(stable CID, today via `WithNoNonce` over `{space, digest, size, put-task}`); re-driving accept must
reuse the same put-task link. `remove`/`abort` must be idempotent. The forge-root advance must
happen only after a successful guarded root advance. The catalog log appends before the advance, so
a commit that fails after its append leaves an op-root the bucket never adopted in the segment; the
ship advances `forge_root_cid` to an op-root only while the bucket's `root_cid` still equals it.

---

## 10. Deployment topology & the digest-before-upload cost

Ingot adds each blob by size and hash function (`/blob/add` by digest code), streams its bytes to
Piri as the body arrives, and computes the digest on the way, so hashing runs alongside the upload
instead of before it. The upload service must support an add by digest code; a write fails
otherwise.

The trade is topology-dependent:
- **Same-rack (current): Ingot and Piri share a rack, the client is remote.** Pre-hashing buys no
  trust, so allocating by size and binding the digest after the PUT costs nothing and pipelines
  hashing with upload.
- **Client-colocated (future): Ingot in the client's datacenter, Piri the only remote hop.**
  Pre-hashing would buy integrity, so digest-before-upload would earn its keep there.

---

## 11. Known gaps & open questions

- **Object-size distribution through Ingot** decides how often deletes take Regime A (O(1)) vs
  Regime B (compaction), and the true `addPieces` transaction count — the main input to the `min`
  choice.
- **`min`/`max` final values** — 8 MiB / 256 MiB are the starting proposals; confirm against the
  base-fee and transaction-count budget.
- **Lifting the 256 MiB ceiling** (streaming commP) versus the simplicity of coarse splitting.
- **Local cache vs near-stateless** — cache sizing/eviction, or commit to near-stateless (#48).
- **Catalog GC** — `gc_candidates` is a write-only log this iteration; the catalog CARs on Piri grow
  with mutation volume until a collector exists.
- **Monotonic `nextPieceId` ratchet** under heavy churn (pdp-sim) — possibly periodic dataset
  rotation.
- **Compaction trigger policy**, the **`allocate-by-size`** security model, and the **batch**
  allocate/accept wire format.

---

## Appendix A — Why the architecture looks like this

The MVP this supersedes had six structural problems; each is resolved by a layer above.

| Problem                                       | Resolved by                                                                                                                                                                                                         |
|-----------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| A per-bucket lock held across the whole write | Ingest and upload run in the request; only the MST splice, the append and the guarded root advance run in the bucket's serialized commit. [§7.1](#71-write-single-shot-putobject)                        |
| The whole object buffered in memory           | Hash while streaming to Piri; nothing held whole in RAM. [§5](#5-the-data-layer), [§7.1](#71-write-single-shot-putobject)                                                                                           |
| No multipart, no abort                        | Parked part-blobs accepted during the upload, one change per upload at a time; abort = `/blob/abort` (parked) / `remove` (deduped). [§7.2](#72-multipart)–7.3, [§9](#9-the-system-contract-piri--sprue--indexer)          |
| Objects chunked into CARs to obtain a digest  | Object body = one blob (≤ `max`) or a coarse `≤ max` split; no fine chunking, no CAR. [§5](#5-the-data-layer), [§10](#10-deployment-topology--the-digest-before-upload-cost)                                        |
| No delete of superseded data                  | Reference index + per-space `remove` + Piri's global claim gate + indexer delete; O(1) for ≥ `min` blobs. [§5](#5-the-data-layer), [§6](#6-the-forgechain-layer), [§9](#9-the-system-contract-piri--sprue--indexer) |
| Aggregation blocked partial deletes           | A small `min` makes most blobs their own piece (O(1) delete); compaction handles only the sub-`min` tail. [§6](#6-the-forgechain-layer)                                                                             |

## Appendix B — Glossary

- **Space** — a Forge tenancy/identity; each Ingot bucket is associated with one. Piri stores across
  many spaces and dedups bytes globally by digest.
- **Bucket** — an S3 bucket; one per-bucket MST, associated with a space.
- **Blob** — `(sha256 digest, bytes)`, the unit Piri stores; `≤ max_blob_size`.
- **Piece** — the on-chain proof unit (a CommP Merkle root). A blob ≥ `min` is its own piece; smaller
  blobs share an **aggregate** piece as **subroots**.
- **Parked** — a blob that has been PUT but not yet accepted: durable in MinIO, not yet proven.
- **Manifest** — the dag-cbor record for one object version: ordered list of sha256-addressed
  blobs + size + whole-object BLAKE3 digest + etag/metadata.
- **MST** — the per-bucket Merkle Search Tree mapping plain object keys to their value blocks (a
  manifest, or an `ObjectLeaf` once a key is superseded).
- **Plane** — a shipping pipeline. The **data** plane is object blobs (direct to Piri); the
  **catalog** plane is MST nodes + manifests (CAR-batched).
- **Claim** — a space's reference to a blob; `remove` releases it, and Piri deletes bytes when no
  space holds a claim.
- **Local store** — Ingot's on-disk copy of a blob (the cache); the read-after-write source and the
  read cache.
- **Guarded root advance** — advancing the bucket MST root only if it still matches the root the
  `queue-bucket.commit` started from.
- **`queue-multipart-upload`** — the task queue every change to a multipart upload runs on, with
  the upload ID as its subject, so a Complete and an Abort of one upload never overlap.
- **Reference index (`blob_refs`)** — `(space, digest) → versions`, the reverse map that gates
  deletion.
- **IPNI** — InterPlanetary Network Indexer; the indexer's durable, network-wide advertisement layer
  that backs long-term location resolution and propagates asynchronously (the read-after-write gap in
  [§5](#5-the-data-layer)).
- **commP** — the Filecoin piece commitment: the Merkle-root CID a PDP piece is identified and proven
  by.
- **subroot** — a member blob's commP inside an aggregate piece; the aggregate's on-chain root is the
  Merkle root over its subroots.
- **PDPVerifier** — the on-chain contract that records pieces (proof roots) in a data set and verifies
  possession proofs.
- **contextID** — the indexer/IPNI key for a published claim, `encode(space, content)`; a deletion
  must name it, so it is per-`(space, digest)`, not per-digest.

## Appendix C — Postgres schema (the `ingot` schema)

The relational tables as migrated (`migrations/sql/*.sql`), including the catalog log's
**segment** metadata and per-operation **op-roots** (owned by the [`logstore`](../logstore)
package). Object **manifests** and **MST nodes** are not rows here — they are content-addressed
dag-cbor *blocks* in the catalog plane ([§4](#4-the-catalog-layer)) — except that the **catalog
journal** keeps a copy of each block until the segment it went into ships. CIDs and blob digests
(sha256 multihashes) are stored as `bytea`. The ER view is in
[`diagrams.md`](./diagrams.md#postgres-schema-as-migrated).

```sql
-- One row per bucket: the space its data lives in, the S3 versioning state, the
-- committed MST root, and the root that is durable on Forge (advanced only when
-- a catalog segment ships, and only while root_cid still equals the op-root).
-- The bucket-level S3 configuration rides here too: object lock, tagging,
-- default encryption and the bucket's own CORS document, each NULL until
-- configured.
CREATE TABLE ingot.buckets (
    name               text PRIMARY KEY,
    root_cid           bytea,                            -- committed MST root (locally durable)
    forge_root_cid     bytea,                            -- MST root durable on Forge (lags root_cid)
    created_at         timestamptz NOT NULL DEFAULT now(),
    space              text NOT NULL,                    -- Forge space DID (minted by Hilt, one per bucket)
    tenant             text NOT NULL CHECK (tenant <> ''), -- owning tenant DID; copy paths refuse a foreign source
    versioning         text NOT NULL DEFAULT 'unversioned'
                           CHECK (versioning IN ('unversioned','enabled','suspended')),
    next_version_seq   bigint NOT NULL DEFAULT 0,        -- per-bucket version ordinal (§3)
    object_lock_config bytea,                            -- auth.BucketLockConfig JSON; NULL = never configured
    bucket_tagging     bytea,                            -- tag set as a JSON object; NULL = no tag set
    cors_config        bytea,                            -- the bucket's own CORS XML; NULL = the gateway default (docs/s3-cors.md)
    encryption         text CHECK (encryption IN ('AES256','none')),
                                                         -- default encryption; NULL = unconfigured (encrypts)
    closing            boolean NOT NULL DEFAULT false,   -- set by DeleteBucket's queue-bucket.close (§7.3)
    objects_added      bigint NOT NULL DEFAULT 0 CHECK (objects_added >= 0),
                                                         -- versions and delete markers ever committed
    objects_removed    bigint NOT NULL DEFAULT 0 CHECK (objects_removed >= 0),
                                                         -- versions and delete markers ever discarded
    bytes_added        bigint NOT NULL DEFAULT 0 CHECK (bytes_added >= 0),
                                                         -- sizes of the versions and parts ever stored
    bytes_removed      bigint NOT NULL DEFAULT 0 CHECK (bytes_removed >= 0)
                                                         -- sizes of the versions and parts ever removed
);
-- A bucket is its own space: the commits that drop a space's claims are one
-- bucket's, which run one at a time, so a release queued only once no claim
-- is left misses none.
CREATE UNIQUE INDEX buckets_space_key ON ingot.buckets (space);

-- The catalog log's segment lifecycle (owned by logstore; see logstore/README.md).
-- seq is drawn from the shared ingot.segment_seq sequence. state holds only
-- open/sealed: shipped is the shipped_at stamp. The 'data' plane arm is dead
-- (the log is catalog-only) but remains in the CHECK.
CREATE SEQUENCE ingot.segment_seq;
CREATE TABLE ingot.segments (
    seq          bigint PRIMARY KEY,
    plane        text   NOT NULL CHECK (plane IN ('data','catalog')),
    state        text   NOT NULL CHECK (state IN ('open','sealed')),
    sealed_at    bigint,
    size_bytes   bigint NOT NULL DEFAULT 0,
    sha256       bytea,
    shipped_at   bigint,
    bucket       text   NOT NULL,                        -- the log is segregated per bucket
    index_digest bytea,                                  -- shipped sharded-dag-index blob
    car_stripe   bytea,                                  -- multihash of S when the CAR is stored as a stripe
    index_stripe bytea,                                  -- the same for the index blob; both written before the ship sends
    retired_at   bigint,                                 -- files unlinked; the row stays until DeleteBucket
    dead_bytes   bigint                                  -- already dead when shipped; NULL = unmeasured
);
CREATE INDEX segments_bucket_idx ON ingot.segments (bucket);
CREATE INDEX segments_plane_seq_idx ON ingot.segments (plane, seq);
-- Retired rows accumulate until DeleteBucket; opening a bucket's log and the
-- startup sweep read only the unretired ones.
CREATE INDEX segments_unretired_idx ON ingot.segments (plane, bucket, seq)
    WHERE retired_at IS NULL;

-- Per-segment record of the bucket-root advances that landed in it; shipping
-- replays these into buckets.forge_root_cid under the guard above.
CREATE TABLE ingot.segment_op_roots (
    seq        bigint NOT NULL REFERENCES ingot.segments(seq) ON DELETE CASCADE,
    seq_within int    NOT NULL,
    bucket     text   NOT NULL,
    root_cid   bytea  NOT NULL,
    PRIMARY KEY (seq, seq_within)
);

-- The catalog journal: a copy of every catalog block a commit appended to the
-- log, written in the root advance's transaction and deleted in the one that stamps
-- its segment shipped (or, for the whole bucket, when DeleteBucket empties its
-- root), so a copy of the database holds the blocks only this host's disk would
-- otherwise hold. seq has deliberately no foreign key: logstore
-- recovery deletes the row of an open segment whose CAR is missing, and the
-- blocks must outlive it.
CREATE TABLE ingot.catalog_journal (
    seq        bigint      NOT NULL,                     -- the log segment it went into
    bucket     text        NOT NULL REFERENCES ingot.buckets(name) ON DELETE CASCADE,
    cid        bytea       NOT NULL,
    data       bytea       NOT NULL,                     -- the block's bytes
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (seq, cid)
);
CREATE INDEX catalog_journal_bucket_seq_idx ON ingot.catalog_journal (bucket, seq);

-- Reverse index (§5, §6): which object versions reference each blob. One row per
-- (digest, version). A blob's space-claim is released when no rows remain for
-- (space, digest); Piri then deletes the bytes once no space claims the digest at
-- all. `space` is denormalized from buckets for a direct claim query.
CREATE TABLE ingot.blob_refs (
    digest      bytea NOT NULL,                          -- sha256 multihash of the blob
    bucket      text  NOT NULL,
    object_key  text  NOT NULL,
    version_id  text  NOT NULL,
    space       text  NOT NULL,                          -- = buckets.space (denormalized)
    PRIMARY KEY (digest, bucket, object_key, version_id)
);
-- Drives "is (space, digest) still claimed?", one of the references a release counts.
CREATE INDEX blob_refs_claim_idx ON ingot.blob_refs (space, digest);

-- A write's use of a blob before its commit or part row records it: taken by
-- the write's queue-space-shard.add, taken over (deleted, its expiry cancelled)
-- by the claim or part row, or dropped at the deadline by the
-- queue-space-shard.expire. A stripe's is taken by a queue-space-stripe.add
-- and dropped by a queue-space-stripe.expire.
CREATE TABLE ingot.blob_pending_refs (
    add_task    uuid        PRIMARY KEY,                 -- the add that took it
    expire_task uuid        NOT NULL UNIQUE,             -- the expire of the add's queue, due at deadline
    space       text        NOT NULL,
    digest      bytea       NOT NULL,
    deadline    timestamptz NOT NULL                     -- 24 h after the add
);
CREATE INDEX blob_pending_refs_blob ON ingot.blob_pending_refs (space, digest);

-- The local-store index (§5): every blob Ingot has written, per space. state
-- advances uploading → (parked →) accepted → published; published
-- is written with the first reference claim. Evicting the cached copy leaves
-- the rows and their states.
CREATE TABLE ingot.upload_intents (
    space       text   NOT NULL,                         -- the upload's space
    digest      bytea  NOT NULL,                         -- sha256 multihash of the blob
    size        bigint NOT NULL,                         -- stored (envelope) bytes = file size
    state       text   NOT NULL
                    CHECK (state IN ('uploading','parked','accepted','published')),
    bucket      text,                                    -- owner ref (originating op), for cleanup
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now(),      -- last state change
    PRIMARY KEY (space, digest)
);
-- A digest's intents in every space (the cached file is one per digest).
CREATE INDEX upload_intents_digest_idx ON ingot.upload_intents (digest);
-- The bytes of uploads left 'uploading' past a deadline (the stalled-upload sum).
CREATE INDEX upload_intents_stalled_idx ON ingot.upload_intents (updated_at) INCLUDE (size)
    WHERE state = 'uploading';

-- Local blob location table (§8, appliance topology): (space, digest) →
-- provider/URL, captured at accept, in place of the indexing-service.
CREATE TABLE ingot.blob_locations (
    space      text   NOT NULL,
    digest     bytea  NOT NULL,
    provider   text   NOT NULL,                          -- provider/node DID
    url        text   NOT NULL,                          -- retrieval URL
    size       bigint NOT NULL,                          -- whole-blob byte length
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (space, digest)
);

-- The pieces of each erasure coding stripe a space holds or is adding, one row
-- per slot, keyed by the multihash of S (the link of the stripe's record).
-- Written by the stripe's queue-space-stripe.add with its intent, before the
-- puts are concluded and with no location, and deleted by its
-- queue-space-stripe.release. provider and url come from the /stripe/accept
-- receipt. size, add_task, accept_task and put_invocation are a parked
-- piece's put state, what concluding the stripe needs of it: written by an
-- add in part mode, NULL otherwise, and cleared when the stripe's
-- queue-space-stripe.accept has it accepted or fails for good. put_invocation
-- carries derived signer keys and is as sensitive as a blob park's.
CREATE TABLE ingot.stripe_pieces (
    space          text   NOT NULL,
    stripe         bytea  NOT NULL,                      -- multihash of S
    slot           int    NOT NULL,
    digest         bytea  NOT NULL,                      -- the piece's sha256 multihash
    provider       text   NOT NULL DEFAULT '',           -- node DID that issued the location commitment
    url            text   NOT NULL DEFAULT '',           -- retrieval URL for the piece
    size           bigint,                               -- the piece's byte count
    add_task       bytea,                                -- /stripe/add task CID
    accept_task    bytea,                                -- /stripe/accept task CID
    put_invocation bytea,                                -- sealed /http/put invocation (sensitive)
    PRIMARY KEY (space, stripe, slot)
);
-- A read finds a stripe's piece by the piece's own digest.
CREATE INDEX stripe_pieces_digest_idx ON ingot.stripe_pieces (space, digest);

-- FEE encryption parameters of each encrypted body blob: exactly the inputs a
-- range read's decryptor needs, so it can decrypt any span without fetching the
-- envelope header. The base nonce, chunk size and plaintext length are in the
-- protected header, which aad holds. Every encrypted blob has a row (written
-- before its manifest commits); a referenced blob with no row is a read error,
-- never plaintext.
-- Deliberately no FK to blob_locations: the two have independent lifecycles.
-- Deleting the row is the per-blob crypto-shred.
CREATE TABLE ingot.blob_encryption_params (
    space              text   NOT NULL,
    digest             bytea  NOT NULL,                  -- ciphertext blob multihash, as in blob_locations
    region_wrapped_cek bytea  NOT NULL CHECK (octet_length(region_wrapped_cek) > 0),
                                                         -- CEK wrapped by the region key provider; never the raw CEK
    region_key_version text   NOT NULL CHECK (region_key_version <> ''),
                                                         -- region KEK version that produced the wrap
    header_len         bigint NOT NULL CHECK (header_len > 0),
                                                         -- encoded envelope length; the ciphertext starts here
    aad                bytea  NOT NULL CHECK (octet_length(aad) > 0),
                                                         -- COSE Enc_structure, bound into every chunk's GCM tag;
                                                         -- its protected header holds the body parameters
    created_at         timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (space, digest)
);

-- Shard inclusions (§8): which shipped CAR contains block B, at what byte range
-- (inclusive). Written by the flush path before a segment marks shipped, so
-- retention can never retire blocks the read tier cannot resolve.
CREATE TABLE ingot.shard_inclusions (
    space        text   NOT NULL,
    digest       bytea  NOT NULL,                        -- inner block multihash
    shard_digest bytea  NOT NULL,                        -- enclosing shard CAR multihash
    range_start  bigint NOT NULL,
    range_end    bigint NOT NULL,
    PRIMARY KEY (space, digest)
);

-- One row per in-flight multipart upload (§7.2). Every change to it runs on
-- queue-multipart-upload (§7.3): Complete moves it from 'open' to 'completed',
-- and Abort deletes it. 'completed' rows are retained so a duplicate Complete is
-- idempotent, then deleted by queue-multipart-upload.reap. The header, lock and
-- tagging columns carry CreateMultipartUpload's metadata into the Complete-time
-- manifest; committed_* hold what Complete returned, for a duplicate Complete to
-- replay. space is recorded so teardown never depends on the bucket row.
CREATE TABLE ingot.multipart_sessions (
    upload_id                 text PRIMARY KEY,
    bucket                    text NOT NULL,
    object_key                text NOT NULL,
    state                     text NOT NULL DEFAULT 'open'
        CHECK (state IN ('open','completed')),
    content_type              text,
    metadata                  jsonb,                     -- user metadata
    created_at                timestamptz NOT NULL DEFAULT now(),
    content_encoding          text,
    content_disposition       text,
    content_language          text,
    cache_control             text,
    expires                   text,
    website_redirect_location text,
    checksum_algorithm        text,
    checksum_type             text,
    lock_mode                 text,                      -- x-amz-object-lock-* headers, stamped at Complete
    lock_retain_until         timestamptz,
    lock_legal_hold           text,
    tagging                   text,                      -- raw x-amz-tagging header
    committed_etag            text,                      -- NULL until 'completed'
    committed_version_id      text,
    space                     text NOT NULL DEFAULT '' CHECK (space <> ''),
    state_changed_at          timestamptz NOT NULL DEFAULT now(),
    plaintext                 boolean NOT NULL DEFAULT false -- parts stored as received (decided at create)
);

-- One row per uploaded part. A part larger than max_blob_size maps to several
-- blobs, so blob_digests is an ordered array. checksum is the part's declared-
-- algorithm value, or the internal full-object CRC64NVME when the session
-- declares none.
CREATE TABLE ingot.multipart_parts (
    upload_id     text   NOT NULL REFERENCES ingot.multipart_sessions(upload_id) ON DELETE CASCADE,
    part_number   int    NOT NULL,
    etag_md5      bytea  NOT NULL,                       -- md5 of the part bytes (the part ETag)
    size          bigint NOT NULL,
    blob_digests  bytea[] NOT NULL,                      -- ordered; one entry per ≤ max_blob_size blob
    span_lengths  bigint[],                              -- each blob's span in the object (bytes before encryption); NULL on rows from before 00030
    state         text   NOT NULL DEFAULT 'parked'       -- the accept's queue (§7.2)
                      CHECK (state IN ('parked','accepted')),
    created_at    timestamptz NOT NULL DEFAULT now(),
    checksum      text   NOT NULL DEFAULT '',
    unaccepted    bytea[] NOT NULL DEFAULT '{}',         -- a parked part's blobs or stripes still to be accepted; each one's accept takes itself off
    stripe_records bytea[],                              -- a part stored as stripes: each stripe's encoded record, once, for Complete to write, and blob_digests then names stripes, whose accepts and releases are queue-space-stripe tasks; NULL for a part of blobs
    PRIMARY KEY (upload_id, part_number),
    CHECK (span_lengths IS NULL OR cardinality(span_lengths) = cardinality(blob_digests))
);
CREATE INDEX multipart_parts_parked ON ingot.multipart_parts (upload_id, part_number) WHERE state = 'parked';
-- The parts that name a blob (blob_digests @> ARRAY[digest]): reference counts and releases.
CREATE INDEX multipart_parts_blob_digests_gin ON ingot.multipart_parts USING gin (blob_digests);

-- The part's BLAKE3 tree, hashed at the object offset UploadPart assumed and
-- merged into the object's digest at Complete (see blake3tree). Its own
-- table because it is large (about 320 KiB for a 5 GiB part) and short-lived:
-- Complete deletes the upload's rows once the manifest holds the object's
-- tree; only Complete's listing joins it. No row: no tree recorded, Complete
-- re-hashes the part.
CREATE TABLE ingot.multipart_part_trees (
    upload_id     text     NOT NULL,
    part_number   int      NOT NULL,
    tree_offset   bigint   NOT NULL,                      -- object offset the part was hashed at (assumed)
    chunk_log     smallint NOT NULL,                      -- block size of blocks, base-2 exponent of chunks
    nodes         bytea,                                  -- aligned subtrees (blake3tree.EncodeSubtrees)
    blocks        bytea,                                  -- blocks at chunk_log
    head          bytea,                                  -- bytes before the part's first chunk boundary (< 1 KiB)
    tail          bytea,                                  -- bytes after its last (< 1 KiB)
    root          bytea,                                  -- the part's own hash, when hashed at offset 0
    PRIMARY KEY (upload_id, part_number),
    FOREIGN KEY (upload_id, part_number) REFERENCES ingot.multipart_parts(upload_id, part_number) ON DELETE CASCADE
);

-- Deferred-accept multipart (§7.2): the state needed to conclude (or abort) a
-- parked blob later. The upload's accept swaps this row for the blob's
-- blob_locations row in one transaction. Keyed by (space, digest), like upload_intents: the
-- allocation is the space's, and dedup shares a park across the space's
-- sessions and parts.
CREATE TABLE ingot.blob_parks (
    space          text   NOT NULL,
    digest         bytea  NOT NULL,
    add_task       bytea  NOT NULL,                      -- /blob/add task CID (abort cause)
    accept_task    bytea  NOT NULL,                      -- /blob/accept task CID (conclude poll target)
    put_invocation bytea  NOT NULL,                      -- sealed /http/put invocation
    size           bigint NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (space, digest)
);

-- Superseded MST node CIDs, recorded on overwrite/delete (§4, §9). Write-only
-- this iteration — no catalog GC yet; a future collector consumes it.
CREATE TABLE ingot.gc_candidates (
    cid         bytea PRIMARY KEY,                       -- superseded MST node CID
    bucket      text,
    created_at  timestamptz NOT NULL DEFAULT now()
);

-- The revocation-firehose cursor: one row holding the resume point in the
-- revocation service's stream. No row means "start at the stream's head".
CREATE TABLE ingot.revocation_cursor (
    id          boolean PRIMARY KEY DEFAULT true CHECK (id), -- single-row latch
    token       text NOT NULL,                           -- the service's cursor the next reconnect resumes after
    updated_at  timestamptz NOT NULL DEFAULT now()
);

-- The object bytes GetObject sent to clients, by bucket space and hour, and
-- the total the auth service last acknowledged. A row is due for reporting
-- whenever the two differ.
CREATE TABLE ingot.egress_usage (
    space          text        NOT NULL,                 -- bucket space DID
    hour           timestamptz NOT NULL,                 -- start of the hour
    bytes_sent     bigint      NOT NULL CHECK (bytes_sent > 0),
    bytes_reported bigint      NOT NULL DEFAULT 0 CHECK (bytes_reported >= 0),
    dirty_since    timestamptz,                          -- when its unreported part became due; NULL when up to date
    reported_at    timestamptz,                          -- when it was last acknowledged
    PRIMARY KEY (space, hour),
    CHECK ((dirty_since IS NULL) = (bytes_sent = bytes_reported))
);

-- The egress flushes already added to egress_usage, by the ID an instance
-- gives each flush. The add records the ID in the statement that adds the
-- counts, so a flush retried after a failed write that committed adds nothing.
CREATE TABLE ingot.egress_flushes (
    id       uuid        PRIMARY KEY,
    added_at timestamptz NOT NULL DEFAULT now()          -- deleted with the acknowledged counts
);

-- A bucket's object and byte totals (buckets.objects_added, objects_removed,
-- bytes_added, bytes_removed) as of
-- each hour in which they changed, by its space, and the totals the auth
-- service last acknowledged. A commit copies the bucket's totals to the
-- current hour's row in its own transaction. A row is due for reporting
-- whenever a total differs from the one acknowledged.
CREATE TABLE ingot.object_usage (
    space            text        NOT NULL,               -- bucket space DID
    hour             timestamptz NOT NULL,               -- start of the hour
    added            bigint      NOT NULL CHECK (added >= 0),
    removed          bigint      NOT NULL CHECK (removed >= 0),
    added_reported   bigint      NOT NULL DEFAULT 0 CHECK (added_reported >= 0),
    removed_reported bigint      NOT NULL DEFAULT 0 CHECK (removed_reported >= 0),
    bytes_added      bigint      NOT NULL DEFAULT 0 CHECK (bytes_added >= 0),
    bytes_removed    bigint      NOT NULL DEFAULT 0 CHECK (bytes_removed >= 0),
    bytes_added_reported   bigint NOT NULL DEFAULT 0 CHECK (bytes_added_reported >= 0),
    bytes_removed_reported bigint NOT NULL DEFAULT 0 CHECK (bytes_removed_reported >= 0),
    dirty_since      timestamptz,                        -- when its unreported part became due; NULL when up to date
    reported_at      timestamptz,                        -- when it was last acknowledged
    PRIMARY KEY (space, hour),
    CHECK ((dirty_since IS NULL) = (added = added_reported AND removed = removed_reported AND
                                    bytes_added = bytes_added_reported AND bytes_removed = bytes_removed_reported))
);
```

Relationships at a glance: `segment_op_roots` cascades from `segments`, `multipart_parts` from
`multipart_sessions`, `multipart_part_trees` from `multipart_parts`, and `catalog_journal`
from `buckets` — the schema's only true foreign keys. `catalog_journal`
references a `segments.seq` by value, deliberately. `blob_refs`, `segments`,
`multipart_sessions` and `gc_candidates` reference a `buckets.name` by value,
`shard_inclusions` joins `blob_locations` on `shard_digest`, and `blob_encryption_params` joins
`blob_locations` on `(space, digest)` with deliberately no FK. `stripe_pieces` keys a stripe's
pieces by the same `(space, digest)` its intent and encryption parameters use. `revocation_cursor` stands alone,
as do `egress_flushes`, `egress_usage` and `object_usage`, which outlive their bucket so its last hours can still be reported.
A space's references to a blob are its `blob_refs` claims, its `blob_pending_refs` rows, and the
parts of its open multipart sessions, counted in one statement
(`registry.CountReferences`). The drop of the last claim queues `remove(digest)`
([§6](#6-the-forgechain-layer)) as a `queue-space-shard.release` task on the task runner, subject
`<space>/<hex digest>`, in the same transaction and due after the release grace; the release does
nothing while any reference remains. A stripe of a striped body, or of a multipart part stored as
stripes, is released the same way by a `queue-space-stripe.release`, on the subject of the space
and the multihash of S.
`upload_intents` and `blob_parks` are keyed by
`(space, digest)`, like every other blob table — the disk-side and park-side indexes, shared across whatever objects of the
space reference the same bytes. The cached file itself is one per digest, shared across spaces, and
goes with the last intent for it.

### Task queue tables

The task runner ([libforge's `taskrunner`](https://github.com/fil-forge/libforge/blob/main/taskrunner/README.md)) creates its own tables in the `ingot` schema
at startup (`Runner.Migrate`, run after the goose migrations), two per queue. `<q>` is the queue's
name with `-` as `_`: `queue_multipart_upload`, `queue_multipart_upload_shard`, `queue_bucket`,
`queue_space_upload`, `queue_space_shard` and `queue_shard`. `ingot.taskrunner_versions (queue text
PRIMARY KEY, version integer NOT NULL)` records how many of the runner's schema steps each
queue's tables have had. Both tables churn, so they are stored with `fillfactor = 80` and an
autovacuum that runs once 1% of rows are dead.

```sql
CREATE TABLE ingot.<q>_tasks (
    seq           bigint GENERATED ALWAYS AS IDENTITY UNIQUE, -- submission order
    id            uuid PRIMARY KEY,
    subject       text COLLATE "C" NOT NULL,               -- byte order, for prefix matches
    action        text NOT NULL,
    created       timestamptz NOT NULL DEFAULT clock_timestamp(),
    not_before    timestamptz,                             -- not run before this
    expires       timestamptz,                             -- not started after this: 'expired'
    args          bytea,
    sync          boolean NOT NULL,                        -- run inline by its caller
    state         text NOT NULL DEFAULT 'pending'
        CHECK (state IN ('pending','succeeded','failed','expired','cancelled','resubmitted')),
    result        bytea,
    error         text,
    finished      timestamptz,                             -- drives the retention purge
    waiting_until timestamptz,                             -- a sync caller's claim; workers keep off until it lapses
    started       timestamptz,                             -- set while running: no cancel or replace
    replaceable   boolean NOT NULL DEFAULT false,
    attempts      integer NOT NULL DEFAULT 0,
    retry_at      timestamptz,                             -- a retry that holds its subject
    node          text                                     -- when set, the only instance that may run it
);
CREATE INDEX <q>_tasks_pending ON ingot.<q>_tasks (subject, seq) WHERE state = 'pending';
CREATE INDEX <q>_tasks_due ON ingot.<q>_tasks (not_before) WHERE state = 'pending';
CREATE UNIQUE INDEX <q>_tasks_replaceable ON ingot.<q>_tasks (subject, action)
    WHERE state = 'pending' AND replaceable AND started IS NULL;
CREATE INDEX <q>_tasks_failed ON ingot.<q>_tasks (subject, seq) WHERE state = 'failed';
CREATE INDEX <q>_tasks_finished ON ingot.<q>_tasks (finished) WHERE state <> 'pending';

-- One row per subject a task tree holds.
CREATE TABLE ingot.<q>_leases (
    subject      text PRIMARY KEY,
    owner        uuid NOT NULL,                            -- a token minted for this hold
    expires      timestamptz NOT NULL,                     -- renewed while held, and at commit
    tree_created timestamptz NOT NULL,                     -- the holding tree's age: its root task's
    tree_id      uuid NOT NULL                             -- creation, then ID (deadlock avoidance)
);
```

---

## 12. Implementation status & postponed items

The body of this document is the **north-star target**. This section records what is **built today**
versus what is deliberately **deferred**.

### What is implemented

The storage / delete / retrieval core is built and tested:

- **Object-aligned blobs + manifest** ([§4](#4-the-catalog-layer)–[§5](#5-the-data-layer)) — `Body.Blobs` (`[digest, offset]` entries, inline then in extent blocks), coarse split at
  `max_blob_size`, the local **cache** (`blockstore.BlobCache`) + `upload_intents`, stored S3 `etag`.
- **Synchronous durability write path** ([§7.1](#71-write-single-shot-putobject)) — ingest in the request, streaming each blob to its provider, then a
  `queue-bucket.commit` on the bucket's subject (manifest + MST splice + one fsynced append + guarded root advance); the reference-index claims and
  drops are written in the root advance's transaction, so a commit failure writes none of them.
- **Single-plane catalog log** — `logstore` journals only the catalog (manifests + MST nodes) as
  CAR segments, shipped by `queue-bucket.ship`. `forge_root_cid` advances only when the catalog ships, and
  only `WHERE root_cid` still matches the op-root (the orphan-root guard from [§9](#9-the-system-contract-piri--sprue--indexer)).
- **Dedup + reference-counted delete** ([§5](#5-the-data-layer)–[§6](#6-the-forgechain-layer)) — `blob_refs`, overwrite-in-place, `DeleteObject`,
  `remove(digest)` at zero references, `gc_candidates` (write-only).
- **S3 correctness** ([§3](#3-the-s3-layer)) — conditional requests (`If-Match`/`If-None-Match`/`If-(Un)Modified-Since`,
  re-checked at commit), additional checksums (`x-amz-checksum-*` validate + echo, with a
  server-computed full-object `CRC64NVME` default when the client names none — S3's
  default-checksum-on-store), `DeleteObjects`,
  metadata-only `CopyObject`, multipart (`Create`/`UploadPart`/`Complete`/`Abort` with the
  one change per upload at a time and the `-N` ETag), zero-byte objects. Ranged reads return `206`/`Content-Range`
  on **both** `GetObject` and `HeadObject` (`416` on an unsatisfiable range); the system headers
  carried through PUT and replayed on GET/HEAD include `Content-Encoding`/`Disposition`/`Language`,
  `Cache-Control`, and the `Expires` caching header. GET/HEAD also accept `?partNumber=N`: a completed
  multipart object records each part's byte length on the manifest (`Body.PartSizes`), so part `N`
  resolves to its byte span (`206` + `Content-Range` + `x-amz-mp-parts-count`); a single-PUT object
  exposes the whole body as part 1 (no parts-count), and `N` past the part count is `416`.

### Deferred by deliberate scope decision

These are intentional simplifications of the target topology, not bugs:

- **Deployed next to Piri.** The same-rack topology of [§10](#10-deployment-topology--the-digest-before-upload-cost) is assumed; every body blob is
  allocated by size and streamed, with no digest-before-upload mode.
- **No Ingot-side aggregation.** Ingot ships each body blob to Piri as-is; `min_aggregate_size`,
  Regime-A/B compaction, and subroots ([§6](#6-the-forgechain-layer)) are Piri-side concerns. From Ingot's side a delete is
  just `remove(digest)`; Piri decides the on-chain regime. `max_blob_size` is the only size knob Ingot
  carries.
- **Local location + inclusion tables instead of the indexer (R0/R1 appliance reduction).** Body-blob
  and shipped-shard locations are recorded in a local Postgres `blob_locations` table, and each
  shipped catalog shard's inner-block byte ranges in `shard_inclusions`, behind a `Locator` seam,
  rather than read back through the indexing-service ([§5](#5-the-data-layer), [§8](#8-retrieval-addressing-when-bodies-need-a-sharded-dag-index)). The two tables mirror the
  indexing-service contract (location commitments + inclusions), so the indexer-backed `Locator`
  remains an `indexer-ready` swap-in.

### Object lifecycle (not implemented)

The `Expires` HTTP header *is* implemented — it is a passthrough caching header (RFC 7234) stored on
the manifest and replayed on GET/HEAD, not a lifecycle control. True S3 **Lifecycle** management
(`PutBucketLifecycleConfiguration` expiration/transition rules that actually delete or tier objects
after N days, surfaced via the `x-amz-expiration` response header) is a separate, unimplemented
feature. It would be its own subsystem — a per-bucket rule store plus scheduled expirations driving
the reference index — and is out of scope for this iteration.

### Forge-network paths (validated live in smelt)

The forge-network paths below are exercised against the real stack by the smelt-based `itest/`
harness (`make itest`); unit tests cover libraries and pure logic only:

- **`remove(digest)` and `abort(digest)` are live.** `RemoveBlob` invokes `/blob/remove` on
  sprue, which forwards `/blob/release` to the storage nodes ([§9](#9-the-system-contract-piri--sprue--indexer)); delete finality means claim-release-now,
  bytes-at-root-death. `AbortBlob` retires parked part-blobs via `/blob/abort` — sprue translates
  it into `/blob/reject` on the node (provider recovered from the `cause` receipt chain);
  the provider's expiry of an allocation never concluded is the backstop when an abort never arrives.
- **The local-table `Locator` read tier is wired and validated.** Body blobs re-resolve after
  local-copy loss from `blob_locations` + `/content/retrieve` (`TestForgeReadAfterEviction`), and
  retention-retired catalog blocks resolve via `shard_inclusions` (#44) — the read paths of
  [§7.4](#74-read-getobject) / [§8](#8-retrieval-addressing-when-bodies-need-a-sharded-dag-index).
  **Local blob storage is one cache bounded by a byte budget.** A write tees each object blob
  into a temporary file in the cache (`<data_dir>/cache`) as it streams to the provider, and
  adopts it under its digest once the provider holds it, before the PUT answers. A cached copy
  stays for `cache_ttl` after it was cached or last read: a `queue-shard.cache` task schedules a
  `queue-shard.evict` for when the time runs out, and a read with less than half left schedules a
  later one in its place. With `local_blob_max_bytes` set
  (`SweepLocalBlobs`), every 30s the sweeper also evicts cached copies, the least recently
  renewed first, down to 90% of the budget; hourly it deletes unfinished `.tmp-*` writes older
  than `local_blob_orphan_age` (default 24 h). The budget is off by default. A release frees a deleted object's cached copies, and a multipart part
  keeps none. Local blob storage reports its usage, budget, stalled uploads, removals by reason
  and reads by tier as OpenTelemetry metrics (`ingot.local_blobs.*`). With `cache_writes: false`,
  a write keeps no copy, giving up the read-after-write copy ([§5](#5-the-data-layer)): safe while reads
  resolve through the local location table (`LocalLocator`); with an indexer-backed locator, §5's
  race on a digest not yet published would return.
- **Multipart parts park at UploadPart and are accepted during the upload.** (Built: `parkBlobs`
  over the `blob_parks` table, and the `queue-multipart-upload.accept` and
  `queue-space-shard.accept` tasks in `queue/multipartqueue/accept.go` and `registry/accept.go`.) A part
  holds no local bytes: its blobs stream to their providers, and each blob's accept concludes it
  from its park row. Complete runs the upload's accept for the parts it names and waits for their
  blobs' accepts, and answers accepts that do not finish within 30 s with a 409 that the AWS CLI
  treats as final. Abort and the
  auto-abort unwind parked blobs with `/blob/abort` and accepted ones with `/blob/remove`
  ([§7.2](#72-multipart)–[7.3](#73-one-change-per-upload-the-abortcomplete-race)).
- **Crash recovery is not built.** A write that dies after its `queue-space-shard.add` tasks commit
  leaves pending references, which expire after 24 h and release the blobs; one that dies inside an
  add, after the conclude and before the add's commit, leaves an accepted blob with no reference.
  One that dies before its add commits leaves a parked allocation with no reference, for the
  provider to expire ([§7.5](#75-concurrency-durability-and-failure-modes)). A reconciliation of
  `upload_intents` against references (abort a parked blob nothing references, remove an accepted
  one) is a later phase.
- **Indexer retraction on delete** is unimplemented (no-op). `ListParts` and
  `ListMultipartUploads` are implemented (paginated, prefix/delimiter/marker semantics;
  in-flight sessions only).
- **Multipart hygiene.** Abort, part re-upload and Complete (for parts omitted from its list) queue
  a `queue-space-shard.release` task, due at once, for each now-unreferenced part blob (guarded
  against content-addressed sharing with other sessions and committed objects), and wait up to
  10 s for the runner's workers to run those releases before answering. The release shreds the blob's key, unwinds it
  on the network as its state requires, then removes its intent; the task runner
  retries a release that fails, with no attempt limit, backing off from 1 s to 5 min, and the retry
  holds the blob's subject, so a write's `queue-space-shard.add` of the same blob waits behind it. Each
  upload's create schedules its `queue-multipart-upload.abort` one `multipart_session_ttl` out
  (default 7d), which aborts it if it is still open. A successful Complete retains its session in
  state `completed` so a duplicate Complete is idempotent per S3, and schedules its
  `queue-multipart-upload.reap` the same TTL out. `DeleteBucket` closes the bucket, aborts its open
  uploads and reaps its completed ones before the space delete (upstream's conformance teardown
  never aborts them); `s3:DeleteBucket` delegates `blob.Abort` and
  `blob.Remove`, so the abort and every other release leg signs with the request's own proofs; each
  release task carries the proof chains captured from the request that queued it. `DeleteBucket`
  also brings the space's pending releases forward and waits for the workers to run them, lending
  its own authority for the space meanwhile, which a release reads before what it captured, and
  fails for the client to retry while one still waits. The network-side `/blob/abort` unwind remains a parking-flow concern (above).

### Reference index and root commit

Reference-index mutations (`blob_refs`) and the catalog/root commit are one transaction: the new
version's claims, the discarded versions' claim drops, and the `queue-space-shard.release` tasks
those drops queue (`queue-space-stripe.release` for the stripes of a striped body) are written
by the same Postgres transaction as the guarded root advance, the
`queue-bucket.commit` task's own (`registry.Postgres.RootCommitWrites`). A
commit that fails writes none of them, and no crash can leave a published version unclaimed or a
discarded one claimed. Each claim of a PutObject or CopyObject takes over the write's pending
reference to its blob (`blob_pending_refs`) and cancels the reference's `queue-space-shard.expire`
in the same transaction; a reference that has expired fails that change with
`registry.ErrReferenceExpired` (SlowDown to the client), and the change writes nothing.
Complete's claims take no reference over: the session's parts reference its blobs until its
teardown.
