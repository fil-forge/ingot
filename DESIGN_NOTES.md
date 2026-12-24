# ingot: how it works

ingot is an **S3 gateway over the [Forge](https://github.com/fil-forge)
network**. It presents each S3 bucket as a per-bucket Merkle Search Tree
(MST), stores object bodies on Forge storage nodes as content-addressed
blobs, journals the catalog (MST nodes and manifests) to a local per-bucket
log, and serves reads back through local tiers with the network as the last
resort.

This is the architecture as it operates today. The target design and its
rationale live in [`docs/architecture.md`](./docs/architecture.md); the
as-built diagram set is [`docs/diagrams.md`](./docs/diagrams.md); subsystem
detail lives in package READMEs (notably
[`logstore/README.md`](./logstore/README.md)); how to work in the repo lives
in [`CLAUDE.md`](./CLAUDE.md).

## Running it

- **Library.** A host imports the fx `Module(cfg)` (or `ServerModule` plus
  the non-fx `New(ctx, ServerConfig, ServerDeps)`) and supplies a logger, a
  Postgres pool, and the **agent** identity (libforge `identity.Identity`); config names
  the sprue endpoint (`upload_service_url`/`_did`) and the hilt endpoint
  (`auth_service_url`/`_did`, with the `auth_service_proofs` delegation
  chains hilt issues to this agent).
- **Daemon.** `ingot serve` builds the same wiring from a config file
  (cobra/viper/fx): Postgres, the sprue edge client, and hilt are all
  required. The CLI is `serve`, `whoami`, `version` and `blake3`. Docker-native;
  ships as a smelt system.

There is no standalone or in-memory mode: the deployment under test is
always the real gateway. Tenancy is owned by **hilt**: an operator
provisions tenants and access keys through hilt's tenant API, hilt mints
each bucket's space and issues the S3 credentials, and ingot never
self-provisions.

## Write path

A PUT splits the body into blobs of at most `max_blob_size` as it arrives
(the BLAKE3 tree and md5 in the same pass) and streams each blob to the
network before anything commits: `/blob/add` against sprue by size, an HTTP
PUT of the bytes to the allocated piri as they arrive, with the sha256
digest computed on the way (or, for a body stored as received that is one
blob, read from the request's own SHA-256 pass: the signed-payload check or
a SHA256 checksum, which then share that one pass too;
`s3frontend/sha256once.go`), then a `queue-space-shard.add` per blob, which
concludes the receipt, records the `/blob/accept` location commitment, and
takes the write's pending reference to the blob (see "References" under
Bucket encryption). The upload service must be able to add a blob by
digest code (the hash function, before the digest is known); a request
fails otherwise. A failed PUT fails the request, and its allocation is
aborted, so the client retries. Only then does the commit run, as a
`queue-bucket.commit` in the request, in its turn on the bucket's subject.
Batching commits is a setting, `batch_commits`, off by default. With it on,
a commit that finds its bucket busy runs as a
`queue-bucket.commit-batch` task on the bucket's subject (its space DID),
which the request queues and waits for, placed on the instance that holds
the bucket's catalog log, so one change to a bucket runs at a time. A worker
lands the bucket's queued commits together, up to 64 in one transaction, each
with its own result and applied in the order queued; a Complete's commit
runs alone, as a `queue-bucket.commit` sync child of its task, and so does a
commit that stages many catalog blocks, in its request: one of several
changes (a DeleteObjects), or a put of a body of more than 512 blobs. So does a
commit that finds no other request committing to its bucket, which has
nothing to share a transaction with. A commit is:
allocate the version seq,
write the manifest, splice the MST, fsync one `AppendBatch` of the new
catalog blocks, and advance the bucket root in Postgres, guarded on the root
the commit started from, with the reference index (`blob_refs`) written in
the task's own transaction: the version's claims land and take over the
write's pending references, superseded versions' claims drop, and a blob
whose claim count reaches zero gets a `queue-space-shard.release` task,
queued in the same transaction and due after the release grace. The full
trace is the
[PutObject diagram](./docs/diagrams.md#putobject-stream-and-upload-in-the-request-commit-on-the-bucket-queue).

**In a region that codes** (the scheme setting, `stripe_k` and `stripe_m`)
a PutObject or CopyObject body, and each part of a multipart upload, is
stored as erasure coding stripes (`s3frontend/stripe.go`), and none of its
bytes go through `/blob/add`. The
split's pieces are stripe chunks of at most `stripe_k` blobs less a cell
each, so that every piece fits a blob. A chunk is sealed as a blob is, into
its envelope or as received, and `/stripe/add` allocates a slot on a node
for each piece: a chunk of 5 MiB or more is coded with Reed-Solomon as it
arrives, in cells of at most `stripe_cell_cap` (1 MiB by default), and a smaller one goes whole to each of three slots. Each piece is
hashed on its way to its node, the digests give the stripe's record, and the
link of that record is S. The chunk's encryption parameters are keyed by
the multihash of S, and its `queue-space-stripe.add` concludes the pieces'
puts (see "References"). A `/stripe/add` refused because no node can take a
piece now, and a stripe the upload service does not accept, answer SlowDown,
so the client sends the body again. One refused because the space's routing
policy cannot place it (`NoRoutingPolicy`, `InsufficientFailureDomains`) is
a setup error: the write fails as an internal error and the log says so.
The commit writes each stripe's record as a catalog block, whose CID is S,
beside the manifest, whose body lists the stripes (`Body.Stripes`).
GetObject, UploadPartCopy and a CopyObject that reads its source read a
body of stripes with each stripe's record read from the catalog under S
(`storedBodyOpener`); a Complete reads a part it has to hash again with the
records the part carries. A CopyObject that pins a source of stripes lists
the same stripes, with their records, and its reference to each counts
while a piece of the stripe is located.

A coded stripe is read from its data pieces, opened in parallel
(`s3frontend/stripe_read.go`). The read tier tries each of a piece's
locations once, carrying on from the byte reached, and skips nodes the
request saw fail (see "the read tier" below). When it gives up on a piece
(`blockstore.ErrNoLocationAnswered`: every location failed by not
answering (a proxy's 5xx with no UCAN container counts), stalling, or
answering `NotAllocated` or `InternalServerError`;
or the piece has no location) the rest of the stripe is read from k of the
pieces left, data before parity, and decoded, without asking the failed
piece again. Any other error fails the read with that error: it would be
the same at every piece. Fewer than k left ends the read: GetObject opens
the first stripe of the range before it answers, so that case answers 503
ServiceUnavailable with no body, and later in the body it ends the
response short. CopyObject, UploadPartCopy and a Complete that reads a
part back answer 503 too. A stripe of copies is read through the read tier
alone, which moves from one copy to the next. Each read of a stripe is
counted by outcome (`ingot.stripes.reads`), and each piece or copy that
failed it by reason and node (`ingot.stripes.piece_failures`).

A piece that sends wrong bytes is found by the chunk that fails
authentication (`s3frontend/stripe_check.go`). In a coded stripe the chunk
is decrypted again with each piece left out in turn; the piece whose
leaving out makes it decrypt is read around for the rest of the body. Only
a failed tag counts against a candidate: a piece the read tier gives up on
is read around as any failed piece is, and any other error ends the search
and fails the read with that error. When no single piece explains the
chunk (two wrong pieces, or a stripe stored wrong) the read fails with the
tag error, as a blob that sends wrong bytes does, and the stripe is logged
at error as needing repair. Whole pieces are never hashed on the read path:
that is repair's job. In a stripe of copies the copy that was being read
is the wrong one, and the read goes on from another copy. In either scheme
the node that sent the wrong bytes is excluded for the rest of the request
(`blockstore.NodeMemory.Exclude`), and counted with reason `wrong_bytes`.
Ranges of pieces have no check of their own, so a body stored as received
that sends wrong bytes is served as sent.

A commit's arguments are declarative: the bucket and an ordered list of key
changes (Put, Delete, SetAttributes), plus the authority the tasks it spawns
need (the release proofs). A Put covers PutObject, CopyObject, CompleteMultipartUpload and
delete markers; a Delete removes a version, or the current one, which the
commit turns into a marker or a removal of the key from the bucket's
versioning state; SetAttributes sets retention, legal hold and tags. A
within-bucket CopyObject reads its source and takes its references in the
request, so the commit sees an ordinary Put. The changes apply in order to
one `bucketop.Tx`, each advancing a working root. A change that fails on
its own terms (a precondition, a missing version, a version under lock, an
expired reference, a superseded reservation) fails only itself: the Tx
returns to its mark and the rest still apply. `DeleteObjects` sends every
key in one commit, so up to 1,000 deletes cost one fsync and one root
advance, and a key refused in the request (AccessDenied) or by the commit
fails alone.

**Every body blob is encrypted at ingest** (the FilOne encryption design's
write side, `s3frontend/encrypt.go`), unless its bucket opted out — see
"Bucket encryption" below. Each plaintext piece SplitBody cuts
gets a fresh CEK and streams through FEE into a `COSE_Encrypt` envelope
(AES-256-GCM STREAM, 256 KiB chunks); the envelope is what the network receives
and the cache stores, under its **ciphertext** digest. The CEK is wrapped
twice. The region wrap (`regionkey.Provider`, bound to (space, digest)) goes
into the blob's `blob_encryption_params` row before any manifest can
reference the digest; every read uses it. The tenant wrap is the envelope's
single COSE recipient, to the wrap key Hilt publishes in the tenant's
did:plc document at the `#wrap` verification method. The key's multicodec
picks the recipient: an X25519 key (`x25519-pub`) gets ECDH-ES+A256KW, with
the key's Multikey string as kid; the hybrid post-quantum key (HPKE
MLKEM1024-P384, private-use multicodec 0x300000) gets go-fee's HPKE
recipient, with kid the base58btc sha2-256 multihash of KEM ID 0x0051 and
the key bytes. The envelope never carries both: an X25519 recipient beside
the hybrid one would wrap the same CEK. With `tenantkey.require_hybrid` set,
a tenant whose key is still X25519 has its writes refused. Either way the
envelope names the exact key it was wrapped to and the tenant's private key
alone recovers the plaintext, with no region and no database involved. Each
write counts its key type in `ingot.encryption.tenant_recipients`.
The write path learns the tenant from Hilt's authorize
response (`AuthorizeOK.Tenant`, cached per access key for the local fast
path) and resolves its wrap key through `tenantkey` (PLC resolver, cached
for `tenantkey.cache_ttl`); a write that cannot obtain the recipient fails.
The split geometry, manifest spans, `Body.Size`, the BLAKE3 tree, md5 and ETag are all
plaintext values — only the digest and the stored sizes
(`upload_intents.Size`, `blob_locations.Size`) name ciphertext.
Consequences, per the RFC: content **dedup is gone** for bodies (a fresh CEK
makes every stored digest unique), a DELETE that releases a blob's last
claim also deletes its params row (crypto-shred — the ciphertext is
unreadable even where copies survive), and a **cross-space CopyObject
re-ingests** (the CEK wrap is space-bound, so the source's blobs cannot be
shared: the plaintext streams through the read path into new blobs under the
destination's space, as a PUT of those bytes would; within one space the copy
stays metadata-only). A copy source in **another tenant's bucket is refused**
`AccessDenied` before that: hilt refuses the source when it authorizes the
request, and ingot compares the tenant recorded on the two bucket rows as
well (a row whose owner predates the record matches none). Because hilt
resolves the source during authorization, ahead of the gateway's argument
validation, a copy whose source parses but names a missing or foreign bucket
(an invalid bucket name, an empty key) reports hilt's answer (`NoSuchBucket`,
`AccessDenied`) rather than `InvalidArgument`; a source hilt cannot parse
(bad percent-encoding) is authorized as a plain write and the gateway
reports the encoding error as S3 does.
Rotation: Hilt replaces `#wrap` in place and archives the
old key, so a write inside the cache TTL of a rotation still recovers.

A `200` therefore means the body is durable and accepted on the network and
the catalog mutation is fsynced locally and journaled in Postgres; the
catalog becomes durable on Forge through the background ship below.

## The catalog log

The log journals only the catalog, and it is segregated per bucket:
`logstore.Manager` holds one `Store` per bucket, so a sealed segment holds
exactly one bucket's blocks and ships to that bucket's Forge space. The
load-bearing rules ([`logstore/README.md`](./logstore/README.md) has the
full lifecycle):

- A successful `AppendBatch` (fsynced CAR plus `.ops` record) is what
  licenses the commit's guarded root advance.
- **The unshipped catalog is journaled in Postgres**: the root advance's
  transaction writes the batch's blocks to `ingot.catalog_journal` under the
  segment `AppendBatch` reported, and shipping that segment deletes them, as
  do `DeleteBucket` emptying the bucket's root and the bucket row's deletion.
  A copy of Postgres (a standby, a restore) therefore holds every block its
  roots need that this host's disk alone would otherwise hold. Recovery
  rebuilds a segment whose file is gone from its journaled blocks, so Ingot
  can start from a recovered Postgres alone (`logstore/README.md`, crash
  recovery).
- **`forge_root_cid` advances only when a segment ships, and only guarded**:
  the update lands in the same transaction as the shipped stamp, and only
  where `buckets.root_cid` still equals the op-root.
- **Shipping is a task**: the log seals on its own trigger (size, block count or age) and
  reports when it has sealed segments to ship (after a seal, where one
  report can cover several, and at open for any left unshipped), which
  queues a `queue-bucket.ship` on the bucket's subject. The ship sends the
  bucket's unshipped sealed segments oldest first, stops at the first
  failure and fails the task, which retries with no attempt limit (1 s
  doubling to 5 minutes). Each segment's shipped stamp commits at a
  checkpoint of the task before the next segment ships, so a ship that
  stops part way leaves every segment it sent recorded. A ship and the
  bucket's commits share the subject, so no commit journals blocks under a
  segment while that segment ships.
- **The catalog is location-free**: manifests and MST nodes reference
  content by CID only; byte location resolves at read time through the
  locator, never embedded in the DAG.

## Shipping: the edge-client flow

`uploader.Forge` ships every blob the same way, whether an object-body blob
at PUT time or a sealed catalog CAR from a `queue-bucket.ship`:

1. `/blob/add` against **sprue** (which allocates against a piri).
2. HTTP **PUT** the bytes to the allocated piri (skipped on dedup).
3. `/ucan/conclude` a synthesized `/http/put` receipt: piri has no conclude
   handler, sprue does, and this is the step that triggers `/blob/accept`.
4. Poll the `/blob/accept` receipt for the `/assert/location` commitment.
5. For catalog CARs only: build a 1-shard sharded-dag-index, `/blob/add` it,
   then `/index/add` it (best-effort; sprue republishes to the
   indexing-service). The shard's location and every inner block's byte
   range are recorded locally (`blob_locations` and `shard_inclusions`)
   before the segment is marked shipped.

In a region that codes, a catalog CAR and its index blob are each stored as
one stripe of three copies (`uploader.CatalogCopies`, whatever their size)
in place of steps 1 to 4: one `/stripe/add` with the copies scheme, the
whole blob PUT to each slot (the three PUTs run concurrently), one
`/ucan/conclude` of all three puts, and a
`/stripe/accept` receipt whose S must be the link of the copies record of
the blob's digest and size (`forgeclient.StoreCopies`). The ship's authority
is then a `/stripe/add` chain, not a `/blob/add` one. Each copy holds the
whole blob under its own digest, so the lookup from a catalog block to a
byte range inside a segment works unchanged and reading a segment needs no
stripe record. The CAR's copies are recorded in one statement as the pieces
of its stripe (`registry.Postgres.PutStripePieces`), in place of step 5's
blob location: the locator finds a segment with no blob location through
its piece rows, so a read of the segment or of a block in it can be served
by any copy. DeleteBucket deletes a catalog stripe's piece rows once it has
removed the stripe. `/index/add` follows as before.

Before each ship attempt sends anything, the two stripes are written on the
segment's row (`car_stripe` and `index_stripe`, the multihash of each S):
the ship asks the uploader for them (`uploader.CatalogStriper`, which
`Forge` answers from the shard alone) and stores them with
`MarkSegmentStripes`, and a failure of either fails the attempt. An
uploader that stores blobs names none, and the columns stay NULL.
DeleteBucket follows the row and sends one remove for each blob:
`/stripe/remove` of the stripe the row names, or `/blob/remove` of the
blob's digest when it names none. It does not read the region's setting,
so a region that stops coding, or changes `CatalogCopies`, removes the
stripes its rows name, and a ship interrupted after its
`/stripe/add` leaves nothing the row does not name: an unshipped segment's
index stripe is removed too. Either remove succeeds when the space holds
nothing. Two cases stay out of reach. A segment whose first ship attempt
stored a blob and whose retry stores a stripe, or the reverse, has one row
for two stored copies: the row names the stripe, and the blob stays in the
space. And an interrupted ship of an index stored as a plain blob cannot be
named: its digest is written only when the segment is marked shipped.

Multipart parts stop after step 2 (**parked**: durable, unaccepted) and
each blob's `queue-space-shard.accept`, queued by the upload's
`queue-multipart-upload.accept`, runs steps 3 and 4 in the background
while the client is still uploading; an abort unwinds a
parked blob with `/blob/abort` and an accepted one with `/blob/remove`. A
part keeps no local copy: the accept concludes each blob from its park row
and never reads its bytes. A part
copied from an existing object (`UploadPartCopy`) is ingested the same way:
the source's plaintext range streams through the decrypting read path into
new parked blobs, so the source may be in any bucket of the tenant and
nothing is shared with it.

Each part also records its BLAKE3 tree (`blake3tree`): the aligned
subtrees and blocks of its whole chunks, hashed at the object offset
`UploadPart` assumes from the parts recorded so far (exact once every lower
part exists, else assumed uniform), plus the raw bytes either side of those
chunks (under 1 KiB each, empty for the MiB-sized parts every mainstream
client sends). Complete checks each assumed offset against the part's true
one, re-hashes only the parts whose assumption was wrong (the final part always,
the others within `multipart_rehash_budget`, one maximum part by default;
past it Complete is refused with InvalidPartLayout and the upload stays open), hashes the chunk straddling each part boundary
from the raw bytes, merges the parts' subtrees into the object's digest,
builds its block list from their blocks, and checks the blocks against the
digest. A single-part object takes its digest from part 1's own root. The
object's `x-cid` and block list are therefore the same as a single PUT's
would be. The tree material lives in its own table (`multipart_part_trees`),
read only by Complete and deleted once the object commits; every other part
listing leaves it on disk.

**In a region that codes** a part is stored as stripes by the rule a
PutObject body is: coded from 5 MiB, three copies under it. `UploadPart`
parks each stripe through a `queue-space-stripe.add` that parks
(`spacestripequeue.Queue.Park`), which concludes nothing, and records the part
`parked`, with the encoded record of each stripe
(`multipart_parts.stripe_records`). The part is accepted as a part of blobs
is: the upload's accept queues a `queue-space-stripe.accept` for each of its
stripes, which concludes the stripe's pieces and marks `accepted` the parts
the stripe completes, and Complete waits for the accepts of the parts it
names. A stripe the upload service does not accept leaves its part `parked`
with no park behind it: Complete answers InvalidPart, and the client uploads
the part again. Complete passes the records to the commit, which writes each
as a catalog block and lists the stripes in the manifest. When Complete has
to hash a part again it reads the part's stripes from their data pieces, by
the same records, after their accepts have located the pieces (see
"References"). A replaced part, a part the Complete leaves out, an abort and
the auto-abort release a part's stripes as they release its blobs, each on
`queue-space-stripe`: the part row says which kind it names
(`stripe_records`), and a stripe's release sends `/stripe/remove` and
deletes the parameters under S. `UploadPartCopy` stores the bytes it copies
as stripes too. An upload whose parts are stored both ways, which a region
that began or stopped coding while the upload was open leaves, cannot make
one object: Complete answers InvalidPart, and the client aborts the upload
and sends it again.

The part rows are the acceptance queue. `UploadPart` parks every blob of
the part through its `queue-space-shard.add`, then records the part as
`parked`, with each blob's plaintext length. The same transaction queues the
upload's `queue-multipart-upload.accept` (`queue/multipartqueue/accept.go`,
`registry/accept.go`) as a replacement due now, so an upload has at most one
accept pending. That accept runs on the upload's own subject, in turn with
its other changes, and does nothing unless the session is `open`. It makes no network calls: it lists the upload's parked parts and
queues, with its commit, a `queue-space-shard.accept` for each of their
blobs that has none pending (`spaceshardqueue.AcceptSpecs`), or a
`queue-space-stripe.accept` for each stripe of a part stored as stripes, and
marks a part with no blobs accepted. A pending accept is left to do the work: one that has
failed and waits to retry is not replaced by a new submission, so queueing
another beside it on every part and every Complete would multiply the
concludes sent to an upload service that is already failing.

A blob's accept runs under the blob's own subject (`spacequeuelib.Subject`:
the space and the digest), the one the blob's releases and a write's adds
run under, so a blob's conclude never overlaps its release or a reference
being taken. It is a replacement due now, so a blob has at most one accept
pending however many parts or uploads name it. A blob already located (a
dedup) needs nothing concluded. A parked blob is concluded on its own in one
`/ucan/conclude`, whose response carries the blob's `/blob/accept` receipt
and location commitment; step 4's polling remains the fallback. The
conclude has a 2-minute timeout (`acceptConcludeTimeout`), since the Forge
client sets no timeout of its own. A parked blob nothing in the space
references any more, as a dropped part's is, is left for its release, which
aborts the allocation. So is a blob with neither a park nor a location: it
has been released.

The blob's accept writes commit with the task, as SQL statements whose
`WHERE` clauses apply each one only while the rows it depends on stand
(`registry.ConcludedBlob`, `LocatedBlob`, `AcceptedParts`). A concluded
blob's park row is swapped for its location row only while the park the
conclude started from stands, matched by its `/blob/add` task. Its upload
intent is marked `accepted`, and a `published` intent stays `published`. A
blob found already located has any park left beside the location dropped,
only while that location stands. A parked part lists the blobs still to be
accepted (`multipart_parts.unaccepted`, every blob it names when it is
written). While the blob is located, its accept takes it off the list of
every parked part of an open session in the space that names it, and marks
`accepted` each part it leaves with none. That costs each accept one update
of each such part's row, not a check of every blob the part names. A part's
other blobs are accepted under other subjects, and their updates take turns
on the row, so the last sees the others' removals. A part written since it
was listed still lists all its blobs, each with an accept of its own to come,
and a part replaced or dropped meanwhile is not there to mark. A park of
the same bytes recorded since by another write names another allocation,
and stays for its own conclude. A failed conclude fails the blob's accept,
and nothing it wrote is recorded; the retry concludes again, which the
upload service treats as a repeat. A blob's accept retries with no attempt
limit, from 5 s, doubling, up to 5 minutes (`acceptRetry`), as does the
upload's accept that queues it: once the client has sent its last part
nothing else queues an accept again, and a provider expires an allocation
that is not accepted within a day. The retries end when the conclude
succeeds, or when the blob's park or its references go, as an abort takes
them. They also end when the provider answers that it no longer holds the
allocation (`AllocationExpired` or `AllocationNotFound` on the
`/blob/accept` receipt, `uploader.ErrAllocationGone`): the accept drops the
park and fails for good, leaving its parts parked with no park behind them.
Complete answers InvalidPart for such a part, and the part uploaded again
parks a new allocation. `ingot.multipart.parked_age` (read from
the part rows when it is collected), `ingot.multipart.accept_passes` (blob
and stripe concludes, by outcome) and `ingot.multipart.complete_deferred` report the
queue's health; the README lists them.

Complete queues the accept of each blob of the parts it names that are still
parked and have no accept pending, then brings those blobs' pending accepts forward from any retry's
backoff and waits for each of those accepts to be over, within the accept
wait (30 s, `multipartqueue.DefaultAcceptWait`). An accept that fails and
waits to retry is not over, so Complete waits through its retries, unless a
second accept of the same blob, queued beside it, succeeds first. Past the
budget it answers OperationAborted. A named part still parked after the wait
has a blob whose accept failed for good, and Complete fails for the client
to retry; a part whose blob has gone answers InvalidPart. A part stored as
stripes is waited for the same way, on `queue-space-stripe`: one whose
stripe is still parked fails for the client to retry, and one whose stripe
has no park left answers InvalidPart.

An abort, an auto-abort or a part re-upload queues a release of a blob the
upload's accept may be concluding. The release runs under the blob's
subject, so it runs before the conclude, and the accept finds the park gone
and records nothing, or after it, and removes the accepted blob. The release
deletes the park and location rows together in its commit, so a location is
never written for a blob a release has taken. Ingot treats a `/blob/remove`
receipt as final. If the upload service registers an accepted blob only
after a remove that arrived earlier, as it may when a conclude Ingot gave up
on is still running there, that window is the upload service's to fix, and
Ingot does not guard it. Two uploads in one space holding the same bytes
share a park, and its one accept concludes it once and marks both uploads'
parts.

Every change to a multipart upload runs as a task on
`queue-multipart-upload` (`queue/multipartqueue`), with the upload
ID as its subject, so one change to an upload runs at a time: a part never
lands beside a Complete or an Abort, and a Complete and an Abort never
overlap. The queue is first in the runner's order. CreateMultipartUpload
runs `queue-multipart-upload.create`, which runs `queue-bucket.admit-upload`
as a sync child (it refuses a bucket a DeleteBucket has closed), writes the
session row, and schedules `queue-multipart-upload.abort`, the auto-abort,
one session TTL out (`multipart_session_ttl`, 7 days by default, negative
for never). UploadPart streams the part's blobs and takes their references
in the request, then runs `queue-multipart-upload.add-part`, which records
the part row. One that waits more than 30 s behind the upload's other
changes answers SlowDown, and one for an upload that is not open answers
NoSuchUpload.

`CompleteMultipartUpload` runs `queue-multipart-upload.complete`. It waits
up to 10 s (`multipartqueue.DefaultCompleteWait`) for the upload's other changes, another
Complete included, and past that answers OperationAborted. An upload
already completed replays the result recorded on its session, the same
ETag and version id. Otherwise Complete validates the parts, checks the
re-hash budget, reserves and reports the version id, and queues the accept of
each blob of the parts it lists that are still parked, so a part it drops
cannot fail it. It queues them outside its own commit, and waits for them, so
their writes commit before Complete reads the parts again and assembles the
object's tree, which reads the accepted blobs back through their locations.
If they do not finish within 30 s (the accept wait), Complete answers
OperationAborted, a 409, and the upload stays open. The AWS CLI and other botocore-based
clients treat that 409 as final and abort the upload, so the 30 s budget is
the margin before a client sees a failed upload. An accept that fails fails
Complete with its error. After the accept, every listed part must be
`accepted` with the blobs the request validated. A part with a blob that
has gone from its provider is not the part the client named: nothing
keeps a part's bytes to upload them again, so Complete answers `InvalidPart`
and the client uploads the part again. Every part blob streams to its
provider as the part arrives, and an UploadPart whose blob does not stream
fails. Complete lays out the object's byte ranges from the part rows' blob
lengths and runs `queue-bucket.commit` as a sync child, which claims every
blob in the root advance's transaction, a few statements however many
blobs there are (`registry.Postgres.RootCommitWrites`). The same
transaction moves the session from open to completed (a guard), deletes
the part trees, queues the releases of the unlisted parts' blobs, and
schedules `queue-multipart-upload.reap` one session TTL out. The reap
deletes the completed session and its parts and releases nothing: the
object's claims hold the listed parts' blobs.

AbortMultipartUpload runs `queue-multipart-upload.abort`, as does the
auto-abort. It acts only on an open upload: it deletes the session, whose
parts and part trees cascade, and queues the releases of its parts' blobs.
An upload completed or gone is NoSuchUpload for a client's abort and
nothing for the auto-abort. DeleteBucket aborts the bucket's open uploads
and reaps its completed ones from the request, after it has closed the
bucket.

Every session teardown (an abort or auto-abort, a superseded part, the
parts a Complete omitted) queues a `queue-space-shard.release` task, due at
once, for each blob of the session that is not still live in it, in the
same commit as the change that drops the blob's part reference. Whether
the blob is in fact free to go is decided when the release runs, never at
teardown: a release of a digest the space still references (a committed
object's claim, a write's pending reference, a part of an in-flight session)
does nothing. Deciding at
teardown would race another teardown sharing the blob. A committed blob is
recognisable for good: its first reference claim marks its upload intent
`published` in the same transaction, so an abort leaves such blobs to the
object path's own releases whatever has become of the object. A blob with
no intent at all is one a release already took, intent and all: an abort
that still holds its part rows leaves it alone rather than queueing it again, since the second release
would find neither rows nor intent and ask the network to remove a blob that
may never have reached it.
The part rows are the only index to the blobs and cascade away with the
session, so the queued tasks are what make the teardown recoverable: an
abort that fails commits nothing and runs again, and the releases it
committed are tasks the runner retries. Both retry with no attempt limit and
a backoff from 1 s doubling to 5 min. Once the session row is gone, the
teardown waits, within 10 s (`releaseNow`), for the runner's workers to run
those releases, so an Abort has released its parked blobs on their
providers before it answers; whatever is left runs later. Each release carries its
own authority: the `/blob/remove` and `/blob/abort` proof chains captured
from the request that queued it, since it runs after that request has gone. The release reads the blob's
state from its rows rather than its intent. A location row means accepted
and the space's claim is removed; a park row alone means parked and the
allocation is aborted, or removed instead when the provider refuses the
abort because the blob was accepted after all (a conclude ran and ingot
never learned of it). A blob with neither row may still be on the network:
a conclude can be accepted and then fail to record its location. It gets a
network remove, which the upload service treats as success for a blob it
never registered. The crypto-shred goes first and the network step next.
After the network step nothing can fail but the commit: the location, park
and upload intent rows are deleted by writes committed with the task's
outcome, so a retry sees the same state. The release queues a
`queue-shard.evict` task for the cached copy, which runs on the blob's
subject after the release commits and leaves the copy while another space
still holds an intent for the digest.
A release whose digest a part of an in-flight session still references is
stale: that session's Complete turns the part's reference into a claim, and
its teardown queues a release of its own.

## Local blob storage

Body blobs live on local disk in one directory, the **cache**
(`<data_dir>/cache`, `blockstore.BlobCache`), which holds copies of object
blobs the provider already holds. As an object's blob streams to its
provider, the write tees the same bytes into a temporary `.tmp-*` file in
the cache (`BlobCache.CreateTemp`). Once the blob's location and `accepted`
state are both recorded, the write adopts the file under its digest by
rename (`BlobCache.Adopt`) before the PUT answers, so the reads that follow
are served locally. A file that cannot be created or written costs only the
cached copy: the upload carries on, and reads go to the provider. A
multipart part keeps no local copy. With `cache_writes: false`, no write
keeps a copy, so the cache holds nothing and every read goes to the
provider. Reads try the cache, then the network.
With `cache_write_rate` set, each copy is admitted against a node-wide
token bucket of that many bytes a second, up to `cache_write_burst`, and a
blob the bucket cannot cover keeps no copy. With the rate under the cache
disk's sustained write rate and the burst under the bytes the filesystem
buffers before it delays writes, PUTs do not wait on the cache disk; the
limit does not adapt to the disk. See
[`docs/local-cache-write-bypass.md`](./docs/local-cache-write-bypass.md).

A cached copy has a time to live, `cache_ttl` (an hour), counted from when
it was cached or last read. Once a write has adopted its copy, it queues a
`queue-shard.cache` task, serialized on the digest, which dates the file and
schedules a `queue-shard.evict` for when the time runs out. A read from the
cache with less than half the time left, by this process's in-memory record
of the last renewal, runs `queue-shard.cache` again; its eviction is
submitted as a replacement, so the later one is kept. Each renewal also sets
the file's modification time, which orders the budget pass. A read on a
node that has restarted renews on its first read, since the record is lost.

The cache keeps a running byte count of its blob files, and counts writes
in progress as their bytes land. With `local_blob_max_bytes` set, a sweeper
checks the total every 30 seconds and, when it is over the budget, evicts
cached copies, oldest modification time first, until usage is at 90% of the
budget, however much of their time to live is left: a time to live does not
bound the disk, and a burst of writes can fill it before anything expires.
It reads the cache directory to order it, and evicts each through
`queue-shard.evict` run as a sync task, so the removal takes its turn with
the digest's other tasks and usage has dropped before the pass moves on; the
eviction due later finds the file gone. Writes in progress never qualify;
the budget counts them, so the pass evicts cached blobs to make room for
them. The intents keep their rows and states, because a release and
Complete read them. A read of an evicted blob misses locally and goes to the
network tier. A file the pass cannot remove is logged and skipped.
Hourly, with or without a budget, the sweeper also deletes `.tmp-*` files
older than `local_blob_orphan_age` (24 hours), left by writes that never
finished; startup deletes every leftover one. A blob file enters the cache
only once its intent is accepted, so the cache is not checked against
intents. The scan takes no lock, so writes go on meanwhile, and a pass that
runs out of time or fails waits for the next hour. The byte count is set
when the cache opens, and every adoption and removal adjusts it under the
directory's lock, so an adoption never overlaps a removal of the same
digest. The hourly scan also corrects the count when no change overlapped
it, which catches files added or removed outside ingot; otherwise those stay
miscounted until the next quiet scan or a restart.

## Read path

A GET resolves the bucket root (registry), walks the MST to the manifest
(through the per-key version tree when the key is versioned), and serves
each covering blob from the first tier that has it: local disk (the
cache), the catalog log (catalog blocks only), then the network (`blockstore.Forge`). Network
resolution uses the **local locator**: a whole-blob hit in `blob_locations`,
or an inner-block hit in `shard_inclusions` joined to its shard's location;
the retrieval is a ranged UCAN `content/retrieve` against the provider named
by the location commitment. The indexing-service query path is implemented
but unwired. The full trace is the
[GetObject diagram](./docs/diagrams.md#getobject-version-resolution-local-tiers-network-retrieval).

**The blob list** (`bucket/blobs.go`) keeps a body's first 1,024 blobs in
the manifest as `[digest, offset]` tuples and the rest in extent blocks of
1,024, catalog blocks under `"/blobextent/0"` that the manifest points to
by `[offset, CID]`. A blob ends where the next begins. A ranged GET loads
the manifest and the extents its range covers, each once: one for any range
within an extent, which spans about 256 GiB at the default blob size. The write path builds a flat list (`BlobRefs`) and the commit's Put
(`applyPut`) cuts it into extents inside the commit's transaction, so a copy, which
writes the source's blobs into another bucket's catalog, hands the commit
the list rather than the source's extent links. One manifest holds at most
8,389,632 blobs (`bucket.MaxBodyBlobs`, cbor-gen's 8,192-entry cap on the
extent list); a Complete over it is refused with `EntityTooLarge` before
it reports a version id, and the upload stays open. A PutObject or CopyObject is at most 5 GiB and accepts
its blobs before the commit, so it is kept under the limit by configuration
instead: `max_blob_size` may not be below 1 KiB (`config.MinMaxBlobSize`). The 48.8 TiB S3 maximum fits whenever `max_blob_size`
is at least 6.11 MiB. `PartSizes` and `PartChecksums` hold 10,000 entries,
S3's part limit.

**The stripe list** (`bucket/stripes.go`) is the same list for a body stored
as erasure coding stripes: `Body.Stripes` holds `[S, offset]` tuples, where S
is the link of a stripe's record, and its extents are catalog blocks under
`"/stripeextent/0"`. A manifest whose body is striped is written under its
own union key, `"/objectmanifest/2"` (`StripedManifest`), whose body holds
the stripe list and no blob list, so an Ingot that knows only
`"/objectmanifest/1"` refuses it and no block lists both. A manifest of a
body of blobs keeps its `"/objectmanifest/1"` encoding. S must be a CIDv1
DAG-CBOR link with a SHA2-256 digest: `BuildStripeList` refuses any other,
and the index fails on a stored one. In memory a stripe is a `BlobRef` under
the multihash of S, so a body's index, claims and references are the same
code for both.

**Encrypted blobs** (the FilOne encryption design's read side) decrypt inside
the per-blob open, leaving every other read-path value plaintext: the
manifest's blob offsets, `Body.Size`, ETag and Content-Length are
plaintext coordinates, while each blob's digest names the stored FEE envelope.
A `blob_encryption_params` row marks a blob encrypted and carries what its
decryptor needs; the read unwraps the region-wrapped CEK through
`regionkey.Provider` (OpenBao transit in production, bound to the blob's
(space, digest)), maps the plaintext range to one contiguous ciphertext span
(`aesstream.CiphertextRange`), fetches only that span (ranged from local disk
or piri via `OpenBlobRange`), and decrypts it as it streams
(`aesstream.SpanReader`). A tampered chunk fails authentication mid-stream.
The encryption-params store and region key provider are required
dependencies; only the provider implementation (openbao vs inprocess) is
configuration.
The opener fetches the params rows and locations of the blobs a read covers
one extent at a time, two set-based queries per extent, and keeps only the
current extent's, so a read holds about 1,024 blobs' key material whatever
the body's size. The extent holding
the read's first byte is fetched before any response headers, so a missing
row there fails the request; a later extent of a long read is fetched when
the read reaches it, and a missing row there ends the response body.
HEAD never decrypts. See `s3frontend/decrypt.go`.

**Bucket encryption** (`s3frontend/sse.go`) is the S3 bucket-encryption API
over the same machinery. A bucket's default encryption
(`ingot.buckets.encryption`, set by PutBucketEncryption, cleared by
DeleteBucketEncryption, both through `queue-bucket.set-encryption`) is `AES256`, S3's SSE-S3 and the same envelope every
unconfigured bucket writes, or the non-standard `none`: objects stored as
received, with no envelope, no key wraps and no params row, content-addressed
by their own bytes. `none` is for tenants whose data is encrypted before it
reaches Ingot, and a deployment opts into accepting it
(`encryption.allow_none`); without that, PutBucketEncryption refuses it, and
a deployment that has never allowed it stores no plaintext. The knob is
consulted only by that request: a bucket keeps the setting it was given, so
turning the knob off later leaves existing `none` buckets storing as
received and only refuses new ones. An operator who wants such a bucket to
encrypt again sets its encryption to AES256 or deletes the configuration. The decision is per object at
write time: a `none` bucket stores as received unless the request names
`x-amz-server-side-encryption: AES256`, which encrypts that one object; a
multipart upload decides at CreateMultipartUpload and carries the choice on
its session (`multipart_sessions.plaintext`); a copy follows its destination,
re-ingesting whenever the source was stored the other way. The manifest
records the outcome (`ObjectManifest.Plaintext`), which is the read path's
only dispatch: a plaintext body is served as stored, every other body goes
through the decryptor and still fails closed on a blob without a params row.
Objects report `x-amz-server-side-encryption: AES256` when encrypted and no
header when stored as received; SSE-KMS and SSE-C are not implemented, and a
GET or HEAD carrying any encryption header is refused, as on S3. Plaintext
bodies bring content dedup back: two objects with the same bytes share a
blob, each holding its own claim, and two buckets of different spaces can
hold one digest. Every blob table is therefore keyed by `(space, digest)`,
the upload intent and the park included: each space uploads, parks, claims
and releases its own copy, and the one cached file between them goes with
the last intent for it.

**References.** Within a space, a write's use of a blob is a pending
reference (`queue/spaceshardqueue`), taken by a sync
`queue-space-shard.add` task on the blob's subject, the space and
the digest. The subject's lease serializes the add with the blob's
`queue-space-shard.release`, so the two never overlap. It runs in one of
three modes. For an object blob (`streamed`) it concludes the stream's
allocation (`ConcludeBlobs`) and records the blob's location and upload
intent, unless the space has the blob located already, in which case the
allocation is aborted and the blob reused. For a part blob (`part`) it
records the park, unless the space has the blob parked or located already.
For a same-space CopyObject (`copy`) it sends nothing, and fails the copy
with NoSuchKey unless the space has the blob located. The add records the
blob's upload intent itself. The stream's allocation reaches the add through
the request context, never the task's stored arguments, since its put
invocation embeds derived signer keys. The add writes the reference to
`blob_pending_refs` and submits a `queue-space-shard.expire` due 24 hours
later (`pendingRefTTL`, about when the provider expires an allocation that
is never concluded), both in its own commit. An add waits at most 30 s
(`addWaitLimit`) for a release ahead of it; past that the request fails with
SlowDown for the client to retry.

A stripe has a queue of its own, `queue-space-stripe`, in a package of its
own (`queue/spacestripequeue`). Its subject is the space and the multihash
of S, the link of the stripe's record, and its tasks are the stripe's add
(`Queue.Add`), a parked stripe's accept, the expiry of the add's reference
and the stripe's release. What the two queues do the same way is in
`queue/spacequeuelib`, which knows neither: the subject, the pending
reference an add takes, the checks a release makes before it acts, the
crypto-shred, the action names, the waits and the retry policies. Each
queue has handlers of its own for the rest, the expiry and the release
among them, and its own `Flush`, `ReleaseNow`, `DropRefsNow`, `DrainSpace`
and accept calls, which act on that queue alone. The add writes the intent and a `stripe_pieces` row for each
slot, and commits them with the reference before it concludes the pieces'
puts (`ConcludeStripe`). It succeeds only when the
`/stripe/accept` receipt is a success that names S, and then records each
piece where the receipt locates it. A stripe the space holds already is
concluded all the same: the upload service accepts none of the new pieces,
and the receipt locates the ones it holds. The release sends
`/stripe/remove`, which the upload service answers with success for a stripe
it does not hold, and deletes the piece rows with the intent and the
encryption parameters kept under S. A stripe has no location or cached
copy, and its park is on its piece rows, so its release looks none up and
queues no eviction. Pieces are keyed by slot because they can share a
digest: every piece of a stripe of copies has the same one.

The stripe queue also parks a stripe, as the blob queue parks a part's
blob. An add that parks (`Queue.Park`, `AddTask.Park`, which `UploadPart`
runs for each stripe of a part) takes the reference and concludes nothing: it
writes the intent as `parked` and stores each piece's put state (its size,
the add and accept tasks, the put invocation) on the piece's
`stripe_pieces` row, with no network call, so everything commits with the
add. The put state is on the piece rows because `blob_parks` is keyed by
digest and two pieces of a stripe can share one. The put invocation is as
sensitive as a blob park's. A stripe the space holds, or has parked
already, keeps what it has, and the pieces the new write sent expire on
their nodes: a stripe has no abort. `queue-space-stripe.accept`
(`spacestripequeue.AcceptSpec`) concludes the stored pieces in slot order under the
conclude timeout, makes the checks the add makes on the receipt, records
each piece's location, clears the put state and marks accepted the parts
the stripe completes (`registry.AcceptedStripeParts`), in its commit. It
does nothing for a stripe with no park or with no reference left, and for a
stripe already located it only marks the parts. A stripe the upload service
does not accept (`ErrStripeNotAccepted`) never will be: the accept clears
the put state at a checkpoint and fails for good, leaving the rows and the
intent for the release, and its parts parked. Any other failure retries as
a blob's accept does.

The manifest says whether a body's digests are blobs' or stripes'
(`Body.Striped`). The kind is decided there, once, and travels as separate
lists from then on. A commit that discards a striped body marks its claim
drops (`ClaimDrop.Stripe`), and the registry lists the releases those drops
owe apart from the blobs' (`CommitWrites.StripeReleases` beside `Releases`),
as it lists the expiries a claim of a stripe (`BlobClaim.Stripe`) takes over
apart (`StripeExpiries` beside `Expiries`). The task that commits the writes
applies them (`CommitWrites.Apply`) and then calls each queue's
`QueueWrites`, which queues its own kind's releases and cancels its own
kind's expiries. A request captures one authority for the releases it
leaves (`spacequeuelib.Authority`: the chains for `/blob/remove`,
`/blob/abort` and `/stripe/remove`), which the commit and abort tasks
store, and each queue's release task carries only the chains its release
reads (`ReleaseFrom`): `/blob/remove` and `/blob/abort` for a blob,
`/stripe/remove` for a stripe. DeleteBucket drains each queue's releases in
turn.

A part row says the kind of its digests (`stripe_records`), and the
multipart queue reads it where it reads the row. The part write
(`registry.Postgres.PartWrites`) lists the expiries of a striped part's
references in `StripeExpiries` and the releases of the row it replaces, by
that row's kind, in `StripeReleases` or `Releases`. An abort and a Complete
list the blobs and the stripes of the parts they drop apart and queue each
list's releases with its own queue's `ReleaseSpec`, and the upload's accept
and Complete's wait do the same with the parked parts' accepts. `AddPart`,
Complete and Abort return the released blobs and the released stripes as
two lists, and the request runs each through its own queue's `ReleaseNow`.
An `UploadPart` whose part write fails expires the references to blobs and
the references to stripes through each queue's `DropRefsNow`.

A read of a stripe opens each piece by the piece's own digest. The local
locator finds no blob location or inclusion for it and takes the nodes from
the piece rows with that digest (`registry.Postgres.PieceLocations`), every
copy when pieces share a digest. A row holds no size, so the location's
range is open-ended and the read names its own range.

The read tier (`blockstore.Forge`) owns failover, for every read through it:
catalog blocks, segments, blobs and pieces alike. The authority and range
checks run once; then it shuffles the digest's locations, so the reads of a
stripe of copies spread over its nodes, and reads from one at a time, each
tried once. A location that fails in one of four ways is left for the next,
and the read carries on there from the byte it reached: the node did not
answer or broke off (or a proxy in front of it answered a 5xx with no UCAN
container, as Caddy does while Piri restarts; the error,
`blockstore.AnswerError`, keeps the status), kept the read waiting (`read_first_byte_timeout`, 5s,
for the answer and first byte, `read_stall_timeout`, 15s, for each read
after, counting only time spent waiting on the node), or answered
`NotAllocated` or `InternalServerError`. Any other error fails the read at
once, since every location would give it; a read that runs out of locations
fails with `ErrNoLocationAnswered`. A node that failed, other than by
answering `NotAllocated` (it may hold other blobs), is remembered for the
rest of the request (`blockstore.NodeMemory`, set by the IAM layer) and its
locations skipped without asking it, and a caller can exclude a node too.
`NotAllocated` is logged; nothing changes the location rows, which stay the
only record of where a blob is until repair exists. The reader reports the
node it reads from (`blockstore.NodeOf`). Given the stripe's record,
`s3frontend` reads a range of the stripe's stored bytes from its data pieces
in the order the layout deals them, opened in parallel, or from one copy
(`recordsByStripe.open`), and decrypts it with the parameters under S. A
record read from the catalog must link to S. A piece
that cannot be read is read around from parity (see "In a region that
codes" above).

The row the write records takes its references over. A PutObject's or
CopyObject's commit claims each blob with the add's task ID
(`BlobClaim.Ref`): in the root advance's transaction the pending reference is
deleted, its expiry cancelled, and the `blob_refs` claim inserted. A
reference that has expired fails that change with
`registry.ErrReferenceExpired`, and the client gets SlowDown. UploadPart
runs its blobs' adds before it writes the part row, and
`queue-multipart-upload.add-part` takes their references over in its commit
(`MultipartPart.Refs`, `registry.Postgres.PartWrites`); an add-part that
fails expires the write's references at once and runs the releases they
leave (`dropRefsNow`). Complete's claims carry no reference: the session's
parts reference the blobs until its teardown. Any other write that fails
before its commit leaves its references to expire. A
`queue-space-shard.expire` drops its reference if it still stands and, if
the space then holds no other reference to the digest, queues the blob's
release due at once: a blob nothing claimed was never readable, so no
reader grace is owed. It retries without limit, backing off from 1 s to
5 min.

A space's references to a digest are its claims, its pending references and
the parts of its open multipart sessions, counted in one
statement (`registry.CountReferences`), so a row that takes another's
reference over in one transaction is counted before or after the move, and
never missed. A release that finds any reference is stale and does nothing.
Each way a reference goes queues a release again: the drop of the last
claim, an expiry, a superseded part, a session's teardown. A release that
fails retries holding the subject (`RetryPolicy.HoldsSubject`), so an add
queued behind it waits: a failed attempt may already have removed the blob,
and the add then finds it unlocated and concludes its own stream (a space
can take a digest again once `/blob/remove` has its receipt). Every reference enters
through an add on the subject, so a release that may have acted never finds
one afterwards. A release runs only as a task: Complete queues its orphans'
releases with its own commit.

A release acts only while it holds the subject's lease. The task runner ends
a handler's context when its lease is taken over, or is 5 s from expiring
without having been renewed (a stalled process, or one with no route to
Postgres), and the release passes that context to its crypto-shred and its
network step. Without that, a release that stalled after its checks could
wake after another node had released the blob and a write had added it
again, and remove the copy the new object needs. A `/blob/remove` already sent when the lease is lost still arrives;
the 5 s are the time it has to do so before another node can take the lease.
The upload service cannot tell the two copies apart, since a remove names
only the space and the digest.

In a plaintext bucket, a write of a deleted object's bytes while that
object's release is still within its reader grace keeps the blob: the
write's add takes a reference, and the release is stale when it runs. If the
release is already due when the write arrives, the write's add runs it
first and then concludes its own stream. A same-space copy whose source is
deleted and released between its adds and its commit still commits, since
its references keep the blobs. Writes of one digest to one space take turns,
since each runs its add on the blob's subject, so the second finds
the first's location or park; a park already recorded wins, and the loser
gives up its allocation. A release's eviction leaves the cached
file while another space still holds an intent for the digest. Evictions of
one digest take turns on its subject and each runs after its release
commits, so the one after the last release removes the file, however the
releases overlapped.

## Usage reporting

Some of what a tenant is shown as usage only the gateway can count. Today
that is egress: the bytes of object data GetObject sends to clients. The
upload service knows what a space stores and never sees a read, and a storage
node sees only the reads that miss the cache, in stored bytes.

`usage.Counter` wraps each GetObject body (`Counter.Egress`) and adds what is
read from it, as it is read, to an in-memory count for the bucket's space and
the current UTC hour. The body is the object's own bytes: decrypted, trimmed
to the requested range. A read counts toward the hour it happens in, so a
response that runs across an hour boundary adds to both hours, and a client
that goes away is counted for what was read, which is at most a buffer more
than reached it. Copies read their source through another path and are not
counted.

The usage sweeper (`server.go`) calls `usage.Service.Flush` every 5 seconds,
which adds the counts to `ingot.egress_usage` (one row per space and hour;
instances sharing the database add into the same rows) as a flush with a
random ID. If the write fails, the flush stays in memory as it was and the
next one adds it again under the same ID, before it takes what was counted
since. A failed write may have committed: its reply was lost, or the flush's
5-second deadline cancelled the commit while it waited for a synchronous
standby, which PostgreSQL then keeps committed locally. So the write records
the flush's ID in `ingot.egress_flushes` in the same statement as the counts,
and adds nothing for an ID it finds there. The IDs are deleted with the
acknowledged counts, 7 days after they were added; a flush retried after that
would be added again, but a running instance retries every 5 seconds. A crash
still loses the counts not yet stored, a flush waiting for its retry
included. Every `usage_report_interval` it calls
`Service.Report`, which reads the rows whose `bytes_sent` differs from
`bytes_reported`, oldest hour first, and sends them to the auth service with
`/s3/usage/report`, up to 1,000 counts to a report and as many reports as the
backlog that was waiting needs. A count is the hour's total so far, which only
grows, and the service keeps the largest it is sent. So the hour in progress
is reported like any other and again each time it has grown, a report that
fails or is repeated changes nothing, and instances sharing a database can
report the same rows in any order. On the service's answer the reported totals are
written to `bytes_reported`; a row that grew meanwhile still differs and goes
with the next pass. Rows are deleted 7 days after they were last
acknowledged.

The service answers with a warning for any space whose counts it did not
store, named for the reason: `UnknownBucket` when it never knew the bucket,
`BucketRegionMismatch` when another gateway serves it. An accepted report
settles every count in it, so those are acknowledged like the rest and not
sent again. Each warning is logged with its message and counted under its
name (`ingot.usage.report_warnings`), a name this version does not know
included.

The agent invokes `/s3/usage/report` on its own authority: it is the
invocation's subject as well as its issuer, the auth service is only the
audience, and no proofs are sent. The service accepts it because the agent is
a provider it has registered. A report names no tenant; the service knows
each bucket's.

## Identity & auth

- **agent**: the libforge `identity.Identity` the host provides (daemon: the `identity.key_file` PEM
  key, wrapped as the `identity.service_id` did:web when set), the issuer of
  every outbound invocation to sprue, hilt, and piri. The agent's DID
  document is served at `/.well-known/did.json` on the S3 listener; peers
  resolve it to the signing key. The hilt→agent delegations and hilt's
  provider registration name the agent's DID, so changing it (did:key to
  did:web) re-issues both.
- **space**: per bucket, a `did:key` hilt generates at bucket create and
  stored on the bucket row; the subject of every blob and retrieve
  invocation. The space delegates authority over itself to the bucket's
  tenant, and the tenant grants each access key its commands.
- **tenant**: the `did:plc` hilt names as the caller's tenant in its
  authorize response; stored on the bucket row at create (the bucket's
  owner) and carried per request in `internal/reqscope` (the caller). The
  write path resolves the tenant's wrap key from the request's; the copy
  paths compare the two buckets'.
- **access key**: the S3 access key ID is a `did:key`. Every
  request is authorized through hilt (`/s3/request/authorize`, with a local
  fast path over the cached derived key, the key's effective S3 action set
  per bucket and its delegations); hilt re-delegates the key's grant to
  the agent, and the per-key `DelegationCache` carries those proofs into the
  request via `internal/reqscope`, where the uploader and the network read
  tier spend them. The uploader also captures a per-space ship authority
  (1h TTL) for the catalog's `queue-bucket.ship`, from every write that commits, and
  keeps an upload's capture apart for the background releases, aborts and
  registration renewals, which a narrower key's grant may not cover. Both
  take only stores the IAM layer marks borrowable. The
  same cache's action sets ride along (`reqscope.Permits`) for the one check
  hilt cannot make from the URL: a `DeleteObjects` entry naming a version
  needs `s3:DeleteObjectVersion`, beyond the request's `s3:DeleteObject`.
- There is **no root account**: versitygw's built-in root user is disabled
  (an empty `RootUserConfig`), so every access key resolves through hilt. A
  key hilt has not issued is rejected as InvalidAccessKeyId.

The [principals diagram](./docs/diagrams.md#principals-and-proof-stores)
draws the chains and the stores.

## State & durability

- **Postgres (`ingot` schema)** is the mutable index: per-bucket roots,
  versioning state and owning tenant, segment metadata and op-roots, the blob claim ledger
  (`blob_refs`), the writes' pending references (`blob_pending_refs`),
  locations and inclusions, upload intents, multipart
  sessions/parts/parks, and GC candidates. goose tracks its version at
  `ingot.goose_db_version` (never collides with a host's own migrations).
- **The MST is the data**: immutable, content-addressed, self-verifying,
  shipped to Forge as-is.
- A bucket is single-writer: every change to it (`queue-bucket.commit`,
  `.create`, `.set-versioning`, `.set-object-lock-config`, `.set-tagging`,
  `.set-cors`, `.set-encryption`, `.close`, `.admit-upload`, `.delete`,
  `.ship`) runs as a task on its `queue-bucket` subject, one at a time, and
  acts only on the bucket that still lives in that space, and
  the root's advance is guarded on the root the commit started from. The
  versioning state and the lock configuration change on the same subject, so
  set-versioning's refusal of Suspended under a lock configuration and
  set-object-lock-config's demand for Enabled cannot race.

## Known gaps

- **No HA.** A bucket's `queue-bucket` tasks are placed on the instance
  that holds its catalog log, and no other instance runs them.
- **Local blob storage is bounded only when configured** (#48): with
  `local_blob_max_bytes` set, the sweeper evicts cached blobs down to the
  budget. A delete frees its blobs' cached copies once their release runs,
  and a multipart part keeps none.
- **Crash recovery is not built**: a write that dies after its
  `queue-space-shard.add` tasks commit leaves pending references, which
  expire after 24 hours and release the blobs, but one that dies inside an
  add, after the conclude and before the add's commit, leaves an accepted
  blob with no reference. Reconciling `upload_intents` against the
  references after such a crash is a later phase; the window leaks rather
  than loses referenced data. A failed upload's intent stays `uploading`. It holds no local bytes (a
  crashed write's unfinished `.tmp-*` file goes at startup or in the
  sweeper's orphan pass), and the provider expires an allocation that is
  never concluded. The sweeper sums those intents each run, counting one
  unchanged for an hour as stalled, for the
  `ingot.local_blobs.stalled_bytes` gauge. An add commits the write's
  pending reference, its expiry and the uploading intent at a task
  checkpoint before it sends the conclude, so an add that fails after that,
  or a crash in it, leaves a reference the expiry drops; a failed add brings
  the expiry forward, and the release behind it removes the blob from the
  network, should the provider have accepted it, and drops the intent.
- **No catalog GC**: `gc_candidates` is write-only; superseded MST nodes
  accumulate on Forge with mutation volume. Each ship records how much of its
  segment was already dead (`segments.dead_bytes`), and the
  `ingot.catalog.*` gauges sum that and the shipped bytes per bucket; what
  dies after a segment ships is not measured.
- **Reads carry no bucket context**: `Manager.Get` linear-scans every open
  bucket store; threading the bucket into the read path removes the scan.
- **The ship authority expires**: `queue-bucket.ship` signs with a per-space
  proof store captured, in memory, from the bucket's last write (1h TTL).
  Every commit captures it, so a segment ships under its own writes'
  capture, but one whose ship keeps failing past the TTL, or across a
  restart, or whose grants in both captures a revocation has named, has no
  authority until the bucket's next write.
- **The indexer read path is unwired**: `LocalLocator` serves all reads; the
  network index is still published (best-effort) but never consulted.
- **Carried Forge-client copies**: `forgeclient/`, `tokenstore/`,
  `blockstore/locator/`, and `internal/ucanexec/` duplicate guppy/sprue code
  to stay cycle-free (ingot must never import guppy or sprue). A shared
  forge-client library would remove them.
