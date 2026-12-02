# Integration tests (itest)

Docker-backed integration tests behind the `itest` build tag. Everything here
runs against a **forge-mode ingot deployed in the smelt Forge stack** (sprue,
piri, indexing-service, postgres, ...) with a build of **this working tree**
bind-mounted over the published image — what you just edited is what runs.
There is no in-memory ingot anywhere: the deployment under test is the real
one. No smelt checkout needed; compose files travel with the Go import.

The pattern: `make test` while iterating (seconds, no Docker), `make itest`
when you're ready to wait for the real thing. CI does the same — unit tests
first, integration only after they pass.

```bash
make itest                                                  # everything (~20 min)
make itest-shard SHARD=encryption                           # one CI shard (~6 min)
go test -tags itest ./itest -run 'TestForgeVersity/PutObject' -v          # one category
go test -tags itest ./itest -run 'TestForgeVersity/PutObject/success' -v  # one case
```

The suite is one Go package, so its tests run serially. A test on the default
config calls `sharedForgeStack(t)` and shares one Forge stack with the others
that do: the first boots it and `TestMain` tears it down after the last test.
Such a test provisions its own tenant, gives its buckets names no other test
uses, and asserts only on its own buckets, objects and blobs. A test that needs
another config, or leaves the stack different for the tests after it (wiping
ingot's local disk, say), calls `forgeStack(t)` and boots its own (~40s of its
runtime).

CI splits the tests into groups, one runner each, defined in the Makefile
beside `itest-group` and grouped by theme, with a theme split where it would
push a runner past 5 minutes. `rest` is the complement of the others, so a test
added here runs in CI without being assigned anywhere. Rebalance the lists when
a group's CI job moves past 5 minutes.

## Hilt-era provisioning and credentials

Since the hilt (tenant-management) integration, forge mode requires hilt and
the tests sign with **hilt-issued tenant credentials**, not the root account:
each test calls `hiltProvisionTenant` (stack_test.go), which provisions a
tenant + all-permission access key through hilt's Tenant API (curl inside the
hilt container, local-dev partner key) and returns the SigV4 credentials.
The old `ingot login` / `ingot space generate` self-provisioning CLI is gone.

A tenant carries no region: `PUT /tenants/{id}` takes no body, and each
bucket binds to the region it is created in — here `forgeRegion`, the
provider region hilt's post_start hook registers ingot under. A request
signed for another region comes back as `AuthorizationHeaderMalformed`
naming the region that serves the bucket.

The stack's service images are mutable `:main` tags that Docker never
re-pulls — if hilt errors with "unsupported DID method in did:web" or
"RegionRequired region is required" (region-free tenancy is newer than the
image you have), or sprue with "handler not found" (did:plc resolution and
`/blob/list` landed on sprue main 2026-07-17), re-pull
`ghcr.io/fil-forge/{hilt,sprue,...}:main`.
To run against an upload-service (sprue) image the registry doesn't have
yet — e.g. one built from an unmerged branch — point the stack at it:

```bash
INGOT_ITEST_UPLOAD_IMAGE=<image> make itest
```

Unlike the other service images, the blockchain (Anvil) image is not a
moving `:main` tag: smelt pins `filecoin-localdev` by digest beside the chain
state it commits, so the image and the state it has to load move together
with the smelt version in `go.mod`.

**Teardown-blocked XFail rows (historical):** before `DeleteObject` released
network blobs (FIL-588), a bucket that ever held a non-empty object body
could not be deleted — hilt's `/s3/bucket/delete` refuses non-empty spaces —
so dozens of cases passed their S3 assertions and failed their bucket-delete
teardown, and sat in the XFail tables marked "teardown-blocked". The
unexpected-pass ratchet flagged them all when the release path landed; they
now live in the pass tables.

## The conformance partition — `TestForgeVersity`

The S3 surface is gated by curated lists of upstream
[versitygw](https://github.com/versity/versitygw) integration cases in
`versity_{bucket,object,multipart,versioning}_test.go`: per upstream group, a table of
cases ingot must PASS and a table of known failures (**XFail**, reported as
SKIP). One shared stack serves all categories.

**The ratchet:** an expected-pass case failing fails the build; an XFail case
*unexpectedly passing* also errors — move its line from the xfail table to
the pass table (that's the promotion). The XFail tables are the precise,
reviewable statement of what ingot's S3 surface doesn't do yet.

**When bumping the versitygw dependency:** new upstream cases are NOT picked
up automatically — nothing enforces list exhaustiveness at runtime. Diff the
group dispatch lists (`tests/integration/group-tests.go`) against the tables
here and add new cases to the pass table (demote to xfail if they fail).

## Scenario tests

| Test | Covers | ~time |
|---|---|---|
| `TestForgeScenarios` | Ingot-unique behaviors upstream can't assert, on a stack whose ingot config lowers `max_blob_size` to 64 KiB (`testdata/config-smallblob.yaml`): coarse blob-split round-trip with cached-by-digest proof (local blob files counted inside the container), zero-byte objects, a multipart part spanning multiple internal blobs, parts uploaded out of order (ListParts, ETag, body and `?partNumber` follow part number, not arrival), HEAD/GET/List sizes and ETags being the plaintext values (the stored envelope sizes, read from `upload_intents`, prove the difference), parts leaving no local blob files (and none after abort), and failed-Complete session recovery. | ~3 min |
| `TestForgeNativeProvision` | Hilt onboarding end-to-end on a fresh stack: tenant + access key via hilt's Tenant API, then a PUT/GET round-trip over the real ship path. | ~1.7 min |
| `TestForgeAccessKeyExpiry` | An access key created with a 30s expiry: PUT and GET succeed before it, the second GET on the cached fast path; after it, GET and PUT are refused with `InvalidAccessKeyId` 403 although ingot still holds the key's verification key, because Hilt capped the key's delegations at its expiry. | ~1.5 min |
| `TestForgeTenantStatusReachesCachedKeys` | A tenant status change reaching a key Ingot already holds cached: the key uploads, reads, lists and deletes twice while active, the second round on the fast path. Once write-locked, an upload with it is refused with `AccessDenied` 403 within 30s, as soon as the revocations of its grants reach Ingot, while reads, listings and deletes keep working; once disabled, a listing is refused too; once active again, uploads work. | ~1.2 min |
| `TestForgeReadAfterEviction` | The appliance read tier: PUT, wipe `/data/cache`, GET must re-fetch body blobs from piri via the local locator + `/content/retrieve`. | ~1.3 min |
| `TestForgeLocalBlobBudget` | The local blob sweeper on a dedicated stack with a 4 MiB `local_blob_max_bytes` and both retention windows off (`testdata/config-localblobbudget.yaml`): 16 MiB of 1 MiB objects, local blob usage falls to the budget within 2 minutes, at least 12 blobs are marked evicted, and every object reads back byte-exact. | ~2 min |
| `TestForgeCatalogUsage` | `ingot catalog usage` run inside the Ingot container (`/usr/bin/ingot`), as a benchmark run does, with segments sealing every 2s at the default retention (`testdata/config-catalogusage.yaml`): after objects written once and ten rounds of overwrites have shipped and the oldest segments retired, one bucket labeled by its space, Forge bytes with none unmeasured, local bytes below the Forge bytes, and a live walk that reads retired segments from Forge with the tenant's key and finds every block; without the key, the same walk misses blocks. | ~1.5 min |
| `TestForgeUncachedWrites` | `cache_writes: false` on a dedicated stack (`testdata/config-uncachedwrites.yaml`): a PUT leaves no body on local disk once it returns, and the object reads back byte-exact from piri. | ~1 min |
| `TestForgeEncryption` | The end-to-end encryption suite, on a default-config stack (~254 MiB blobs, 256 KiB chunks) whose only change is a 10s `release_grace` (set through `INGOT_RELEASE_GRACE`), so the shred waits take seconds: tampered-ciphertext rejection on whole and ranged GETs (corrupt the cached envelope's final chunk — the failure is a mid-body stream error, headers are already out), DELETE of a multipart-created object releasing every part blob through piri, and the 5 GiB+1 `EntityTooLarge` probe (sent head-only, so the declared length is checked without a byte of payload). Also the crypto-shred assertions against ingot's Postgres: DELETE destroys every blob's region-wrap row and then frees a single-PUT object's local envelope (`ShredThenRead`), and abort/part-supersede shred the orphaned parts' key rows (`AbortShredsKeyRows`, `SupersededPartShredsKeyRow`). `OverwriteRace` pins overwrite atomicity: concurrent GETs during an overwrite each see exactly the old or the new object, and the superseded generation's rows shred after the deferred-release grace. | ~2.5 min |
| `TestForgeBucketEncryption` | The bucket-encryption API on a stack with `encryption.allow_none` on: an unconfigured bucket answers not found and encrypts; `none` stores objects as received (the cached file is the plaintext, no `blob_encryption_params` row, no `x-amz-server-side-encryption` on PUT, HEAD or GET) while an explicit `AES256` on the same bucket encrypts that object; a multipart upload and a copy follow the same decision; DeleteBucketEncryption returns the bucket to encrypting. | ~1 min |
| `TestForgeCompleteKeepalive` | A CompleteMultipartUpload streams as S3 does (`testdata/config-mpkeepalive.yaml`: a 1ms `complete_multipart_keepalive` on a dedicated stack, so the padding shows): the raw response is the XML declaration, newline padding, then the result, and its `x-amz-version-id` header is the version the Enabled bucket holds, for the re-Complete too. | ~1 min |
| `TestForgeMultipartExpiryShred` | The abandoned-session sweeper as a full abort: a 30s `multipart_session_ttl` (`testdata/config-mpttl.yaml`, dedicated stack — the low TTL also reaps completed sessions) reaps an unfinished upload, shredding its parts' key rows, intents, and parks. | ~2 min |
| `TestForgeMaxSizePart` | Exactly 5 GiB — the AWS-matching max part size — as one multipart part (21 internal blobs at the default `max_blob_size`): HEAD, ranged spot checks across chunk and blob boundaries, full stream-compared read-back. The end-to-end regression gate for `bucket.DefaultMaxBlobSize`'s envelope allowance under piri's 266338304-byte piece cap. **Skipped unless `INGOT_ITEST_BIG=1`** (CI sets it): ~10–15 GiB of disk churn, several minutes. | minutes (gated) |
| `TestForgeAWSCLI` | A real, unmodified AWS CLI v2 (`amazon/aws-cli`, pinned in `forge_awscli_test.go`) round-trips a 20 MiB object with `aws s3 cp` on a default-config stack. The CLI picks multipart itself at its 8 MiB switchover and sends its default request checksums (CRC64NVME, declared on CreateMultipartUpload and carried per part); the bytes come back exact, HEAD shows a 3-part ETag and the full-object checksum. The CLI runs in its own container and reaches ingot's host-mapped port via `host.docker.internal`. | ~2 min |
| `TestForgeS3Compat` | Runs the `cloud-portable/s3vectors` compatibility corpus (via the `alanshaw/s3tests` runner) against the stack. Reports each vector live through Go's test output (one `t.Run` subtest per vector, via the `gotest` reporter) **and** writes an HTML report from the same run. Because a failing vector is a failing subtest, the test reports FAIL when the target is incomplete — expected for ingot; the failures are the compatibility signal, and the HTML report is written regardless. **Skipped unless `INGOT_S3COMPAT=1`.** Env: `INGOT_S3COMPAT_OUT` (report path, default `itest/ingot-s3compat.html`), `INGOT_S3COMPAT_GROUPS` / `INGOT_S3COMPAT_TAGS` (restrict vectors), `INGOT_S3COMPAT_CONCURRENCY` (default 4), `INGOT_S3COMPAT_LARGE=1` (also run the vectors tagged `large`, which move gigabytes — the runner skips them by default; CI sets it on `main` and `workflow_dispatch` only, so the published report covers them without costing every PR). `$credential` vectors run against a second hilt tenant provisioned per handle (`ProvisionCredential`); ACL-grant vectors that need an S3 canonical user id still won't pass (ingot models ownership as a did:plc). | minutes (gated) |

Notes:

- `GOWORK=off` matches the Makefile convention (a parent `go.work` may declare
  a newer Go than the installed toolchain); `make itest` sets it for you.
- **One itest run per Docker host at a time** — the pre-test sweep removes
  every `smeltery-*` container, including another suite's live stack.
- The other services run their published `:main` images — `docker pull` them
  occasionally; compose won't refresh an existing tag.
- CI runs this suite on every PR after unit tests pass, the Makefile's groups
  in parallel (`.github/workflows/go-test.yml`, job `itest-groups`; job
  `itest` aggregates them into one status check). No runner compiles: job
  `itest-build` builds the test binary and the ingot binary once, and each
  runner runs them (`make itest-group ITEST_BIN=…` with
  `INGOT_ITEST_INGOT_BINARY` naming the ingot binary). The compatibility
  corpus runs beside them on its own runner (job `s3compat`) — one stack per
  runner, since the sweep above makes two runs unable to share a Docker host
  — and uploads the `s3-compat-report` build artifact; on main it is also
  published to GitHub Pages at <https://fil-forge.github.io/ingot/> (job
  `pages`).
