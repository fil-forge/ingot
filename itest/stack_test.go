//go:build itest

package itest

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/fil-forge/versitygw/tests/integration"
	"github.com/multiformats/go-multibase"
	mh "github.com/multiformats/go-multihash"

	ingottest "github.com/fil-forge/ingot/testing"
	"github.com/fil-forge/smelt/pkg/stack"
)

// This file is the shared harness for the integration tests: they boot the
// full smelt Forge stack (sprue + piri + indexer + postgres + ...) via
// smelt's Go SDK and mount the WORKING TREE's ingot binary over the published
// image, so every S3 call exercises this checkout's code against the real
// network path. Requires Docker; runs behind the itest build tag:
//
//	make itest

// forgeRegion must match smelt's ingot config (systems/ingot/config/
// config.yaml) and the provider region hilt's post_start hook registers
// ingot under (INGOT_REGION): S3 requests are signed for it and hilt resolves
// the serving provider from it. Tenants themselves are region-free.
const forgeRegion = "us-west-1"

// TestMain sweeps containers/volumes leaked by prior crashed itest runs (same
// smeltery- project prefix as any smelt-SDK stack), runs the tests, then tears
// down the stack sharedForgeStack booted, if any. Best-effort: a missing
// docker only matters once a test actually boots a stack.
func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	if err := stack.CleanupLeaked(ctx); err != nil {
		log.Printf("itest: pre-test sweep warning: %v", err)
	}
	cancel()
	code := m.Run()
	closeSharedForgeStack(code != 0)
	os.Exit(code)
}

var (
	buildOnce   sync.Once
	builtBinary string
	buildErr    error
)

// localIngotBinary compiles the working tree's ingot daemon once per test
// run as a static linux binary suitable for bind-mounting over the published
// image's /usr/bin/ingot. GOARCH follows the test host so the binary matches
// the Docker host's container platform; GOWORK=off matches the Makefile
// convention (the parent go.work may declare a newer Go than the toolchain).
//
// INGOT_ITEST_INGOT_BINARY names one built ahead with the same flags instead,
// which is how CI builds it once for every runner (.github/workflows/go-test.yml,
// job `itest-build`).
func localIngotBinary(t *testing.T) string {
	t.Helper()
	buildOnce.Do(func() {
		if bin := os.Getenv("INGOT_ITEST_INGOT_BINARY"); bin != "" {
			if _, err := os.Stat(bin); err != nil {
				buildErr = fmt.Errorf("INGOT_ITEST_INGOT_BINARY: %w", err)
				return
			}
			builtBinary = bin
			return
		}
		dir, err := os.MkdirTemp("", "ingot-itest-bin-")
		if err != nil {
			buildErr = err
			return
		}
		out := filepath.Join(dir, "ingot")
		cmd := exec.Command("go", "build", "-o", out, "./cmd/ingot")
		cmd.Dir = ".." // tests run in itest/; build from the module root
		cmd.Env = append(os.Environ(),
			"CGO_ENABLED=0",
			"GOOS=linux",
			"GOARCH="+runtime.GOARCH,
			"GOWORK=off",
		)
		if outb, err := cmd.CombinedOutput(); err != nil {
			buildErr = fmt.Errorf("go build ./cmd/ingot: %v\n%s", err, outb)
			return
		}
		builtBinary = out
	})
	require.NoError(t, buildErr, "build local ingot binary")
	return builtBinary
}

// forgeStack boots the smelt stack with the working tree's ingot injected
// (plus any extra stack options), waits for ingot's S3 listener, and returns
// the stack and ingot's host endpoint. Callers must provision a hilt tenant
// first (hiltProvisionTenant) and sign with its credentials. The stack lives
// until the calling test — including all of its subtests — completes. A test
// that runs on the default config and leaves nothing behind that another test
// could trip over uses sharedForgeStack instead, which saves the boot.
func forgeStack(t *testing.T, extra ...stack.Option) (*stack.Stack, string) {
	t.Helper()
	t.Logf("booting the smelt Forge stack (~1-2 min; first run also compiles ingot and pulls images)")
	s := stack.NewTestStack(t, forgeStackOptions(t, extra...)...)
	endpoint := s.IngotEndpoint()
	waitHTTPOK(t, endpoint+"/health", 2*time.Minute)
	t.Logf("forge-mode ingot S3 endpoint: %s", endpoint)
	return s, endpoint
}

// shared is the stack sharedForgeStack boots on first use and TestMain tears
// down once every test has run.
var shared struct {
	mu       sync.Mutex
	stack    *stack.Stack
	endpoint string
	// err is the failed boot every later caller reports, rather than each
	// booting again.
	err error
	// users holds the tests that have used this stack. A test asking again
	// means go test is repeating the run (-count, -cpu): the tenants and
	// buckets it creates already exist here, so the repeat gets a new stack.
	users map[string]bool
	// failed records that a test using this stack failed, so its logs are
	// written when it closes, including when a repeated pass replaces it.
	failed bool
}

// sharedForgeStack returns the default-config stack that the tests calling it
// share, and ingot's host endpoint on it. The first caller boots it; TestMain
// tears it down after the last test. A test using it shares hilt, ingot and
// piri with the others, so it provisions its own tenant under an id no other
// test uses, names its buckets uniquely (bucket names are global), and asserts
// only on its own buckets, objects and blobs: never totals over ingot's tables
// or local disk, nor piri log lines that do not name its own blobs. A test that
// needs another config, or leaves the stack different for the tests after it
// (wiping ingot's local disk, say), calls forgeStack.
func sharedForgeStack(t *testing.T) (*stack.Stack, string) {
	t.Helper()
	opts := forgeStackOptions(t)
	shared.mu.Lock()
	defer shared.mu.Unlock()
	// A test name repeats only in a later pass of -count or -cpu, and go test
	// finishes every test of one pass, parallel ones included, before starting
	// the next. So no other test is using the stack when it closes here.
	if shared.users[t.Name()] {
		t.Logf("%s ran on the shared stack already: go test is repeating the run, so it gets a new stack", t.Name())
		closeSharedForgeStackLocked(false)
	}
	if shared.stack == nil && shared.err == nil {
		t.Logf("booting the shared smelt Forge stack (~1-2 min; first run also compiles ingot and pulls images)")
		shared.users = map[string]bool{}
		s, err := stack.NewStack(context.Background(), "shared", opts...)
		if err != nil {
			shared.err = fmt.Errorf("boot the shared Forge stack: %w", err)
		} else {
			shared.stack = s
			shared.endpoint = s.IngotEndpoint()
			if err := waitHealthy(shared.endpoint+"/health", 2*time.Minute); err != nil {
				shared.err = fmt.Errorf("shared Forge stack: %w", err)
			}
		}
	}
	used := shared.stack
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		shared.mu.Lock()
		defer shared.mu.Unlock()
		if used != nil && shared.stack == used {
			shared.failed = true
		}
	})
	require.NoError(t, shared.err)
	shared.users[t.Name()] = true
	t.Logf("forge-mode ingot S3 endpoint (shared stack): %s", shared.endpoint)
	return shared.stack, shared.endpoint
}

// closeSharedForgeStack tears down the shared stack, if a test booted one,
// writing its containers' logs first when failed is set or a test using it
// failed.
func closeSharedForgeStack(failed bool) {
	shared.mu.Lock()
	defer shared.mu.Unlock()
	closeSharedForgeStackLocked(failed)
}

// closeSharedForgeStackLocked is closeSharedForgeStack with shared.mu held.
// It leaves shared empty, so the next sharedForgeStack call boots afresh.
func closeSharedForgeStackLocked(failed bool) {
	s, failed := shared.stack, failed || shared.failed
	shared.stack, shared.endpoint, shared.err, shared.users, shared.failed = nil, "", nil, nil, false
	if s == nil {
		return
	}
	if failed {
		s.DumpLogs()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if err := s.Close(ctx); err != nil {
		log.Printf("itest: shared stack teardown: %v", err)
	}
}

// forgeStackOptions are the stack options forgeStack and sharedForgeStack
// boot with: a Postgres-backed piri, the working tree's ingot, the env
// overrides below, then extra.
func forgeStackOptions(t *testing.T, extra ...stack.Option) []stack.Option {
	t.Helper()
	opts := []stack.Option{
		// Postgres-backed piri: piri:main's curio PDP pipeline refuses
		// sqlite ("curio PDP pipeline requires Postgres") as of 2026-07-24.
		stack.WithPiriNodes(stack.PiriNodeConfig{Postgres: true}),
		stack.WithServiceBinary("ingot", localIngotBinary(t)),
	}
	// Local-dev escape hatches: run against upload-service (sprue) / piri
	// images the registry doesn't have yet — e.g. built from an unmerged
	// branch. Unset (CI) uses the published defaults. These exist because the
	// hilt integration made the forge stack cross-service: hilt mints did:plc
	// tenant spaces, so both sprue (bucket create / catalog ship) and piri
	// (the /content/retrieve read tier) must be able to resolve did:plc — a
	// capability that lands in those services branch-by-branch.
	if img := os.Getenv("INGOT_ITEST_UPLOAD_IMAGE"); img != "" {
		t.Logf("using upload-service image override: %s", img)
		opts = append(opts, stack.WithUploadImage(img))
	}
	if img := os.Getenv("INGOT_ITEST_PIRI_IMAGE"); img != "" {
		t.Logf("using piri image override: %s", img)
		opts = append(opts, stack.WithPiriImage(img))
	}
	if img := os.Getenv("INGOT_ITEST_HILT_IMAGE"); img != "" {
		t.Logf("using hilt image override: %s", img)
		opts = append(opts, stack.WithHiltImage(img))
	}
	// Same idea one step earlier in the pipeline: mount a locally-built piri
	// binary (linux, static) over the image's /usr/bin/piri — validates an
	// unreleased piri/ucantone change with no image build at all.
	if bin := os.Getenv("INGOT_ITEST_PIRI_BINARY"); bin != "" {
		t.Logf("using piri binary override: %s", bin)
		opts = append(opts, stack.WithPiriBinary(bin))
	}
	// And for the upload service: mounts a locally-built sprue over the
	// image's /usr/bin/sprue, so an ingot change can be measured against an
	// unreleased sprue (the batched /ucan/conclude work) with no image build.
	// Build it static, from the sprue repo:
	//   CGO_ENABLED=0 GOOS=linux GOWORK=off go build ./cmd/main.go
	if bin := os.Getenv("INGOT_ITEST_UPLOAD_BINARY"); bin != "" {
		t.Logf("using upload-service binary override: %s", bin)
		opts = append(opts, stack.WithServiceBinary("upload", bin))
	}
	// And for hilt: validates an ingot change against an unreleased hilt
	// (e.g. a new field in the authorize response) before its image publishes.
	if bin := os.Getenv("INGOT_ITEST_HILT_BINARY"); bin != "" {
		t.Logf("using hilt binary override: %s", bin)
		opts = append(opts, stack.WithServiceBinary("hilt", bin))
	}
	return append(opts, extra...)
}

// withSmallBlobConfig mounts testdata/config-smallblob.yaml over the ingot
// container's config — smelt's default forge config with max_blob_size
// lowered to 64 KiB, for the blob-split scenarios.
func withSmallBlobConfig() stack.Option {
	return stack.WithServiceConfig("ingot", "testdata/config-smallblob.yaml")
}

// withMultipartTTLConfig mounts testdata/config-mpttl.yaml —
// multipart_session_ttl at 30s so the abandoned-session sweeper reaps an
// unfinished upload within a test's budget. Dedicated stacks only: the low
// TTL also reaps completed sessions.
func withMultipartTTLConfig() stack.Option {
	return stack.WithServiceConfig("ingot", "testdata/config-mpttl.yaml")
}

// withShortReleaseGrace sets ingot's release_grace to 10s, leaving the rest of
// smelt's default config, so a test that waits for released blobs to be
// shredded waits seconds rather than a minute.
func withShortReleaseGrace() stack.Option {
	return stack.WithServiceEnv("ingot", map[string]string{"INGOT_RELEASE_GRACE": "10s"})
}

// withLocalBlobBudgetConfig mounts testdata/config-localblobbudget.yaml — a
// 4 MiB local_blob_max_bytes, so the local blob sweeper evicts within a test's
// budget. Dedicated
// stacks only: other tests read envelopes back from local disk.
func withLocalBlobBudgetConfig() stack.Option {
	return stack.WithServiceConfig("ingot", "testdata/config-localblobbudget.yaml")
}

// withAllowNoneConfig mounts testdata/config-allownone.yaml — the default
// config with encryption.allow_none on, so a bucket's encryption can be set
// to "none". Dedicated stacks only: every other test expects stored bodies
// to be envelopes.
func withAllowNoneConfig() stack.Option {
	return stack.WithServiceConfig("ingot", "testdata/config-allownone.yaml")
}

// withUncachedWritesConfig mounts testdata/config-uncachedwrites.yaml —
// cache_writes off, so no written body stays on local disk. Dedicated stacks
// only: other tests read envelopes back from local disk.
func withUncachedWritesConfig() stack.Option {
	return stack.WithServiceConfig("ingot", "testdata/config-uncachedwrites.yaml")
}

// ingotSQL runs one SQL statement against ingot's Postgres and returns the
// bare psql output (rows, newline-separated). Digests round-trip as hex:
// encode(digest,'hex') out, decode('<hex>','hex') in.
func ingotSQL(t *testing.T, ctx context.Context, s *stack.Stack, q string) string {
	t.Helper()
	out, errOut, err := s.Exec(ctx, "ingot-postgres", "psql", "-U", "ingot", "-d", "ingot", "-tAc", q)
	require.NoError(t, err, "ingot sql %q: %v (stderr=%s)", q, err, errOut)
	return strings.TrimSpace(out)
}

// countRowsForDigests counts the rows of table whose digest column matches
// any of the hex-encoded digests.
func countRowsForDigests(t *testing.T, ctx context.Context, s *stack.Stack, table, digestCol string, hexDigests []string) int {
	t.Helper()
	require.NotEmpty(t, hexDigests, "countRowsForDigests: no digests given")
	terms := make([]string, len(hexDigests))
	for i, h := range hexDigests {
		terms[i] = fmt.Sprintf("decode('%s','hex')", h)
	}
	q := fmt.Sprintf("SELECT count(*) FROM %s WHERE %s IN (%s)", table, digestCol, strings.Join(terms, ","))
	n, err := strconv.Atoi(ingotSQL(t, ctx, s, q))
	require.NoError(t, err, "parse count from %s", table)
	return n
}

// objectBlobDigestsHex reads a committed object's body-blob digests
// (hex-encoded ciphertext multihashes) from ingot's reference index.
func objectBlobDigestsHex(t *testing.T, ctx context.Context, s *stack.Stack, bucket, key string) []string {
	t.Helper()
	q := fmt.Sprintf(`SELECT DISTINCT encode(digest,'hex') FROM ingot.blob_refs WHERE bucket = '%s' AND object_key = '%s'`, bucket, key)
	out := ingotSQL(t, ctx, s, q)
	var digests []string
	for _, line := range strings.Split(out, "\n") {
		if line != "" {
			digests = append(digests, line)
		}
	}
	require.NotEmpty(t, digests, "no blob_refs rows for %s/%s", bucket, key)
	return digests
}

// partBlobDigestsHex reads one uploaded part's stored blob digests from
// ingot's Postgres as hex — the form that round-trips SQL (the base58 twin,
// partBlobDigests, matches piri's log format instead). Capture BEFORE abort
// or supersede: both destroy the multipart_parts rows.
func partBlobDigestsHex(t *testing.T, ctx context.Context, s *stack.Stack, uploadID string, partNumber int32) []string {
	t.Helper()
	q := fmt.Sprintf(
		`SELECT encode(d, 'hex') FROM ingot.multipart_parts, unnest(blob_digests) AS d WHERE upload_id = '%s' AND part_number = %d`,
		uploadID, partNumber)
	out := ingotSQL(t, ctx, s, q)
	var digests []string
	for _, line := range strings.Split(out, "\n") {
		if line != "" {
			digests = append(digests, line)
		}
	}
	require.NotEmpty(t, digests, "no blob digests recorded for upload %s part %d", uploadID, partNumber)
	return digests
}

// forgeConfig is the roundtrip-helper config for a stack-deployed ingot,
// signing with the given hilt-issued tenant credentials.
func forgeConfig(endpoint, accessKey, secretKey string) ingottest.Config {
	return ingottest.Config{
		Endpoint:  endpoint,
		AccessKey: accessKey,
		SecretKey: secretKey,
		Region:    forgeRegion,
	}
}

// forgeS3Conf is the upstream-suite config for a stack-deployed ingot, for
// invoking versitygw cases directly.
func forgeS3Conf(endpoint, accessKey, secretKey string) *integration.S3Conf {
	return ingottest.NewS3Conf(forgeConfig(endpoint, accessKey, secretKey))
}

// forgeS3ConfVersioned is forgeS3Conf with the upstream suite's versioned
// mode on: teardown empties buckets via ListObjectVersions + per-version
// deletes (a plain DeleteObject on a versioned bucket only stacks delete
// markers). Used by the Versioning conformance categories.
func forgeS3ConfVersioned(endpoint, accessKey, secretKey string) *integration.S3Conf {
	cfg := forgeConfig(endpoint, accessKey, secretKey)
	cfg.VersioningEnabled = true
	return ingottest.NewS3Conf(cfg)
}

// waitHTTPOK polls url until it returns 2xx or the timeout elapses.
func waitHTTPOK(t *testing.T, url string, timeout time.Duration) {
	t.Helper()
	require.NoError(t, waitHealthy(url, timeout))
}

// waitHealthy polls url until it answers 2xx, or returns an error once
// timeout has passed.
func waitHealthy(url string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := http.Get(url)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode >= 200 && resp.StatusCode < 300 {
				return nil
			}
		}
		time.Sleep(time.Second)
	}
	return fmt.Errorf("%s not healthy after %s", url, timeout)
}

// hiltAllPermissions is every S3 permission hilt recognizes (its pkg/s3perm
// map). The conformance cases exercise the whole S3 surface, so the test
// tenant's access key carries them all.
var hiltAllPermissions = []string{
	"s3:GetObject",
	"s3:GetObjectVersion",
	"s3:GetObjectRetention",
	"s3:GetObjectLegalHold",
	"s3:ListBucket",
	"s3:ListBucketVersions",
	"s3:PutObject",
	"s3:PutObjectRetention",
	"s3:PutObjectLegalHold",
	"s3:DeleteObject",
	"s3:DeleteObjectVersion",
	"s3:CreateBucket",
	"s3:ListAllMyBuckets",
	"s3:DeleteBucket",
	// Multipart operations, first-class in hilt since fil-forge/hilt#35:
	// AbortMultipartUpload carries the blob.Abort + blob.Remove delegations
	// the abort leg invokes; the two List ops are catalog reads.
	"s3:AbortMultipartUpload",
	"s3:ListMultipartUploadParts",
	"s3:ListBucketMultipartUploads",
	// The bucket encryption configuration; removing it needs the write
	// permission.
	"s3:GetEncryptionConfiguration",
	"s3:PutEncryptionConfiguration",
	// The bucket configuration and object tag and attribute operations, each
	// of which hilt authorizes on its own permission.
	"s3:GetBucketLocation",
	"s3:GetBucketAcl",
	"s3:GetBucketCORS",
	"s3:PutBucketCORS",
	"s3:GetBucketPolicy",
	"s3:PutBucketPolicy",
	"s3:DeleteBucketPolicy",
	"s3:GetBucketPolicyStatus",
	"s3:GetBucketTagging",
	"s3:PutBucketTagging",
	"s3:GetBucketVersioning",
	"s3:PutBucketVersioning",
	"s3:GetBucketObjectLockConfiguration",
	"s3:PutBucketObjectLockConfiguration",
	"s3:GetObjectTagging",
	"s3:PutObjectTagging",
	"s3:DeleteObjectTagging",
	"s3:GetObjectAttributes",
	// A delete or retention write carrying x-amz-bypass-governance-retention
	// is priced on its own permission; the conformance suite clears
	// governance-locked versions when it tears a bucket down.
	"s3:BypassGovernanceRetention",
}

// hiltProvisionTenant provisions tenantID in hilt with an all-permission
// access key and returns the S3 credentials tests sign with. This is the
// forge-mode onboarding path: ingot no longer self-provisions a space (the
// login/space CLI is gone) — hilt owns tenancy, mints the tenant's did:plc
// space, registers it as a customer with the upload service, and issues the
// SigV4 keys ingot authorizes against via /s3/request/authorize.
//
// The Tenant API is reached with curl inside the hilt container (so no host
// port mapping is needed), authenticated with smelt's local-dev partner key.
// A tenant carries no region; each bucket binds to the region it is created
// in, which here is the provider region hilt's post_start hook registers
// ingot under (forgeRegion).
func hiltProvisionTenant(t *testing.T, ctx context.Context, s *stack.Stack, tenantID string) (accessKey, secretKey string) {
	t.Helper()
	accessKey, secretKey, err := hiltProvisionTenantErr(ctx, s, tenantID)
	require.NoError(t, err, "%v", err)
	t.Logf("hilt tenant %q provisioned; access key %s", tenantID, accessKey)
	return accessKey, secretKey
}

// hiltProvisionTenantErr is the error-returning core of hiltProvisionTenant:
// it provisions the tenant + an all-permission access key and returns the
// SigV4 credentials, or an error. Use this (not the t.Fatalf wrapper) from
// code that may run off the test's main goroutine — e.g. the s3tests runner's
// ProvisionCredential callback, where a Fatalf would be a data race and would
// not stop the test correctly.
func hiltProvisionTenantErr(ctx context.Context, s *stack.Stack, tenantID string) (accessKey, secretKey string, err error) {
	const partnerAuth = "Authorization: Bearer dev-partner-key"

	// PUT /tenants/{id} takes no body: a tenant is region-free, each bucket
	// binds to the region it is created in.
	if out, errOut, err := s.Exec(ctx, "hilt", "curl", "-sS", "-f", "-X", "PUT",
		"http://localhost:80/tenants/"+tenantID,
		"-H", partnerAuth); err != nil {
		return "", "", fmt.Errorf("hilt provision tenant %q: %w (stdout=%s stderr=%s)", tenantID, err, out, errOut)
	}

	keyReq, err := json.Marshal(map[string]any{
		"name":        "itest",
		"permissions": hiltAllPermissions,
	})
	if err != nil {
		return "", "", fmt.Errorf("marshal access-key request: %w", err)
	}
	out, errOut, err := s.Exec(ctx, "hilt", "curl", "-sS", "-f", "-X", "POST",
		"http://localhost:80/tenants/"+tenantID+"/access-keys",
		"-H", partnerAuth, "-H", "Content-Type: application/json",
		"-d", string(keyReq))
	if err != nil {
		return "", "", fmt.Errorf("hilt create access key for %q: %w (stdout=%s stderr=%s)", tenantID, err, out, errOut)
	}
	var created struct {
		AccessKeyID     string `json:"accessKeyId"`
		SecretAccessKey string `json:"secretAccessKey"`
	}
	if err := json.Unmarshal([]byte(out), &created); err != nil {
		return "", "", fmt.Errorf("parse access-key response %q: %w", out, err)
	}
	if created.AccessKeyID == "" || created.SecretAccessKey == "" {
		return "", "", fmt.Errorf("hilt returned incomplete credentials: %s", out)
	}
	return created.AccessKeyID, created.SecretAccessKey, nil
}

// uploadIntentSizes lists the blobs ingot has recorded and not yet released:
// hex digest to stored (envelope) byte count, from upload_intents. Diffing two
// listings around a write identifies the envelope(s) that write stored — the
// digest names the ciphertext, so it cannot be computed from the plaintext —
// whether or not their cached copies are still on disk.
func uploadIntentSizes(t *testing.T, ctx context.Context, s *stack.Stack) map[string]int64 {
	t.Helper()
	out := ingotSQL(t, ctx, s, `SELECT encode(digest,'hex') || ' ' || size FROM ingot.upload_intents`)
	sizes := map[string]int64{}
	for _, line := range strings.Split(out, "\n") {
		if line = strings.TrimSpace(line); line == "" {
			continue
		}
		hexDigest, size, ok := strings.Cut(line, " ")
		n, err := strconv.ParseInt(size, 10, 64)
		require.True(t, ok, "parse upload intent row %q", line)
		require.NoError(t, err, "parse upload intent row %q", line)
		sizes[hexDigest] = n
	}
	return sizes
}

// newIntentDigests returns the digests in after that are not in before.
func newIntentDigests(before, after map[string]int64) []string {
	var added []string
	for d := range after {
		if _, ok := before[d]; !ok {
			added = append(added, d)
		}
	}
	return added
}

// localBlobCount counts the body blobs in the ingot container's cache,
// ignoring in-progress temp files. Used to prove object bodies are cached by
// digest (the data-plane inversion), not journaled into the log.
func localBlobCount(t *testing.T, ctx context.Context, s *stack.Stack) int {
	t.Helper()
	out, errOut, err := s.Exec(ctx, "ingot", "sh", "-c",
		`find /data/cache -maxdepth 1 -type f ! -name '.tmp*' 2>/dev/null | wc -l`)
	require.NoError(t, err, "count cached blobs: %v (stderr=%s)", err, errOut)
	n, err := strconv.Atoi(strings.TrimSpace(out))
	require.NoError(t, err, "parse cached blob count %q", out)
	return n
}

// localBlobBytes sums the sizes of the body blobs in the ingot container's
// cache, ignoring in-progress temp files.
func localBlobBytes(t *testing.T, ctx context.Context, s *stack.Stack) int64 {
	t.Helper()
	out, errOut, err := s.Exec(ctx, "ingot", "sh", "-c",
		`find /data/cache -maxdepth 1 -type f ! -name '.tmp*' -printf '%s\n' 2>/dev/null`)
	require.NoError(t, err, "list cached blob sizes: %v (stderr=%s)", err, errOut)
	var total int64
	for _, line := range strings.Fields(out) {
		n, err := strconv.ParseInt(line, 10, 64)
		require.NoError(t, err, "parse cached blob size %q", line)
		total += n
	}
	return total
}

// localBlobPaths lists the body-blob files in the ingot container's cache
// (full paths, in-progress temp files excluded). Diffing two listings around
// a PUT identifies the envelope(s) that PUT cached — the filename is the
// ciphertext digest, so it cannot be computed from the plaintext.
func localBlobPaths(t *testing.T, ctx context.Context, s *stack.Stack) map[string]bool {
	t.Helper()
	out, errOut, err := s.Exec(ctx, "ingot", "sh", "-c",
		`find /data/cache -maxdepth 1 -type f ! -name '.tmp*' 2>/dev/null`)
	require.NoError(t, err, "list cached blobs: %v (stderr=%s)", err, errOut)
	paths := map[string]bool{}
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		if line != "" {
			paths[line] = true
		}
	}
	return paths
}

// newLocalPaths returns the paths in after that are not in before.
func newLocalPaths(before, after map[string]bool) []string {
	var added []string
	for p := range after {
		if !before[p] {
			added = append(added, p)
		}
	}
	return added
}

// corruptLocalFileTail overwrites 16 bytes of the cached envelope at path,
// tailOffset bytes from its end, with zeros — a byte-level tamper inside the
// final ciphertext chunk (the envelope's tail is STREAM ciphertext; 16
// random bytes are all-zero with probability 2^-128). Fails if the file
// content did not change.
func corruptLocalFileTail(t *testing.T, ctx context.Context, s *stack.Stack, path string, tailOffset int64) {
	t.Helper()
	script := fmt.Sprintf(`
		f=%q
		size=$(wc -c < "$f")
		before=$(md5sum "$f")
		dd if=/dev/zero of="$f" bs=1 seek=$((size-%d)) count=16 conv=notrunc 2>/dev/null
		after=$(md5sum "$f")
		[ "$before" != "$after" ] || { echo "file unchanged" >&2; exit 1; }
	`, path, tailOffset)
	out, errOut, err := s.Exec(ctx, "ingot", "sh", "-c", script)
	require.NoError(t, err, "corrupt cached file %s: %v (stdout=%s stderr=%s)", path, err, out, errOut)
}

// sha256Digest is the sha2-256 multihash of a sha256 sum.
func sha256Digest(t *testing.T, sum [32]byte) mh.Multihash {
	t.Helper()
	digest, err := mh.Encode(sum[:], mh.SHA2_256)
	require.NoError(t, err, "encode multihash")
	return digest
}

// hexDigest decodes a multihash from the hex form the Postgres helpers
// return.
func hexDigest(t *testing.T, hexMH string) mh.Multihash {
	t.Helper()
	digest, err := hex.DecodeString(hexMH)
	require.NoError(t, err, "decode digest %q", hexMH)
	return digest
}

// piriBlobPath is where piri-0 keeps the blob with this digest. The stack
// runs piri on its filesystem backend: the PDP store is a flatfs store under
// /data/piri/pdp/datastore with NextToLast(2) sharding, keyed by the
// lowercase base32 multihash without the multibase prefix. Piri verifies (or
// computes) the digest from the uploaded body and its settle task moves the
// file to this key — so the file existing means piri holds exactly the bytes
// that hash to digest.
func piriBlobPath(t *testing.T, digest mh.Multihash) string {
	t.Helper()
	b32, err := multibase.Encode(multibase.Base32, digest)
	require.NoError(t, err, "encode base32")
	key := b32[1:]
	return fmt.Sprintf("/data/piri/pdp/datastore/%s/%s.data", key[len(key)-3:len(key)-1], key)
}

// piriHoldsBlob reports whether the file at piriBlobPath(digest) exists
// right now. Settle runs after /blob/accept returns, so a positive check
// needs waitForPiriBlob; this one-shot form is for asserting absence once
// the blob that was uploaded has been seen.
func piriHoldsBlob(t *testing.T, ctx context.Context, s *stack.Stack, digest mh.Multihash) bool {
	t.Helper()
	path := piriBlobPath(t, digest)
	out, errOut, err := s.Exec(ctx, "piri-0", "sh", "-c", fmt.Sprintf(`test -f %q && echo yes || echo no`, path))
	require.NoError(t, err, "stat piri blob %s: %v (stderr=%s)", path, err, errOut)
	return strings.TrimSpace(out) == "yes"
}

// waitForPiriBlob polls until piri-0 holds the blob with this digest, or
// fails the test after timeout.
func waitForPiriBlob(t *testing.T, ctx context.Context, s *stack.Stack, digest mh.Multihash, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if piriHoldsBlob(t, ctx, s, digest) {
			return
		}
		select {
		case <-ctx.Done():
			require.FailNow(t, "context done waiting for piri blob", "%s: %v", digest.HexString(), ctx.Err())
		case <-time.After(time.Second):
		}
	}
	require.FailNow(t, "piri-0 never held blob", "%s within %s", digest.HexString(), timeout)
}

// waitForPiriLog polls piri-0's container logs until substr appears.
func waitForPiriLog(t *testing.T, ctx context.Context, s *stack.Stack, substr string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		logs, err := s.Logs(ctx, "piri-0")
		if err == nil && strings.Contains(logs, substr) {
			return
		}
		select {
		case <-ctx.Done():
			require.FailNow(t, "context done waiting for piri log", "%q: %v", substr, ctx.Err())
		case <-time.After(2 * time.Second):
		}
	}
	require.FailNow(t, "piri-0 logs never contained the line", "%q within %s", substr, timeout)
}

// --- raw-SDK helpers for the scenario tests (ported from the old
// in-process suite; same construction the upstream integration cases use) ---

func sdkClient(conf *integration.S3Conf) *s3.Client {
	return conf.GetClient()
}

// bigObjectClient is sdkClient minus the upstream suite's short per-request
// HTTP timeout, for requests that stream gigabytes before any response
// headers arrive (the 5 GiB max-part test). Same path-style addressing and
// single-attempt retry policy as forgeS3Conf.
func bigObjectClient(t *testing.T, endpoint, accessKey, secretKey string) *s3.Client {
	t.Helper()
	cfg, err := awsconfig.LoadDefaultConfig(context.Background(),
		awsconfig.WithRegion(forgeRegion),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(accessKey, secretKey, "")),
		awsconfig.WithHTTPClient(&http.Client{}), // no Timeout: cancellation is the test context's job
		awsconfig.WithRetryMaxAttempts(1),
	)
	require.NoError(t, err, "load aws config")
	return s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(endpoint)
		o.UsePathStyle = true
	})
}

func quotedMD5(b []byte) string {
	sum := md5.Sum(b)
	return `"` + hex.EncodeToString(sum[:]) + `"`
}

// patternBytes returns n deterministic bytes — a cheap way to make a payload
// whose every byte position is verifiable after a round trip. The (i>>16) term
// mixes in the 64 KiB-blob index so each coarse-split blob has distinct content
// (a purely position-linear pattern would make equal-length blobs identical and
// dedup them).
func patternBytes(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = patternByteAt(int64(i))
	}
	return b
}

// patternByteAt is patternBytes' formula at a single index, for payloads too
// large to materialize (patternReader) and for spot-checking ranges of them
// (patternRange) without holding the whole object.
func patternByteAt(i int64) byte {
	return byte(i*31 + 7 + (i>>16)*101)
}

// patternRange returns the pattern's bytes for the inclusive range
// [start, end] — the expected body of a ranged GET against a pattern object.
func patternRange(start, end int64) []byte {
	b := make([]byte, end-start+1)
	for i := range b {
		b[i] = patternByteAt(start + int64(i))
	}
	return b
}

// patternReader streams size bytes of the pattern without allocating them.
// It is seekable so the AWS SDK can rewind it for signing and retries.
type patternReader struct {
	off, size int64
}

func newPatternReader(size int64) *patternReader { return &patternReader{size: size} }

func (r *patternReader) Read(p []byte) (int, error) {
	if r.off >= r.size {
		return 0, io.EOF
	}
	n := int64(len(p))
	if rem := r.size - r.off; rem < n {
		n = rem
	}
	for i := int64(0); i < n; i++ {
		p[i] = patternByteAt(r.off + i)
	}
	r.off += n
	return int(n), nil
}

func (r *patternReader) Seek(offset int64, whence int) (int64, error) {
	var abs int64
	switch whence {
	case io.SeekStart:
		abs = offset
	case io.SeekCurrent:
		abs = r.off + offset
	case io.SeekEnd:
		abs = r.size + offset
	default:
		return 0, fmt.Errorf("patternReader.Seek: invalid whence %d", whence)
	}
	if abs < 0 {
		return 0, fmt.Errorf("patternReader.Seek: negative position %d", abs)
	}
	r.off = abs
	return abs, nil
}

func getBody(t *testing.T, ctx context.Context, cl *s3.Client, bucket, key, rangeHdr string) []byte {
	t.Helper()
	in := &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	if rangeHdr != "" {
		in.Range = aws.String(rangeHdr)
	}
	out, err := cl.GetObject(ctx, in)
	require.NoError(t, err, "GetObject %s (range %q)", key, rangeHdr)
	defer out.Body.Close()
	b, err := io.ReadAll(out.Body)
	require.NoError(t, err, "read body %s", key)
	return b
}

// apiErrorOf returns the S3 error code and HTTP status of an SDK error, or
// fails the test when err is nil or carries no HTTP response. A HEAD's error
// has no body, so its code is whatever the SDK invents; assert the status for
// those.
func apiErrorOf(t *testing.T, err error) (code string, status int) {
	t.Helper()
	require.Error(t, err, "request succeeded, want an S3 error")
	var respErr *awshttp.ResponseError
	require.ErrorAs(t, err, &respErr, "no HTTP response in error")
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		code = apiErr.ErrorCode()
	}
	return code, respErr.HTTPStatusCode()
}
