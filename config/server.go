package config

import (
	"time"

	"github.com/fil-forge/versitygw/auth"
)

// ServerConfig captures the user-facing knobs of an ingot S3 listener.
// New() applies defaults for any zero-valued knobs. SealAge is in
// time.Duration form because callers parse the string config field
// once before constructing the server.
type ServerConfig struct {
	// Addr is the host:port to bind the S3 listener to. Required.
	Addr string

	// DataDir is where the log writes its segments dir; the caller
	// is responsible for creating this directory before calling New.
	// Required.
	DataDir string

	// Region is the AWS region advertised over sigv4. Defaults to
	// "us-east-1".
	Region string

	// MaxBlobSize is the blob ceiling for new objects, in bytes.
	// 0 → bucket.DefaultMaxBlobSize.
	MaxBlobSize int64
	// StripeK and StripeM are the scheme setting: the Reed-Solomon data and
	// parity piece counts the region's bodies are coded with. Both 0, the
	// region does not code.
	StripeK, StripeM int
	// StripeCellCap is the largest cell of a coded stripe chunk, in bytes.
	// 0 → erasure.DefaultCellCap.
	StripeCellCap int64

	// RequireHybridTenantKey refuses writes for a tenant whose wrap key is
	// not the hybrid post-quantum MLKEM1024-P384 key
	// (tenantkey.require_hybrid). New applies it to ServerDeps.TenantKeys,
	// whichever source the host supplies.
	RequireHybridTenantKey bool

	// MultipartRehashBudget bounds the bytes CompleteMultipartUpload re-reads
	// for parts hashed at a wrong assumed offset. 0 → s3frontend default.
	MultipartRehashBudget int64

	// Catalog plane seal threshold, ship gate, and retention. Zero
	// SealBytes/SealAge pick logstore defaults (64 MiB / 5 s); zero Retain → 6
	// (ignored for a non-shipping plane, which is retained indefinitely).
	SealBytesCatalog int64
	SealAgeCatalog   time.Duration
	ShipCatalog      bool
	RetainCatalog    int

	// MaxConnections / MaxRequests configure versitygw's hard
	// concurrency limit. Zero is unsafe (yields 503 SlowDown on every
	// request), so New substitutes a sensible default.
	MaxConnections int
	MaxRequests    int

	// MultipartSessionTTL bounds multipart uploads: an upload still open this
	// long after its creation is aborted (releasing its parked parts), and a
	// completed one, kept so a repeated Complete gets the same answer, is
	// reaped this long after its Complete. Zero → default 7 days; negative →
	// neither.
	MultipartSessionTTL time.Duration

	// CompleteMultipartKeepalive is the interval between the newlines a
	// CompleteMultipartUpload's response sends once it has committed to
	// 200 OK, until the result is ready. Config.ServerConfig() applies the
	// 5s default; zero here turns the keepalive off.
	CompleteMultipartKeepalive time.Duration

	// ReleaseGrace delays each blob release this long past the drop of its
	// last reference claim, so in-flight readers of the prior catalog root
	// finish first; a reader still streaming when it ends fails at its next
	// blob. Config.ServerConfig() applies the 60s default; zero here
	// means releases are due immediately.
	ReleaseGrace time.Duration

	// BatchCommits lands the commits queued on a busy bucket together
	// (Config.BatchCommits).
	BatchCommits bool

	// UsageReportInterval is how often usage counts are reported to the auth
	// service. Config.ServerConfig() applies the 10m default; zero here
	// takes it too.
	UsageReportInterval time.Duration

	// LocalBlobMaxBytes is the byte budget for the cache, writes in progress
	// included, enforced by the local blob sweeper; zero means no budget.
	// CacheTTL is how long a blob stays cached after it was cached or last
	// read; zero → 1h. LocalBlobOrphanAge is the age at which the sweeper
	// deletes a write's unfinished temporary file; zero → 24h. Config.ServerConfig() applies the defaults documented on
	// Config.
	LocalBlobMaxBytes  int64
	CacheTTL           time.Duration
	LocalBlobOrphanAge time.Duration
	// DropAcceptedBodies removes each body's local copy as soon as the
	// provider has accepted it (Config.CacheWrites false).
	DropAcceptedBodies bool
	// CacheWriteRate and CacheWriteBurst limit the bytes copied into the
	// cache as bodies stream: a token bucket refilled at CacheWriteRate bytes
	// a second up to CacheWriteBurst bytes. A blob the bucket cannot cover
	// keeps no copy. A zero rate copies every blob. Config.ServerConfig()
	// applies the burst's default.
	CacheWriteRate  int64
	CacheWriteBurst int64

	// CORSConfig is the S3 CORS configuration the backend reports for
	// every bucket, rendered from Config.CORSAllowedOrigins by
	// internal/cors. Nil disables CORS entirely (the default).
	CORSConfig *auth.CORSConfiguration

	// AllowNoneEncryption lets PutBucketEncryption set a bucket's default
	// encryption to "none" (Config.Encryption.AllowNone).
	AllowNoneEncryption bool
}
