package config

import (
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	blobcmds "github.com/fil-forge/libforge/commands/blob"
	"github.com/fil-forge/libforge/erasure"
	"github.com/fil-forge/ucantone/did"
	"github.com/filecoin-project/go-fee/aesstream"
	"github.com/spf13/viper"
	"go.uber.org/multierr"

	"github.com/fil-forge/ingot/blockstore"
	"github.com/fil-forge/ingot/bucket"
	"github.com/fil-forge/ingot/internal/blobhttp"
	"github.com/fil-forge/ingot/internal/cors"
)

// Config is ingot's own configuration.
type Config struct {
	// Enabled toggles the fx module; when false Module is an empty option so
	// the module is safe to always include in a host's app graph.
	Enabled bool `mapstructure:"enabled" yaml:"enabled"`
	// Addr is the host:port to bind the S3 listener to.
	Addr string `mapstructure:"addr" yaml:"addr"`
	// DataDir is where the log writes its segments dir and the space key lives.
	DataDir string `mapstructure:"data_dir" yaml:"data_dir"`
	// Region is the AWS region advertised over sigv4 (default "us-east-1").
	Region string `mapstructure:"region" yaml:"region"`
	// MaxBlobSize is the blob ceiling for new objects, in bytes (0 -> the
	// default, bucket.DefaultMaxBlobSize: the largest split whose encrypted
	// envelope fits piri's ~254 MiB piece cap). An object larger than this is
	// coarsely split into ≤ max blobs. Validate rejects values whose envelope
	// a default-configured piri would refuse, and values under MinMaxBlobSize.
	MaxBlobSize int64 `mapstructure:"max_blob_size" yaml:"max_blob_size"`
	// StripeK and StripeM are the region's scheme setting: the Reed-Solomon
	// data and parity piece counts. Set, the region codes: it stores bodies
	// as erasure coding stripes through /stripe/add in place of /blob/add,
	// coded when a stripe chunk is 5 MiB or more and as three full copies
	// otherwise. Both 0 (the default), bodies are stored as blobs. Validate wants both or neither, at most 256 pieces,
	// and a max_blob_size of 5 MiB or more, so that a copy fits one blob.
	StripeK int `mapstructure:"stripe_k" yaml:"stripe_k"`
	StripeM int `mapstructure:"stripe_m" yaml:"stripe_m"`
	// StripeCellCap is the largest cell a coded stripe chunk is dealt out in,
	// in bytes (0 -> erasure.DefaultCellCap, 1 MiB). A larger cell keeps
	// more reads within one piece, and the encoder holds a row of
	// stripe_k + stripe_m cells for each upload.
	StripeCellCap int64 `mapstructure:"stripe_cell_cap" yaml:"stripe_cell_cap"`

	// MultipartRehashBudget bounds the bytes CompleteMultipartUpload re-reads
	// to hash non-final parts that were hashed at a wrong assumed offset
	// (variable-size parts uploaded out of order; 0 -> the default, one
	// maximum part: 5 GiB). The final part, the one straggler a uniform
	// upload produces, is always re-hashed. A completion that would need
	// more re-reading is refused (InvalidPartLayout) rather than stall; the
	// budget bounds how long Complete may spend reading parts back.
	MultipartRehashBudget int64 `mapstructure:"multipart_rehash_budget" yaml:"multipart_rehash_budget"`
	// CORSAllowedOrigins lists the browser origins the S3 listener answers
	// CORS for by default. Each entry is an exact origin
	// ("https://app.example"), a wildcard origin ("https://*.dev.example" —
	// one '*' standing for any run of characters, S3's own matching), or
	// the lone "*" (any origin — avoid outside development). Empty disables
	// CORS by default (the default).
	//
	// The list is rendered into an S3 CORS configuration document that
	// every bucket reports until PutBucketCors stores one of the bucket's
	// own, which replaces it for that bucket (docs/s3-cors.md). The
	// document is what drives versitygw's CORS middlewares and preflight
	// handler. Two consequences worth knowing:
	// a matched origin is answered with Access-Control-Allow-Credentials:
	// true (AWS behaviour — harmless here because ingot authenticates the
	// Authorization header and presigned URLs, never cookies), and the
	// service-level routes (ListBuckets, "GET /") are not covered, so
	// cross-origin bucket listing is unsupported.
	CORSAllowedOrigins []string `mapstructure:"cors_allowed_origins" yaml:"cors_allowed_origins"`
	// SealBytes / SealAge / Retain tune every bucket's catalog log (zero ->
	// logstore defaults; catalog_plane overrides them): when a segment seals
	// and how many shipped segments stay on disk. Object bodies are not in
	// the log; local_blob_max_bytes bounds their local storage.
	SealBytes int64  `mapstructure:"seal_bytes" yaml:"seal_bytes"`
	SealAge   string `mapstructure:"seal_age" yaml:"seal_age"`
	Retain    int    `mapstructure:"retain" yaml:"retain"`
	// ReadCacheBytes bounds the in-memory cache of catalog blocks: those read
	// from the network, those read from the local catalog log, and those a
	// commit appends. 0 -> default (256 MiB); negative -> disabled.
	ReadCacheBytes int64 `mapstructure:"read_cache_bytes" yaml:"read_cache_bytes"`
	// BlobMaxIdleConnsPerHost is how many idle connections the blob client
	// keeps to each host, that is to each storage provider's hostname, for
	// later transfers to reuse instead of opening a new TCP connection and
	// TLS session (Go's http.Transport.MaxIdleConnsPerHost). The blob PUTs
	// and the retrieval GETs share the client and its idle connections. A
	// transfer beyond the limit closes its connection when it finishes; it
	// does not limit concurrent transfers. Set it near the peak number of
	// concurrent PUTs and GETs to one host. 0 -> default (blobhttp.DefaultMaxIdleConnsPerHost, 32);
	// negative is an error.
	BlobMaxIdleConnsPerHost int `mapstructure:"blob_max_idle_conns_per_host" yaml:"blob_max_idle_conns_per_host"`
	// BlobRoutes sends blob transfers for a storage provider's origin to
	// another address: the PUTs and the retrieval GETs for `origin` go to
	// `target`, with the path, query and Host header unchanged. A gateway on
	// the provider's own host or private network can then reach it directly
	// and skip the proxy that serves its public name. Both are a scheme and
	// host, such as https://storage.example.com and http://storage:3000. With an
	// http target the transfer is not encrypted, so use one only on a network
	// you trust. Empty sends every transfer to the provider's own URL.
	BlobRoutes []blobhttp.Route `mapstructure:"blob_routes" yaml:"blob_routes"`
	// UploadServiceURL / UploadServiceDID address the Forge upload service
	// (sprue): the control-plane peer ingot invokes /blob/add, /ucan/conclude,
	// and /index/add against as a guppy-style edge client.
	UploadServiceURL string `mapstructure:"upload_service_url" yaml:"upload_service_url"`
	UploadServiceDID string `mapstructure:"upload_service_did" yaml:"upload_service_did"`
	// UploadReceiptsURL is the receipts-polling base URL. Optional; defaults to
	// UploadServiceURL + "/receipt/".
	UploadReceiptsURL string `mapstructure:"upload_receipts_url" yaml:"upload_receipts_url"`
	// TokenStoreDir is where login-derived delegations persist (tokens.cbor).
	// Optional; defaults to DataDir.
	TokenStoreDir string `mapstructure:"token_store_dir" yaml:"token_store_dir"`
	// AuthServiceURL / AuthServiceDID address the S3 authorization service:
	// the UCAN RPC service that ingot invokes /s3/request/authorize and
	// /s3/bucket/* against (see the Forge S3 tenant-management RFC). AKA Hilt.
	AuthServiceURL string `mapstructure:"auth_service_url" yaml:"auth_service_url"`
	AuthServiceDID string `mapstructure:"auth_service_did" yaml:"auth_service_did"`
	// AuthServiceProofs supplies the Hilt→Ingot delegation chains the hilt client
	// attaches to its invocations: either a path to a file containing a UCAN
	// container of proofs, or the string-encoded UCAN container itself.
	// Required whenever AuthServiceURL is set. Hilt rejects unproven
	// invocations, so an ingot started without them accepts connections and
	// then fails every S3 request; startup refuses instead.
	AuthServiceProofs string `mapstructure:"auth_service_proofs" yaml:"auth_service_proofs"`
	// RevocationServiceURL / RevocationServiceDID address the UCAN revocation
	// service (Swarf): ingot subscribes to its revocation firehose so that
	// Hilt's access-key deletions (published as UCAN revocations) clear the
	// per-key authorization caches. Optional; when unset the firehose consumer
	// is not started and cache entries age out on their own TTLs. Set both or
	// neither.
	RevocationServiceURL string `mapstructure:"revocation_service_url" yaml:"revocation_service_url"`
	RevocationServiceDID string `mapstructure:"revocation_service_did" yaml:"revocation_service_did"`

	// MultipartSessionTTL bounds multipart uploads (Go duration string,
	// e.g. "168h"): an upload still open this long after its creation is
	// aborted and its parts released, and a completed one is reaped this long
	// after its Complete. Empty → default 7 days; a negative duration
	// disables both. A part keeps no local copy once it parks on its
	// provider, so Complete relies on the provider keeping the parked
	// allocation: an upload completed after the provider has expired it
	// fails, and the client must upload those parts again. Keep it well under
	// how long the provider keeps parked allocations.
	MultipartSessionTTL string `mapstructure:"multipart_session_ttl" yaml:"multipart_session_ttl"`

	// CompleteMultipartKeepalive keeps a slow CompleteMultipartUpload's
	// connection alive, as S3 does (Go duration string): the response
	// commits to 200 OK, with the version id, once the completion has
	// validated the request, then sends a newline at this interval until the
	// result ends the body. A client's read timeout (60 s for the AWS CLI)
	// would otherwise abandon a completion that goes on to commit.
	// Empty → default 5s; a negative duration turns it off, and a Complete
	// then answers only when it finishes.
	CompleteMultipartKeepalive string `mapstructure:"complete_multipart_keepalive" yaml:"complete_multipart_keepalive"`

	// ReleaseGrace delays each blob release (crypto-shred + location delete +
	// network remove + local-copy removal) this long past the drop of its
	// last reference claim (Go duration string), so in-flight readers holding
	// the prior catalog root finish first. It bounds how long such a reader
	// may take: a GET, or a copy reading the object as its source, still
	// streaming a deleted or overwritten object once the grace has passed
	// fails when it reaches a blob it has not yet opened.
	// Empty → default 60s; a negative duration makes releases due
	// immediately.
	ReleaseGrace string `mapstructure:"release_grace" yaml:"release_grace"`

	// BatchCommits lands the commits queued on a busy bucket together, in
	// one append to its catalog log and one set of writes. A commit that
	// finds its bucket idle still runs in its own request. Off by default.
	// It pays when a commit's time is mostly its append and commits queue
	// behind each other; ingot.bucket.commit.duration shows a commit's time
	// with its wait, either way.
	BatchCommits bool `mapstructure:"batch_commits" yaml:"batch_commits"`

	// UsageReportInterval is how often the gateway reports its usage counts
	// to the auth service (Go duration string): the bytes of object data
	// GetObject sent to clients from each bucket in each hour. A report
	// carries every count that has changed since the service last
	// acknowledged it, the hour in progress included, so this is how far
	// behind the service's egress figures run. Empty → default 10m; it must
	// be positive.
	UsageReportInterval string `mapstructure:"usage_report_interval" yaml:"usage_report_interval"`

	// LocalBlobMaxBytes is the byte budget for local blob storage: the cache
	// (<data_dir>/cache: copies of bodies the provider holds, and writes in
	// progress, counted as their bytes land). It does not cover the catalog
	// log. A
	// sweeper checks it every 30 seconds and evicts cached blobs, the least
	// recently cached or read first, down to 90% of the budget; reads of an
	// evicted blob go to the provider. Usage can exceed the budget by ingest rate × 30 seconds
	// between sweeps, and by files that must stay (writes in progress, and
	// orphans younger than LocalBlobOrphanAge). 0 → no budget (the default); negative
	// is an error.
	LocalBlobMaxBytes int64 `mapstructure:"local_blob_max_bytes" yaml:"local_blob_max_bytes"`
	// CacheTTL is how long a blob stays in the cache (Go duration string)
	// after it was cached or last read, unless the budget evicts it first. A
	// read extends it only once less than half is left, so most reads cost
	// nothing. Empty → default 1h; zero or negative is an error (set
	// cache_writes to false to cache nothing).
	CacheTTL string `mapstructure:"cache_ttl" yaml:"cache_ttl"`
	// LocalBlobOrphanAge is the age (file modification time) at which the
	// sweeper deletes a .tmp-* file in the cache (Go duration string), hourly,
	// whether or not a budget is set. It must exceed the longest time one
	// request body takes to stream: the server sets no body read timeout, and
	// a body still streaming past it loses its local copy, so it is not
	// cached. Empty →
	// default 24h; under 1h is an error.
	LocalBlobOrphanAge string `mapstructure:"local_blob_orphan_age" yaml:"local_blob_orphan_age"`
	// ReadFirstByteTimeout is how long a storage node may take to send the
	// first byte of a read, and ReadStallTimeout how long it may then pause
	// (Go duration strings), before the read moves on to the blob's or
	// piece's next location and the node is skipped for the rest of the
	// request. Empty → 5s and 15s.
	ReadFirstByteTimeout string `mapstructure:"read_first_byte_timeout" yaml:"read_first_byte_timeout"`
	ReadStallTimeout     string `mapstructure:"read_stall_timeout" yaml:"read_stall_timeout"`
	// CacheWrites moves each body's local copy into the cache once the
	// provider has accepted it, so a read soon after a write is served from
	// local disk. false drops the copy at once: local disk then holds only
	// bodies still being written or uploaded, and every read goes to the
	// provider. A pointer, so an explicit false is distinguishable from unset
	// (true).
	CacheWrites *bool `mapstructure:"cache_writes" yaml:"cache_writes"`
	// CacheWriteRate limits the bytes a second written into the cache's
	// copies of bodies as they stream (a token bucket, node-wide). A blob is
	// copied only if the bucket holds its stored size, which the copy takes;
	// otherwise it is not cached, its reads go to the provider, and its PUT
	// goes on unaffected. Set it below the cache disk's sustained write rate
	// (say 70-80% of it), so a PUT never waits on the disk. 0 (the default)
	// copies every blob; negative is an error.
	CacheWriteRate int64 `mapstructure:"cache_write_rate" yaml:"cache_write_rate"`
	// CacheWriteBurst is the most bytes the cache write limit admits at once
	// (the bucket's size), in bytes. It must be at least the largest blob a
	// write stores (max_blob_size and its encryption envelope), or that blob
	// could never be copied. Keep it under the bytes the filesystem buffers
	// before it delays writes, less what it buffers before it starts writing
	// back (on ZFS, 40% of zfs_dirty_data_max). 0 → DefaultCacheWriteBurst;
	// negative is an error. Unused while CacheWriteRate is 0 or cache_writes is
	// false.
	CacheWriteBurst int64 `mapstructure:"cache_write_burst" yaml:"cache_write_burst"`

	// CatalogPlane overrides the catalog logstore pipeline knobs. Any field
	// left zero/unset falls back to the top-level SealBytes / SealAge / Retain
	// (and Ship defaults to true) — e.g. to configure the catalog never to ship.
	// A catalog that never ships also keeps every block in Postgres's catalog
	// journal for good, which grows with the catalog.
	CatalogPlane PlaneSettings `mapstructure:"catalog_plane" yaml:"catalog_plane"`

	// RegionKey selects and configures the region CEK wrap provider
	// (regionkey.Provider): the component that wraps each object's
	// content-encryption key under the region KEK for the read path (the
	// FilOne encryption design's region wrap). Required: the provider choice
	// (openbao in production, inprocess for tests/dev) is configuration, but
	// bucket encryption is not optional.
	RegionKey RegionKeyConfig `mapstructure:"regionkey" yaml:"regionkey"`

	// TenantKey configures resolution of the tenant wrap key (tenantkey): the
	// key (X25519, or hybrid MLKEM1024-P384), published in each tenant's
	// did:plc document, that every stored object is encrypted to as the FEE
	// tenant recipient. Required: writes fail without a recipient.
	TenantKey TenantKeyConfig `mapstructure:"tenantkey" yaml:"tenantkey"`

	// Encryption sets which bucket encryption modes a tenant may select
	// through the S3 bucket-encryption API (PutBucketEncryption).
	Encryption EncryptionConfig `mapstructure:"encryption" yaml:"encryption"`

	TaskWorkers TaskWorkerConfig `mapstructure:"task_workers" yaml:"task_workers"`

	// LogLevel is the zap level (debug|info|warn|error).
	LogLevel string `mapstructure:"log_level" yaml:"log_level"`
	// PprofAddr is the host:port of a separate listener the daemon serves
	// Go's net/http/pprof handlers on. Empty (the default) disables it. The
	// host must be a loopback one: profiles expose stack traces and memory
	// contents. Only `ingot serve` reads it; a library host runs its own.
	PprofAddr string `mapstructure:"pprof_addr" yaml:"pprof_addr"`
	// PostgresDSN is the registry/meta database.
	PostgresDSN string `mapstructure:"postgres_dsn" yaml:"postgres_dsn"`
	// Identity holds the agent (service) identity key.
	Identity IdentityConfig `mapstructure:"identity" yaml:"identity"`
}

// PlaneSettings are the catalog plane's logstore overrides.
// Zero-valued fields fall back to the top-level Config defaults; Ship is
// a pointer so an explicit `ship: false` is distinguishable from unset
// (which defaults to shipping).
type PlaneSettings struct {
	SealBytes int64  `mapstructure:"seal_bytes" yaml:"seal_bytes"`
	SealAge   string `mapstructure:"seal_age" yaml:"seal_age"`
	Ship      *bool  `mapstructure:"ship" yaml:"ship"`
	Retain    int    `mapstructure:"retain" yaml:"retain"`
}

// DefaultRegion is the region the gateway advertises when Region is unset.
const DefaultRegion = "us-east-1"

// defaultReadCacheBytes is the block cache budget when ReadCacheBytes is 0.
const defaultReadCacheBytes int64 = 256 << 20

// DefaultCacheWriteBurst is the cache write limit's burst when
// CacheWriteBurst is 0: 1 GiB.
const DefaultCacheWriteBurst int64 = 1 << 30

// envelopeHeaderBudget bounds a blob's FEE envelope header: budgeted
// generously, since a hybrid HPKE recipient's header is ~1.9 KB.
const envelopeHeaderBudget = 8 << 10

// maxStoredBlobSize is the most bytes one blob of at most maxBlobSize
// plaintext bytes (0 → bucket.DefaultMaxBlobSize) can store: its FEE
// envelope, per-chunk GCM tags plus the header. A plaintext blob stores less.
func maxStoredBlobSize(maxBlobSize int64) int64 {
	if maxBlobSize <= 0 {
		maxBlobSize = bucket.DefaultMaxBlobSize
	}
	return aesstream.EncryptedSize(maxBlobSize, aesstream.DefaultChunkSize) + envelopeHeaderBudget
}

// readCacheBytes resolves the configured block cache budget: 0 picks the
// default, a negative value disables caching.
func ResolveReadCacheBytes(n int64) int64 {
	switch {
	case n == 0:
		return defaultReadCacheBytes
	case n < 0:
		return 0
	default:
		return n
	}
}

// ServerConfig derives the low-level ServerConfig from c, parsing SealAge once.
// It is the single mapping site between the host-facing Config and the
// constructor-facing ServerConfig (used by the fx module and available to
// non-fx callers that want the same defaults).
func (c Config) ServerConfig() (ServerConfig, error) {
	catAge, err := planeSealAge(c.CatalogPlane.SealAge, c.SealAge)
	if err != nil {
		return ServerConfig{}, err
	}
	var mpTTL time.Duration
	if c.MultipartSessionTTL != "" {
		mpTTL, err = time.ParseDuration(c.MultipartSessionTTL)
		if err != nil {
			return ServerConfig{}, fmt.Errorf("ingot: parse multipart_session_ttl %q: %w", c.MultipartSessionTTL, err)
		}
	}
	mpKeepalive := 5 * time.Second
	if c.CompleteMultipartKeepalive != "" {
		mpKeepalive, err = time.ParseDuration(c.CompleteMultipartKeepalive)
		if err != nil {
			return ServerConfig{}, fmt.Errorf("ingot: parse complete_multipart_keepalive %q: %w", c.CompleteMultipartKeepalive, err)
		}
		if mpKeepalive < 0 {
			mpKeepalive = 0
		}
	}
	releaseGrace := 60 * time.Second
	if c.ReleaseGrace != "" {
		releaseGrace, err = time.ParseDuration(c.ReleaseGrace)
		if err != nil {
			return ServerConfig{}, fmt.Errorf("ingot: parse release_grace %q: %w", c.ReleaseGrace, err)
		}
		if releaseGrace < 0 {
			releaseGrace = 0
		}
	}
	usageReportInterval, err := parseDurationKnob("usage_report_interval", c.UsageReportInterval, 10*time.Minute)
	if err != nil {
		return ServerConfig{}, err
	}
	if usageReportInterval == 0 {
		return ServerConfig{}, fmt.Errorf("ingot: usage_report_interval %q: must be positive", c.UsageReportInterval)
	}
	cacheTTL, err := parseDurationKnob("cache_ttl", c.CacheTTL, time.Hour)
	if err != nil {
		return ServerConfig{}, err
	}
	if cacheTTL == 0 {
		return ServerConfig{}, fmt.Errorf("ingot: cache_ttl %q: must be positive (set cache_writes to false to cache nothing)", c.CacheTTL)
	}
	localBlobOrphanAge, err := parseDurationKnob("local_blob_orphan_age", c.LocalBlobOrphanAge, 24*time.Hour)
	if err != nil {
		return ServerConfig{}, err
	}
	if localBlobOrphanAge < time.Hour {
		return ServerConfig{}, fmt.Errorf("ingot: local_blob_orphan_age %q: must be at least 1h, longer than any request body takes to stream", c.LocalBlobOrphanAge)
	}
	if c.LocalBlobMaxBytes < 0 {
		return ServerConfig{}, fmt.Errorf("ingot: local_blob_max_bytes %d: must not be negative (0 means no budget)", c.LocalBlobMaxBytes)
	}
	if c.CacheWriteRate < 0 {
		return ServerConfig{}, fmt.Errorf("ingot: cache_write_rate %d: must not be negative (0 means every blob is copied)", c.CacheWriteRate)
	}
	if c.CacheWriteBurst < 0 {
		return ServerConfig{}, fmt.Errorf("ingot: cache_write_burst %d: must not be negative (0 means the default %d)", c.CacheWriteBurst, DefaultCacheWriteBurst)
	}
	cacheWriteBurst := firstNonZero64(c.CacheWriteBurst, DefaultCacheWriteBurst)
	dropAcceptedBodies := c.CacheWrites != nil && !*c.CacheWrites
	// The burst is sized only where the limit applies: a rate is set and
	// writes keep copies.
	if most := maxStoredBlobSize(c.MaxBlobSize); c.CacheWriteRate > 0 && !dropAcceptedBodies && cacheWriteBurst < most {
		return ServerConfig{}, fmt.Errorf("ingot: cache_write_burst %d: below the %d bytes the largest blob stores (max_blob_size and its encryption envelope), which could never be copied", cacheWriteBurst, most)
	}
	// Render the CORS configuration here — the single place it is built —
	// so a typo fails at startup (via Validate) rather than from New.
	corsCfg, err := cors.Build(c.CORSAllowedOrigins)
	if err != nil {
		return ServerConfig{}, fmt.Errorf("ingot: cors_allowed_origins: %w", err)
	}
	return ServerConfig{
		Addr:        c.Addr,
		DataDir:     c.DataDir,
		Region:      c.Region,
		MaxBlobSize: c.MaxBlobSize,
		StripeK:     c.StripeK,
		StripeM:     c.StripeM,

		StripeCellCap: c.StripeCellCap,

		RequireHybridTenantKey: c.TenantKey.RequireHybrid,

		MultipartRehashBudget: c.MultipartRehashBudget,

		CORSConfig: corsCfg,

		// The catalog_plane override wins, else the top-level value, else the logstore
		// default. Ship defaults to true unless the catalog block sets
		// `ship: false`.
		SealBytesCatalog: firstNonZero64(c.CatalogPlane.SealBytes, c.SealBytes),
		SealAgeCatalog:   catAge,
		ShipCatalog:      shipDefault(c.CatalogPlane.Ship),
		RetainCatalog:    firstNonZeroInt(c.CatalogPlane.Retain, c.Retain),

		MultipartSessionTTL:        mpTTL,
		CompleteMultipartKeepalive: mpKeepalive,
		ReleaseGrace:               releaseGrace,
		BatchCommits:               c.BatchCommits,
		UsageReportInterval:        usageReportInterval,

		LocalBlobMaxBytes:  c.LocalBlobMaxBytes,
		CacheTTL:           cacheTTL,
		LocalBlobOrphanAge: localBlobOrphanAge,
		DropAcceptedBodies: dropAcceptedBodies,
		CacheWriteRate:     c.CacheWriteRate,
		CacheWriteBurst:    cacheWriteBurst,

		AllowNoneEncryption: c.Encryption.AllowNone,
	}, nil
}

// parseDurationKnob parses a duration knob: empty takes def,
// negative is an error.
// ReadTimeouts resolves ReadFirstByteTimeout and ReadStallTimeout.
func (c Config) ReadTimeouts() (firstByte, stall time.Duration, err error) {
	if firstByte, err = parseDurationKnob("read_first_byte_timeout", c.ReadFirstByteTimeout, blockstore.DefaultFirstByteTimeout); err != nil {
		return 0, 0, err
	}
	if stall, err = parseDurationKnob("read_stall_timeout", c.ReadStallTimeout, blockstore.DefaultStallTimeout); err != nil {
		return 0, 0, err
	}
	if firstByte == 0 || stall == 0 {
		return 0, 0, fmt.Errorf("ingot: read_first_byte_timeout %q and read_stall_timeout %q: must be positive", c.ReadFirstByteTimeout, c.ReadStallTimeout)
	}
	return firstByte, stall, nil
}

func parseDurationKnob(name, value string, def time.Duration) (time.Duration, error) {
	if value == "" {
		return def, nil
	}
	d, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("ingot: parse %s %q: %w", name, value, err)
	}
	if d < 0 {
		return 0, fmt.Errorf("ingot: %s %q: must not be negative", name, value)
	}
	return d, nil
}

// planeSealAge resolves a plane's SealAge: the per-plane value if set,
// else the top-level value, else 0 (logstore applies its own default).
func planeSealAge(planeStr, topStr string) (time.Duration, error) {
	s := EmptyDefault(planeStr, topStr)
	if s == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, fmt.Errorf("ingot: parse seal_age %q: %w", s, err)
	}
	return d, nil
}

// shipDefault treats an unset (nil) per-plane Ship flag as true.
func shipDefault(p *bool) bool {
	if p == nil {
		return true
	}
	return *p
}

func firstNonZero64(a, b int64) int64 {
	if a != 0 {
		return a
	}
	return b
}

func firstNonZeroInt(a, b int) int {
	if a != 0 {
		return a
	}
	return b
}

// EmptyDefault returns def when s is the empty string.
func EmptyDefault(s, def string) string {
	if s == "" {
		return def
	}
	return s
}

// IdentityConfig describes the agent (service) identity: the signer that
// issues every outbound invocation (to hilt, sprue, and piri).
type IdentityConfig struct {
	// KeyFile is the path to the agent's PEM-encoded ed25519 private key.
	// Required.
	KeyFile string `mapstructure:"key_file" yaml:"key_file"`
	// ServiceID is an optional did:web identity to wrap the key with (e.g.
	// "did:web:ingot.example.com"). When set, ingot issues invocations as that
	// DID; peers resolve it through the DID document the S3 listener serves at
	// /.well-known/did.json. When empty, the key's did:key is used.
	ServiceID string `mapstructure:"service_id" yaml:"service_id"`
}

// TaskWorkerConfig sets how many tasks of a queue one instance runs at once.
type TaskWorkerConfig struct {
	// Bucket is the bucket queue's worker count; the queue serializes each
	// bucket's commits, settings changes and catalog ships. A worker lands a
	// bucket's queued commits together, so it is how many buckets commit or
	// ship at once. A ship keeps its worker for the whole upload, so a count
	// no larger than the buckets shipping at once leaves commits on every
	// other bucket waiting. Zero takes DefaultBucketWorkers.
	Bucket int `mapstructure:"bucket" yaml:"bucket"`
}

// DefaultBucketWorkers is the bucket queue's worker count when none is set:
// enough that the buckets shipping their catalog at once rarely take them
// all from the buckets committing.
const DefaultBucketWorkers = 32

// BucketWorkers returns Bucket, or DefaultBucketWorkers when it is zero.
func (c TaskWorkerConfig) BucketWorkers() int {
	if c.Bucket == 0 {
		return DefaultBucketWorkers
	}
	return c.Bucket
}

// TenantKeyConfig locates the did:plc directory tenant DID documents are
// resolved from.
type TenantKeyConfig struct {
	// PLCDirectoryURL is the did:plc directory endpoint, e.g.
	// "https://plc.directory". Required.
	PLCDirectoryURL string `mapstructure:"plc_directory_url" yaml:"plc_directory_url"`
	// CacheTTL is how long a resolved tenant document is reused before the
	// directory is consulted again (a Go duration). It bounds both the
	// directory traffic on the write path and how long a wrap-key rotation
	// goes unseen. Empty means "10m".
	CacheTTL string `mapstructure:"cache_ttl" yaml:"cache_ttl"`
	// RequireHybrid refuses writes for a tenant whose wrap key is not the
	// hybrid post-quantum MLKEM1024-P384 key: such a write fails closed
	// (tenantkey.ErrNotHybrid) instead of encrypting to an X25519 key. The
	// client sees a generic S3 InternalError; the audit log names the cause.
	// Off by default, while tenants still hold X25519 keys.
	RequireHybrid bool `mapstructure:"require_hybrid" yaml:"require_hybrid"`
}

// DefaultTenantKeyCacheTTL is the tenant document cache TTL when
// tenantkey.cache_ttl is unset.
const DefaultTenantKeyCacheTTL = 10 * time.Minute

// CacheTTLDuration parses CacheTTL, returning DefaultTenantKeyCacheTTL when
// it is empty.
func (c TenantKeyConfig) CacheTTLDuration() (time.Duration, error) {
	if c.CacheTTL == "" {
		return DefaultTenantKeyCacheTTL, nil
	}
	d, err := time.ParseDuration(c.CacheTTL)
	if err != nil {
		return 0, err
	}
	if d <= 0 {
		return 0, fmt.Errorf("must be positive, got %s", d)
	}
	return d, nil
}

// EncryptionConfig is the deployment's policy on bucket encryption modes.
// SSE-S3 (SSEAlgorithm AES256, the FEE envelope under the tenant and region
// wraps) is always accepted and is what an unconfigured bucket does.
type EncryptionConfig struct {
	// AllowNone lets a tenant set a bucket's default encryption to the
	// non-standard SSEAlgorithm "none", under which objects are stored as
	// received: no envelope, no key wraps, and content-addressed by their
	// own bytes. Meant for tenants whose data is encrypted before it reaches
	// Ingot. Off by default: a PutBucketEncryption naming "none" is then
	// refused. It is consulted only by that request: a bucket keeps the
	// setting it was given, so turning this off on a deployment that has
	// "none" buckets leaves them storing as received and only refuses new
	// ones. A deployment that has never allowed it stores no plaintext.
	AllowNone bool `mapstructure:"allow_none" yaml:"allow_none"`
}

// RegionKeyConfig selects the region CEK wrap provider and carries each
// implementation's settings.
type RegionKeyConfig struct {
	// Provider names the implementation: "openbao" (production — the wrap
	// runs inside the region's OpenBao transit engine and the KEK never
	// enters ingot's process) or "inprocess" (AES-256-GCM in ingot's own
	// process; tests and development only). Required.
	Provider string `mapstructure:"provider" yaml:"provider"`
	// OpenBao configures the "openbao" provider.
	OpenBao OpenBaoConfig `mapstructure:"openbao" yaml:"openbao"`
	// InProcess configures the "inprocess" provider.
	InProcess InProcessConfig `mapstructure:"inprocess" yaml:"inprocess"`
}

// OpenBaoConfig is the "openbao" region-key provider's connection and key
// settings.
type OpenBaoConfig struct {
	// Address of the OpenBao server, e.g. "https://bao.region.internal:8200"
	// or a unix socket "unix:///run/openbao/api.sock". Empty falls back to
	// the client's environment (BAO_ADDR, or upstream VAULT_ADDR).
	Address string `mapstructure:"address" yaml:"address"`
	// Token authenticates ingot to OpenBao; it needs encrypt/decrypt/rewrap
	// on the transit key and nothing else. Empty falls back to the client's
	// environment (BAO_TOKEN, or upstream VAULT_TOKEN).
	Token string `mapstructure:"token" yaml:"token"`
	// Mount is the transit engine's mount path. Empty means "transit".
	Mount string `mapstructure:"mount" yaml:"mount"`
	// Key is the transit key name holding the region KEK (provisioned with
	// type aes256-gcm96 and derived=true). Required when provider=openbao.
	Key string `mapstructure:"key" yaml:"key"`
}

// InProcessConfig is the "inprocess" region-key provider's settings.
type InProcessConfig struct {
	// KEK is the region key, base64-encoded 32 bytes. Empty generates a
	// random key at startup — development only: wraps made under a generated
	// key are unreadable after a restart.
	KEK string `mapstructure:"kek" yaml:"kek"`
	// Version tags wraps with the KEK's version. Empty means "v1".
	Version string `mapstructure:"version" yaml:"version"`
}

// Load reads daemon config from configFile (or the default search path)
// with env override (INGOT_* / nested keys via "_").
//
// Viper's AutomaticEnv alone applies an environment variable only to a key
// viper already knows from the config file or a default, so a key absent
// from the YAML would ignore its INGOT_* variable. ExperimentalBindStruct
// makes Unmarshal also look up every key of Config, so each field can be
// set from the environment. TestLoad_EnvWithoutYAMLKey fails if a viper
// upgrade changes that.
func Load(configFile string) (*Config, error) {
	v := viper.NewWithOptions(viper.ExperimentalBindStruct())
	setDefaults(v)
	v.SetEnvPrefix("INGOT")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()

	if configFile != "" {
		v.SetConfigFile(configFile)
		if err := v.ReadInConfig(); err != nil {
			return nil, fmt.Errorf("reading config %s: %w", configFile, err)
		}
	} else {
		v.SetConfigName("config")
		v.SetConfigType("yaml")
		v.AddConfigPath(".")
		v.AddConfigPath("/etc/ingot")
		if err := v.ReadInConfig(); err != nil {
			if _, ok := err.(viper.ConfigFileNotFoundError); !ok {
				return nil, fmt.Errorf("reading config: %w", err)
			}
		}
	}

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("unmarshaling config: %w", err)
	}
	if cfg.TokenStoreDir == "" {
		cfg.TokenStoreDir = cfg.DataDir
	}
	return &cfg, nil
}

// setDefaults registers the daemon's non-empty defaults. A key needs no entry
// here for its INGOT_* variable to apply: Load binds every field of Config.
// Most defaults live in Config.ServerConfig instead (empty → default), since
// library hosts build Config without calling Load.
func setDefaults(v *viper.Viper) {
	v.SetDefault("log_level", "info")
	v.SetDefault("addr", "0.0.0.0:8080")
	v.SetDefault("task_workers.bucket", DefaultBucketWorkers)
	v.SetDefault("regionkey.openbao.mount", "transit")
	v.SetDefault("regionkey.inprocess.version", "v1")
}

// Validate checks the config for the selected mode, aggregating every
// problem into one error.
// MinMaxBlobSize is the smallest max_blob_size Validate accepts. A single
// PutObject or CopyObject carries at most 5 GiB (S3's limit, enforced by
// versitygw), and its blobs are uploaded and accepted before the commit
// writes the manifest, so the split must never exceed the most blobs one
// manifest lists (bucket.MaxBodyBlobs). That takes blobs of about 640 bytes
// or more; 1 KiB leaves room. Multipart uploads are checked at Complete
// instead, before any blob is accepted.
const MinMaxBlobSize = 1 << 10

// MinCodingMaxBlobSize is the smallest max_blob_size Validate accepts in a
// region that codes. A stripe chunk under 5 MiB is stored as whole copies,
// and each copy is one blob on its node.
const MinCodingMaxBlobSize = 5 << 20

func (c *Config) Validate() error {
	var errs error

	if c.Addr == "" {
		errs = multierr.Append(errs, errors.New("addr is required"))
	}
	if c.PprofAddr != "" {
		if err := validatePprofAddr(c.PprofAddr, c.Addr); err != nil {
			errs = multierr.Append(errs, err)
		}
	}
	if c.DataDir == "" {
		errs = multierr.Append(errs, errors.New("data_dir is required"))
	}
	if c.BlobMaxIdleConnsPerHost < 0 {
		errs = multierr.Append(errs, fmt.Errorf("blob_max_idle_conns_per_host %d: must not be negative (0 means the default)", c.BlobMaxIdleConnsPerHost))
	}
	if err := blobhttp.ValidateRoutes(c.BlobRoutes); err != nil {
		errs = multierr.Append(errs, fmt.Errorf("blob_routes: %w", err))
	}
	if c.TaskWorkers.Bucket < 0 {
		errs = multierr.Append(errs, fmt.Errorf("task_workers.bucket %d: must not be negative", c.TaskWorkers.Bucket))
	}
	if c.MaxBlobSize > 0 && c.MaxBlobSize < MinMaxBlobSize {
		errs = multierr.Append(errs, fmt.Errorf("max_blob_size %d: below the %d-byte minimum, a single 5 GiB PUT or copy could split into more blobs than one manifest lists", c.MaxBlobSize, MinMaxBlobSize))
	}
	switch {
	case c.StripeK == 0 && c.StripeM == 0:
	case c.StripeK < 1 || c.StripeM < 1 || c.StripeK+c.StripeM > erasure.MaxSlots:
		errs = multierr.Append(errs, fmt.Errorf("stripe_k %d and stripe_m %d: set both to at least 1 and to at most %d pieces together, or neither", c.StripeK, c.StripeM, erasure.MaxSlots))
	case c.MaxBlobSize > 0 && c.MaxBlobSize < MinCodingMaxBlobSize:
		errs = multierr.Append(errs, fmt.Errorf("max_blob_size %d: below the %d bytes a region that codes needs (stripe_k, stripe_m), a body under 5 MiB is stored as whole copies", c.MaxBlobSize, MinCodingMaxBlobSize))
	}
	if c.StripeCellCap < 0 {
		errs = multierr.Append(errs, fmt.Errorf("stripe_cell_cap %d: must not be negative (0 means the default)", c.StripeCellCap))
	}
	if c.MaxBlobSize > 0 {
		// What ships to piri is the FEE envelope, not the plaintext: per-chunk
		// GCM tags plus the COSE header. Fail at startup rather than at the
		// first PUT's BlobSizeLimitExceeded.
		if enc := maxStoredBlobSize(c.MaxBlobSize); enc > blobcmds.MaxBlobSize {
			errs = multierr.Append(errs, fmt.Errorf("max_blob_size %d: its encrypted envelope (~%d bytes) exceeds the %d-byte network blob ceiling (the piece cap of a default-configured piri) — use at most the default %d, or raise every piri in the region above piri's default piece size", c.MaxBlobSize, enc, int64(blobcmds.MaxBlobSize), bucket.DefaultMaxBlobSize))
		}
	}
	if _, err := c.ServerConfig(); err != nil {
		errs = multierr.Append(errs, err)
	}

	if c.PostgresDSN == "" {
		errs = multierr.Append(errs, errors.New("postgres_dsn is required"))
	}
	if c.Identity.KeyFile == "" {
		errs = multierr.Append(errs, errors.New("identity.key_file (agent PEM) is required"))
	} else if _, err := os.Stat(c.Identity.KeyFile); err != nil {
		errs = multierr.Append(errs, fmt.Errorf("identity.key_file %q: %w", c.Identity.KeyFile, err))
	}
	if c.Identity.ServiceID != "" {
		if _, err := did.Parse(c.Identity.ServiceID); err != nil {
			errs = multierr.Append(errs, fmt.Errorf("identity.service_id %q: %w", c.Identity.ServiceID, err))
		}
	}
	if c.UploadServiceURL == "" || c.UploadServiceDID == "" {
		errs = multierr.Append(errs, errors.New("upload_service_url and upload_service_did are required"))
	}
	if c.AuthServiceURL == "" || c.AuthServiceDID == "" {
		errs = multierr.Append(errs, errors.New("auth_service_url and auth_service_did are required"))
	}
	if c.AuthServiceURL != "" && c.AuthServiceProofs == "" {
		errs = multierr.Append(errs, errors.New("auth_service_proofs is required when auth_service_url is set: without the Hilt delegation chains every S3 request fails authorization"))
	}
	if c.AuthServiceProofs != "" {
		// Load eagerly so a bad path, a bad encoding, or a container carrying
		// no delegations fails at startup rather than on the first authorized
		// request.
		ct, err := LoadProofsContainer(c.AuthServiceProofs)
		switch {
		case err != nil:
			errs = multierr.Append(errs, fmt.Errorf("auth_service_proofs: %w", err))
		case len(ct.Delegations()) == 0:
			errs = multierr.Append(errs, errors.New("auth_service_proofs: the container holds no delegations"))
		}
	}
	if (c.RevocationServiceURL == "") != (c.RevocationServiceDID == "") {
		errs = multierr.Append(errs, errors.New("revocation_service_url and revocation_service_did must be set together"))
	}

	switch c.RegionKey.Provider {
	case "":
		errs = multierr.Append(errs, errors.New("regionkey.provider is required (openbao or inprocess)"))
	case "openbao":
		if c.RegionKey.OpenBao.Key == "" {
			errs = multierr.Append(errs, errors.New("regionkey.openbao.key (transit key name) is required when regionkey.provider is openbao"))
		}
	case "inprocess":
		if c.RegionKey.InProcess.KEK != "" {
			kek, err := base64.StdEncoding.DecodeString(c.RegionKey.InProcess.KEK)
			if err != nil {
				errs = multierr.Append(errs, fmt.Errorf("regionkey.inprocess.kek: %w", err))
			} else if len(kek) != 32 {
				errs = multierr.Append(errs, fmt.Errorf("regionkey.inprocess.kek must decode to 32 bytes (AES-256), got %d", len(kek)))
			}
		}
	default:
		errs = multierr.Append(errs, fmt.Errorf("regionkey.provider %q is not one of openbao, inprocess", c.RegionKey.Provider))
	}

	if c.TenantKey.PLCDirectoryURL == "" {
		errs = multierr.Append(errs, errors.New("tenantkey.plc_directory_url is required"))
	} else if u, err := url.Parse(c.TenantKey.PLCDirectoryURL); err != nil || u.Scheme == "" || u.Host == "" {
		errs = multierr.Append(errs, fmt.Errorf("tenantkey.plc_directory_url %q is not an absolute URL", c.TenantKey.PLCDirectoryURL))
	}
	if _, err := c.TenantKey.CacheTTLDuration(); err != nil {
		errs = multierr.Append(errs, fmt.Errorf("tenantkey.cache_ttl: %w", err))
	}

	if errs != nil {
		return fmt.Errorf("invalid config: %w", errs)
	}
	return nil
}

// validatePprofAddr refuses an address the pprof listener should not serve
// on. Profiles expose stack traces and memory contents, so the host must be
// a loopback one. An empty or zero port makes the listener pick a random
// one, and the S3 listener's port would leave one of the two failing to
// bind.
func validatePprofAddr(pprofAddr, s3Addr string) error {
	host, portString, err := net.SplitHostPort(pprofAddr)
	if err != nil {
		return fmt.Errorf("pprof_addr %q: %w", pprofAddr, err)
	}
	if !isLoopbackHost(host) {
		return fmt.Errorf("pprof_addr %q: host must be localhost or a loopback IP address", pprofAddr)
	}
	port, err := strconv.ParseUint(portString, 10, 16)
	if err != nil || port == 0 {
		return fmt.Errorf("pprof_addr %q: port must be a number between 1 and 65535", pprofAddr)
	}
	if _, s3Port, err := net.SplitHostPort(s3Addr); err == nil && s3Port == portString {
		return fmt.Errorf("pprof_addr %q: port %d is the S3 listener's port (addr %q)", pprofAddr, port, s3Addr)
	}
	return nil
}

func isLoopbackHost(host string) bool {
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
