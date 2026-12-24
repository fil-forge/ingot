// Package ingot exposes the embedded S3 listener as both a low-level Server type
// (see server.go) and an fx module (see Module).
//
// The S3 protocol layer is provided by github.com/versity/versitygw; object
// bodies upload to Forge per blob, the catalog journals to the per-bucket log
// in logstore, and reads fall through to a Forge-backed tier, with the
// versitygw -> backend translation in s3frontend.
//
// # Using ingot as an fx module
//
// A host (piri, guppy, ...) includes ingot with ingot.Module(cfg) and provides
// the following in its own graph:
//
//   - *zap.Logger
//   - *pgxpool.Pool          — ingot owns its schema and runs its own goose
//     migrations against this pool at startup. ingot's stop hooks also write
//     through the pool, so a host that closes the pool on stop should append
//     that hook from the pool's own constructor: fx runs it after the stop
//     hooks of everything built from the pool.
//   - identity.Identity       — the agent (libforge identity); issuer of every
//     outbound invocation (a did:key, or a did:web wrapping the key)
//
// Module manages the embedded S3 Server's lifecycle and provides nothing to the
// host graph. When cfg.Enabled is false it is an empty option, so a host can
// always include it and toggle ingot purely through config.
//
// # ServerModule: the composable core
//
// Module is a thin production wrapper around [ServerModule], which is the
// reusable core: it consumes a [ServerConfig], a *zap.Logger, and the
// collaborator seams (the registry + store interfaces, logstore.Meta,
// blockstore.BlockReader, the uploader seams, bucketauthority, the agent
// identity, and the IAM service) from the graph, then manages New -> Start
// -> Stop over the fx lifecycle. Module layers the production providers (the
// Postgres registry, the Forge reader, the sprue uploader, the hilt
// client/IAM) and a migration pre-start hook on top. A test harness, by
// contrast, includes ServerModule directly and supplies fakes for the same
// seams — so both paths construct the Server through identical wiring.
//
// # Using ingot without fx
//
// Construct the collaborators yourself and call New(ctx, ServerConfig,
// ServerDeps); drive Server.Start / Server.Stop directly. The fx module is a
// thin convenience over exactly that path.
package ingot

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"net/http"
	"net/url"

	"github.com/fil-forge/libforge/identity"
	"github.com/fil-forge/libforge/receipt"
	ucanlib "github.com/fil-forge/libforge/ucan"
	ucanclient "github.com/fil-forge/ucantone/client"
	"github.com/fil-forge/ucantone/did"
	"github.com/fil-forge/versitygw/auth"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/openbao/openbao/api/v2"
	"go.uber.org/fx"
	"go.uber.org/zap"

	hiltclient "github.com/fil-forge/hilt/pkg/client"
	"github.com/fil-forge/ingot/blockstore"
	"github.com/fil-forge/ingot/bucketauthority"
	"github.com/fil-forge/ingot/config"
	"github.com/fil-forge/ingot/forgeclient"
	"github.com/fil-forge/ingot/iam"
	"github.com/fil-forge/ingot/internal/blobhttp"
	"github.com/fil-forge/ingot/internal/tracing"
	"github.com/fil-forge/ingot/logstore"
	"github.com/fil-forge/ingot/migrations"
	"github.com/fil-forge/ingot/queue/bucketqueue"
	"github.com/fil-forge/ingot/queue/multipartqueue"
	"github.com/fil-forge/ingot/queue/shardqueue"
	"github.com/fil-forge/ingot/queue/spaceshardqueue"
	"github.com/fil-forge/ingot/queue/spacestripequeue"
	"github.com/fil-forge/ingot/regionkey"
	"github.com/fil-forge/ingot/registry"
	"github.com/fil-forge/ingot/revocation"
	"github.com/fil-forge/ingot/tenantkey"
	"github.com/fil-forge/ingot/tokenstore"
	"github.com/fil-forge/ingot/uploader"
	"github.com/fil-forge/ingot/usage"
	"github.com/fil-forge/libforge/taskrunner"
	swarfclient "github.com/fil-forge/swarf/pkg/client"
)

// PreStartHook runs once during the server's OnStart, before the listener is
// constructed. Production registers the goose migration step as one of these
// (the registry/log recovery in New depends on the schema existing). Hosts and
// tests that need no pre-start work register none. Provide implementations into
// the "ingot_prestart" fx group.
type PreStartHook func(ctx context.Context) error

// Module returns the ingot fx module wired for cfg. When cfg.Enabled is false it
// returns an empty option, so a host can always include Module and toggle ingot
// purely through configuration (mirroring how sprue's AppModule conditionally
// includes a storage backend).
//
// See the package doc for the dependencies the host must provide.
func Module(cfg config.Config) fx.Option {
	if !cfg.Enabled {
		return fx.Options()
	}
	opts := []fx.Option{
		fx.Supply(cfg),
		// Derive the low-level ServerConfig from Config (parses SealAge once)
		// and feed it to the shared ServerModule.
		fx.Provide(cfg.ServerConfig),
		fx.Provide(
			provideRegistry,
			provideTaskRunner,
			provideBlobHTTPClient,
			provideForgeReader,
			provideTokenStore,
			provideForgeClient,
			NewAuthServiceClient,
			provideUsageReporter,
			provideUploader,
			provideMigrationHook,
			provideKeyProofs,
			provideVerificationKeyCache,
			provideTenantCache,
			provideIAMService,
			provideRegionKeyProvider,
			provideTenantKeySource,
			fx.Annotate(bucketauthority.New, fx.As(new(bucketauthority.BucketAuthority))),
		),
		ServerModule,
	}
	if cfg.RevocationServiceURL != "" {
		// The revocation-firehose consumer is optional: with no revocation
		// service configured, per-key caches simply age out on their TTLs.
		// Appended after ServerModule so its OnStart runs after the server's —
		// whose pre-start migrations create the cursor table it reads.
		opts = append(opts,
			fx.Provide(provideRevocationConsumer),
			fx.Invoke(registerRevocationConsumer),
		)
	}
	return fx.Module("ingot", opts...)
}

// ServerModule is the composable core: it constructs and lifecycles the
// embedded S3 Server from a ServerConfig, a *zap.Logger, the four collaborator
// interfaces, and any registered PreStartHooks. It is exported so a test
// harness (or an alternative host) can supply its own implementations of the
// collaborators — fakes of the network, say — and still construct the Server through
// exactly the wiring production uses. Module supplies the production
// implementations on top of this.
var ServerModule = fx.Module("ingot-server",
	fx.Invoke(registerServerLifecycle),
)

// serverParams are the inputs ServerModule binds the server's start/stop hooks
// over. The collaborators are interfaces, so any provider satisfying them
// (production's Postgres + Forge, or a harness's fakes) wires in.
type serverParams struct {
	fx.In

	Config          config.ServerConfig
	Logger          *zap.Logger
	Reader          blockstore.BlockReader
	Uploader        uploader.Uploader
	Streaming       uploader.StreamingBodyUploader
	Deferred        uploader.DeferredBodyUploader
	Remover         uploader.BlobRemover
	Capturer        uploader.AuthorityCapturer
	Tasks           *taskrunner.Runner
	BucketAuthority bucketauthority.BucketAuthority
	Registry        registry.Registry
	Intents         registry.IntentStore
	Locations       registry.LocationStore
	Inclusions      registry.InclusionStore
	Multipart       registry.MultipartStore
	Parks           registry.ParkStore
	Claims          registry.BlobRefStore
	Meta            logstore.Meta
	// CatalogUsage feeds the catalog usage gauges; without it they are not
	// reported (see ServerDeps.CatalogUsage).
	CatalogUsage registry.CatalogUsageStore `optional:"true"`
	// Stripes and Pieces are needed only by a region that codes, which a
	// harness's fakes need not serve.
	Stripes uploader.StripeUploader `optional:"true"`
	Pieces  registry.StripeStore    `optional:"true"`
	// Usage and UsageReporter turn on usage reporting when both are
	// provided (see ServerDeps.Usage).
	Usage         registry.UsageStore `optional:"true"`
	UsageReporter usage.Reporter      `optional:"true"`
	// Identity is the agent identity (the host-provided libforge identity, the
	// issuer of every outbound invocation); the listener serves its DID
	// document at /.well-known/did.json. Required.
	Identity identity.Identity
	// IAM authenticates every access key (the gateway has no root account).
	// Required: New rejects a nil IAM, so the graph fails at validation
	// rather than in OnStart.
	IAM       auth.IAMService
	PreStarts []PreStartHook `group:"ingot_prestart"`
	EncParams registry.EncryptionParamsStore
	// RegionKeys unwraps region-wrapped CEKs for the decrypting read path.
	// Required: regionkey.provider selects the implementation (openbao in
	// production, inprocess for tests/dev); bucket encryption is not optional.
	RegionKeys regionkey.Provider
	// TenantKeys resolves the requesting tenant's wrap key, the FEE tenant
	// recipient of every write. Required: writes fail without it.
	TenantKeys tenantkey.Source
}

// registerServerLifecycle hooks the embedded server into the fx lifecycle. All
// side-effecting startup work — the pre-start hooks (e.g. migrations), then log
// recovery (in New), then the listener — happens in OnStart, in that order,
// against the lifecycle context; OnStop drains and shuts down.
func registerServerLifecycle(lc fx.Lifecycle, p serverParams) {
	logger := p.Logger
	if logger == nil {
		logger = zap.NewNop()
	}

	var srv *Server
	lc.Append(fx.Hook{
		OnStart: func(ctx context.Context) error {
			for _, hook := range p.PreStarts {
				if hook == nil {
					continue
				}
				if err := hook(ctx); err != nil {
					return err
				}
			}
			s, err := New(ctx, p.Config, ServerDeps{
				Logger:          logger,
				BaseBlockReader: p.Reader,
				Uploader:        p.Uploader,
				Deferred:        p.Deferred,
				Remover:         p.Remover,
				Streaming:       p.Streaming,
				Capturer:        p.Capturer,
				Tasks:           p.Tasks,
				Authority:       p.BucketAuthority,
				Registry:        p.Registry,
				Intents:         p.Intents,
				Locations:       p.Locations,
				Stripes:         p.Stripes,
				Pieces:          p.Pieces,
				Inclusions:      p.Inclusions,
				Multipart:       p.Multipart,
				Parks:           p.Parks,
				Claims:          p.Claims,
				EncParams:       p.EncParams,
				RegionKeys:      p.RegionKeys,
				TenantKeys:      p.TenantKeys,
				Meta:            p.Meta,
				CatalogUsage:    p.CatalogUsage,
				Usage:           p.Usage,
				UsageReporter:   p.UsageReporter,
				Identity:        p.Identity,
				IAM:             p.IAM,
			})
			if err != nil {
				return err
			}
			srv = s
			return srv.Start(ctx)
		},
		OnStop: func(ctx context.Context) error {
			if srv == nil {
				return nil
			}
			return srv.Stop(ctx)
		},
	})
}

// provideTokenStore opens the filesystem-backed token store the sprue
// edge-client reads its proof chains from. Nothing populates it since the
// self-issued space key was removed — the write path's /blob/add and
// /index/add chains are a known gap; the delegation cache the IAM service
// fills is the likely future source.
func provideTokenStore(cfg config.Config) (tokenstore.Store, error) {
	dir := config.EmptyDefault(cfg.TokenStoreDir, cfg.DataDir)
	return tokenstore.NewFsStore(dir)
}

// provideForgeClient builds the edge-client to the upload service (sprue):
// the agent identity issues invocations, the token store supplies proofs.
// Invocations and receipt polls go through the tracing HTTP client, which
// gives each invocation a body it can resend (forgeclient.ReplayableBody).
func provideForgeClient(cfg config.Config, id identity.Identity, store tokenstore.Store, logger *zap.Logger) (*forgeclient.Client, error) {
	sprueURL, err := url.Parse(cfg.UploadServiceURL)
	if err != nil {
		return nil, fmt.Errorf("ingot: parse upload_service_url: %w", err)
	}
	sprueDID, err := did.Parse(cfg.UploadServiceDID)
	if err != nil {
		return nil, fmt.Errorf("ingot: parse upload_service_did: %w", err)
	}
	rcptURL := sprueURL.JoinPath("/receipt/")
	if cfg.UploadReceiptsURL != "" {
		rcptURL, err = url.Parse(cfg.UploadReceiptsURL)
		if err != nil {
			return nil, fmt.Errorf("ingot: parse upload_receipts_url: %w", err)
		}
	}
	httpClient := tracing.NewHTTPClientWithTransport(forgeclient.ReplayableBody(http.DefaultTransport))
	return forgeclient.New(id, sprueDID, *sprueURL,
		forgeclient.WithTokenStore(store),
		forgeclient.WithLogger(logger),
		forgeclient.WithUCANClientOptions(ucanclient.WithHTTPClient(httpClient)),
		forgeclient.WithReceiptsClient(receipt.NewClient(rcptURL, receipt.WithHTTPClient(httpClient))),
	)
}

// NewAuthServiceClient builds the UCAN RPC client to the Hilt tenant-
// management service (/s3/request/authorize, /s3/bucket/*). The agent identity
// issues invocations; AuthServiceProofs supplies the Hilt→agent proof chains
// and is required — Hilt rejects unproven invocations, so a client built
// without them would fail every S3 request. As a provider it is lazy, so an
// unconfigured Hilt only errors if a consumer actually needs the client.
func NewAuthServiceClient(cfg config.Config, id identity.Identity, logger *zap.Logger) (*hiltclient.Client, error) {
	if cfg.AuthServiceURL == "" || cfg.AuthServiceDID == "" {
		return nil, fmt.Errorf("ingot: auth_service_url and auth_service_did are required for the auth service client")
	}
	authServiceURL, err := url.Parse(cfg.AuthServiceURL)
	if err != nil {
		return nil, fmt.Errorf("ingot: parse auth_service_url: %w", err)
	}
	authServiceDID, err := did.Parse(cfg.AuthServiceDID)
	if err != nil {
		return nil, fmt.Errorf("ingot: parse auth_service_did: %w", err)
	}
	if cfg.AuthServiceProofs == "" {
		return nil, fmt.Errorf("ingot: auth_service_proofs is required when auth_service_url is set: without the Hilt delegation chains every S3 request fails authorization")
	}
	ct, err := config.LoadProofsContainer(cfg.AuthServiceProofs)
	if err != nil {
		return nil, fmt.Errorf("ingot: auth_service_proofs: %w", err)
	}
	if len(ct.Delegations()) == 0 {
		return nil, fmt.Errorf("ingot: auth_service_proofs: the container holds no delegations")
	}
	proofs := ucanlib.NewContainerProofStore(ct)
	return hiltclient.New(authServiceDID, *authServiceURL, id, hiltclient.WithBaseProofs(proofs), hiltclient.WithLogger(logger),
		hiltclient.WithHTTPClient(tracing.NewHTTPClient()))
}

// provideUsageReporter gives the server the auth service client as the place
// its usage counts are reported to (see ServerDeps.UsageReporter).
func provideUsageReporter(c *hiltclient.Client) usage.Reporter {
	return c
}

// provideRegionKeyProvider builds the configured region CEK wrap provider
// (config `regionkey.provider`): "openbao" runs the wrap inside the region's
// OpenBao transit engine (the production choice — the region KEK never enters
// this process), "inprocess" wraps with AES-256-GCM in process (tests and
// development). The provider is lazy, so an unconfigured region key only
// errors if a consumer actually needs it.
func provideRegionKeyProvider(cfg config.Config, logger *zap.Logger) (regionkey.Provider, error) {
	switch cfg.RegionKey.Provider {
	case "openbao":
		bao := cfg.RegionKey.OpenBao
		apiCfg := api.DefaultConfig() // reads BAO_ADDR etc. from the environment
		if bao.Address != "" {
			apiCfg.Address = bao.Address
		}
		client, err := api.NewClient(apiCfg) // reads BAO_TOKEN from the environment
		if err != nil {
			return nil, fmt.Errorf("ingot: regionkey.openbao: %w", err)
		}
		if bao.Token != "" {
			client.SetToken(bao.Token)
		}
		return regionkey.NewOpenBaoProvider(client, bao.Mount, bao.Key)
	case "inprocess":
		inproc := cfg.RegionKey.InProcess
		var kek []byte
		if inproc.KEK != "" {
			var err error
			kek, err = base64.StdEncoding.DecodeString(inproc.KEK)
			if err != nil {
				return nil, fmt.Errorf("ingot: regionkey.inprocess.kek: %w", err)
			}
		} else {
			kek = make([]byte, regionkey.KEKLen)
			if _, err := rand.Read(kek); err != nil {
				return nil, fmt.Errorf("ingot: regionkey.inprocess: generating KEK: %w", err)
			}
			logger.Warn("regionkey: inprocess provider generated a random KEK; " +
				"wrapped CEKs will be unreadable after a restart — set regionkey.inprocess.kek to persist one (development only)")
		}
		version := regionkey.KeyVersion(config.EmptyDefault(inproc.Version, "v1"))
		return regionkey.NewInProcessProvider(version, kek)
	case "":
		return nil, fmt.Errorf("ingot: regionkey.provider is required (openbao or inprocess)")
	default:
		return nil, fmt.Errorf("ingot: regionkey.provider %q is not one of openbao, inprocess", cfg.RegionKey.Provider)
	}
}

// provideTenantKeySource builds the tenant wrap-key source (config
// `tenantkey`): tenant DID documents are resolved from the did:plc directory
// and cached for tenantkey.cache_ttl. The tenantkey.require_hybrid policy is
// applied by New, to whichever source reaches it. No network at construction.
func provideTenantKeySource(cfg config.Config) (tenantkey.Source, error) {
	endpoint, err := url.Parse(cfg.TenantKey.PLCDirectoryURL)
	if err != nil {
		return nil, fmt.Errorf("ingot: parse tenantkey.plc_directory_url: %w", err)
	}
	ttl, err := cfg.TenantKey.CacheTTLDuration()
	if err != nil {
		return nil, fmt.Errorf("ingot: tenantkey.cache_ttl: %w", err)
	}
	res, err := tenantkey.NewPLCResolver(*endpoint, ttl, tracing.NewTransport())
	if err != nil {
		return nil, fmt.Errorf("ingot: tenantkey: %w", err)
	}
	return tenantkey.NewRequestSource(res), nil
}

// provideKeyProofs is the per-access-key delegation store registry: the IAM
// service deposits each key's Hilt-issued chains into its own store and
// stashes that store on the request context, from which the network read
// tier resolves per-space /content/retrieve proof chains scoped to the
// requesting key.
func provideKeyProofs() *iam.KeyProofs {
	return iam.NewKeyProofs()
}

// provideVerificationKeyCache is the derived-SigV4-key cache shared by the
// IAM fast path (which fills and reads it) and the revocation consumer
// (which clears a revoked key's entries).
func provideVerificationKeyCache() *iam.VerificationKeyCache {
	return iam.NewVerificationKeyCache()
}

// provideTenantCache is the per-access-key tenant DID cache shared by the IAM
// service (fills it from Hilt, reads it on the fast path) and the revocation
// consumer (clears a revoked key's entry).
func provideTenantCache() *iam.TenantCache {
	return iam.NewTenantCache()
}

// provideIAMService adapts the hilt client to versitygw's IAM seam: a request
// signed with a hilt-issued access key is authorized locally when the caches
// hold its verification key + covering delegation chains, else by Hilt's
// /s3/request/authorize — whose response replenishes the caches. Either way
// the gateway verifies the signature with the derived key.
func provideIAMService(c *hiltclient.Client, proofs *iam.KeyProofs, keys *iam.VerificationKeyCache, tenants *iam.TenantCache, reg registry.Registry, id identity.Identity, logger *zap.Logger) auth.IAMService {
	return iam.New(c, proofs, keys, tenants,
		iam.WithLocalAuthorization(id.DID(), reg),
		iam.WithLogger(logger))
}

// provideRevocationConsumer builds the revocation-firehose consumer: the
// swarf client streams revocation records, the postgres cursor store
// persists the resume point, and iam.Revoker clears the per-access-key
// caches a revoked delegation participates in.
func provideRevocationConsumer(cfg config.Config, cursors registry.RevocationCursorStore,
	proofs *iam.KeyProofs, keys *iam.VerificationKeyCache, tenants *iam.TenantCache, logger *zap.Logger) (*revocation.Consumer, error) {
	revURL, err := url.Parse(cfg.RevocationServiceURL)
	if err != nil {
		return nil, fmt.Errorf("ingot: parse revocation_service_url: %w", err)
	}
	revDID, err := did.Parse(cfg.RevocationServiceDID)
	if err != nil {
		return nil, fmt.Errorf("ingot: parse revocation_service_did: %w", err)
	}
	src, err := swarfclient.New(revDID, *revURL)
	if err != nil {
		return nil, fmt.Errorf("ingot: revocation service client: %w", err)
	}
	return revocation.NewConsumer(src, cursors, iam.NewRevoker(proofs, keys, tenants, logger),
		revocation.WithLogger(logger)), nil
}

// registerRevocationConsumer runs the consumer for the app's lifetime:
// OnStart spawns Run on a cancelable context, OnStop cancels and joins it.
func registerRevocationConsumer(lc fx.Lifecycle, c *revocation.Consumer) {
	var cancel context.CancelFunc
	done := make(chan struct{})
	lc.Append(fx.Hook{
		OnStart: func(context.Context) error {
			var ctx context.Context
			ctx, cancel = context.WithCancel(context.Background())
			go func() {
				defer close(done)
				c.Run(ctx)
			}()
			return nil
		},
		OnStop: func(ctx context.Context) error {
			if cancel == nil {
				return nil
			}
			cancel()
			select {
			case <-done:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	})
}

// registryResult exposes the one *registry.Postgres as both collaborator
// interfaces ServerModule needs: registry.Registry (bucket state) and
// logstore.Meta (segment metadata). Production wires a single instance to both,
// matching how New is called directly.
type registryResult struct {
	fx.Out

	Registry          registry.Registry
	Intents           registry.IntentStore
	Locations         registry.LocationStore
	Pieces            registry.StripeStore
	Inclusions        registry.InclusionStore
	Multipart         registry.MultipartStore
	Parks             registry.ParkStore
	Claims            registry.BlobRefStore
	EncParams         registry.EncryptionParamsStore
	RevocationCursors registry.RevocationCursorStore
	CatalogUsage      registry.CatalogUsageStore
	Usage             registry.UsageStore
	Meta              logstore.Meta
}

// provideRegistry wraps the host's pool in the postgres-backed registry and
// exposes it under every interface ServerModule consumes. One *registry.Postgres
// satisfies bucket state (Registry), the upload intents (IntentStore),
// blob locations (LocationStore), stripe pieces (StripeStore), the
// reference index (BlobRefStore), the
// catalog usage sums (CatalogUsageStore), and
// segment metadata (Meta). The hilt client is required: bucket
// create/delete/list are forwarded to Hilt, so forge mode needs
// hilt_url/hilt_did configured.
func provideRegistry(pool *pgxpool.Pool, tasks *taskrunner.Runner) registryResult {
	pg := registry.NewPostgres(pool)
	return registryResult{Registry: pg, Intents: pg, Locations: pg, Pieces: pg, Inclusions: pg, Multipart: pg, Parks: pg, Claims: pg, EncParams: pg, RevocationCursors: pg, CatalogUsage: pg, Usage: pg, Meta: pg}
}

// taskSchema is the Postgres schema the task queues' tables live in, beside
// the rest of ingot's.
const taskSchema = "ingot"

// shardWorkers is how many cached blobs' moves and evictions one instance
// runs at once. Each is a rename or an unlink.
const shardWorkers = 4

// releaseWorkers is how many blobs' releases, and multipart part blobs'
// accepts, one instance runs at once, and how many stripes' releases. Each
// is a round trip to the upload service.
const releaseWorkers = 8

// multipartWorkers is how many multipart uploads' accepts, auto-aborts and
// reaps one instance runs at once. Their other changes run in their requests.
// An accept only queues its parked blobs' accepts, with no round trip.
const multipartWorkers = 4

// provideTaskRunner builds the runner for ingot's durable task queues, over
// the host's pool. The backend registers its handlers (Server.New); the
// migration hook creates its tables and the server starts and stops it.
//
// The runner's node, which tasks on this instance's local disk are placed on,
// is the agent's DID. That names the S3 endpoint rather than the instance, and
// each endpoint has one instance today; a second instance behind the same
// endpoint needs a name of its own.
func provideTaskRunner(cfg config.Config, pool *pgxpool.Pool, id identity.Identity, logger *zap.Logger) (*taskrunner.Runner, error) {
	return taskrunner.New(pool, taskrunner.Options{
		Schema: taskSchema,
		Node:   id.DID().String(),
		Queues: taskQueues(cfg),
		Logger: logger.Named("tasks"),
	})
}

// taskQueues lists the queues in the RFC's order: a task may run sync
// children only on the queues after its own.
func taskQueues(cfg config.Config) []taskrunner.QueueOptions {
	return []taskrunner.QueueOptions{
		{Name: multipartqueue.Name, Workers: multipartWorkers},
		{Name: bucketqueue.Name, Workers: cfg.TaskWorkers.BucketWorkers()},
		{Name: spaceshardqueue.Name, Workers: releaseWorkers},
		{Name: spacestripequeue.Name, Workers: releaseWorkers},
		{Name: shardqueue.Name, Workers: shardWorkers},
	}
}

// migrationHookOut feeds the migration PreStartHook into the "ingot_prestart"
// group serverParams collects.
type migrationHookOut struct {
	fx.Out

	Hook PreStartHook `group:"ingot_prestart"`
}

// provideMigrationHook registers ingot's goose migrations as a pre-start hook.
// ingot owns its schema; goose tracks its version at ingot.goose_db_version, so
// this never collides with the host's own migrations on the same database. It
// must run before New (whose log recovery queries the registry), which the
// PreStartHook ordering guarantees.
func provideMigrationHook(pool *pgxpool.Pool, tasks *taskrunner.Runner, logger *zap.Logger) migrationHookOut {
	return migrationHookOut{Hook: func(ctx context.Context) error {
		if err := migrations.Up(ctx, pool, logger); err != nil {
			return fmt.Errorf("ingot: migrations: %w", err)
		}
		if err := tasks.Migrate(ctx); err != nil {
			return fmt.Errorf("ingot: task queue migrations: %w", err)
		}
		return nil
	}}
}

// provideForgeReader builds the network-backed read tier (piri retrieval),
// fronted by a bounded in-memory block cache (see Config.ReadCacheBytes). Blob
// locations resolve from the local blob_locations + shard_inclusions tables
// (the appliance read tier, registry.LocalLocator) rather than the
// indexing-service — same retrieval path, no indexer dependency for reads
// (docs/architecture.md §8). Whole blobs resolve directly; catalog blocks in
// retention-retired segments resolve through their inclusion row to a ranged
// read of the shipped shard, and a stripe's piece through its stripe_pieces
// row. Per-space retrieval authority is the
// request-scoped proof store the IAM service stashes on the context; Forge
// reads it from there, so this reader takes no proof dependency.
func provideForgeReader(cfg config.Config, blobClient blobHTTPClient, id identity.Identity, locations registry.LocationStore, inclusions registry.InclusionStore, pieces registry.StripeStore, logger *zap.Logger) (blockstore.BlockReader, error) {
	firstByte, stall, err := cfg.ReadTimeouts()
	if err != nil {
		return nil, err
	}
	forge, err := blockstore.NewForge(blockstore.ForgeConfig{
		Locator:          registry.NewLocalLocator(locations, inclusions, pieces),
		Signer:           id,
		HTTPClient:       blobClient.Client,
		Logger:           logger,
		FirstByteTimeout: firstByte,
		StallTimeout:     stall,
	})
	if err != nil {
		return nil, err
	}
	return blockstore.NewCached(forge, config.ResolveReadCacheBytes(cfg.ReadCacheBytes)), nil
}

// blobHTTPClient is the one HTTP client for blob transfers with storage
// providers, so the uploader's PUTs and the read tier's retrieval GETs share
// its idle connections. A named type keeps it apart from other *http.Client
// values in the graph.
type blobHTTPClient struct{ *http.Client }

func provideBlobHTTPClient(cfg config.Config, logger *zap.Logger) (blobHTTPClient, error) {
	for _, route := range cfg.BlobRoutes {
		logger.Info("sending blob transfers for an origin to another address",
			zap.String("origin", route.Origin), zap.String("target", route.Target))
	}
	client, err := blobhttp.NewRoutedClient(cfg.BlobMaxIdleConnsPerHost, cfg.BlobRoutes)
	return blobHTTPClient{client}, err
}

// uploaderResult exposes the one *uploader.Forge under every upload seam:
// Uploader (catalog CAR segments), Streaming and Deferred (per-blob body
// uploads), Stripes, Remover and Capturer.
type uploaderResult struct {
	fx.Out

	Uploader  uploader.Uploader
	Deferred  uploader.DeferredBodyUploader
	Streaming uploader.StreamingBodyUploader
	Stripes   uploader.StripeUploader
	Remover   uploader.BlobRemover
	Capturer  uploader.AuthorityCapturer
}

// provideUploader builds the guppy-style edge client that ships to Forge via
// the upload service (/blob/add → /ucan/conclude → /blob/accept → /index/add).
// The same client both ships sealed catalog shards (Uploader) and streams
// individual body blobs (Streaming). In a region that codes (StripeK set) it
// stores each shard and its index as uploader.CatalogCopies copies.
func provideUploader(cfg config.Config, blobClient blobHTTPClient, c *forgeclient.Client, logger *zap.Logger) (uploaderResult, error) {
	f, err := uploader.NewForge(uploader.ForgeConfig{Client: c, PutClient: blobClient.Client, Logger: logger, CatalogStripes: cfg.StripeK > 0})
	if err != nil {
		return uploaderResult{}, err
	}
	return uploaderResult{Uploader: f, Deferred: f, Streaming: f, Stripes: f, Remover: f, Capturer: f}, nil
}
