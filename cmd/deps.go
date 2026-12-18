package cmd

import (
	"context"
	"fmt"
	"time"

	"github.com/exaring/otelpgx"
	"github.com/fil-forge/libforge/identity"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/fx"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/fil-forge/ingot/config"
)

// loadAgentIdentity builds the agent identity (the issuer of every outbound
// invocation, supplied to ingot.Module) from the identity config: the
// PEM-encoded ed25519 key, wrapped with the configured did:web service DID when
// one is set. Without a service DID the agent identifies by the key's own
// did:key.
func loadAgentIdentity(cfg config.IdentityConfig) (identity.Identity, error) {
	id, err := identity.NewFromPEMFileWithDID(cfg.KeyFile, cfg.ServiceID)
	if err != nil {
		return identity.Identity{}, fmt.Errorf("loading agent identity from %s: %w", cfg.KeyFile, err)
	}
	return id, nil
}

// openPool dials the Postgres registry/meta database. Every query is a span
// on the caller's trace.
func openPool(ctx context.Context, dsn string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parsing postgres dsn: %w", err)
	}
	cfg.ConnConfig.Tracer = otelpgx.NewTracer()
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connecting to postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("pinging postgres: %w", err)
	}
	return pool, nil
}

// providePool is the app's constructor for the pool: it opens the pool (see
// openPool) and closes it when the app stops. fx appends a constructor's
// hooks as it builds the value, before it builds anything that depends on
// it, and runs stop hooks in reverse order, so the pool closes after
// everything that uses it has stopped.
func providePool(ctx context.Context, lc fx.Lifecycle, dsn string) (*pgxpool.Pool, error) {
	pool, err := openPool(ctx, dsn)
	if err != nil {
		return nil, err
	}
	lc.Append(fx.StopHook(pool.Close))
	return pool, nil
}

// buildLogger builds a production zap logger at the given level, with two
// changes. It writes no stack traces: an error's stack ends in the logging
// call, such as the audit logger's, and tells nothing its message does not.
// And it samples only entries below Error level (sampleBelowError), so a
// burst of failed requests logs every one: zap's production sampling dropped
// all but about 100 a second, and with them the request IDs of the rest.
func buildLogger(level string) (*zap.Logger, error) {
	var lvl zap.AtomicLevel
	if err := lvl.UnmarshalText([]byte(level)); err != nil {
		lvl = zap.NewAtomicLevelAt(zap.InfoLevel)
	}
	cfg := zap.NewProductionConfig()
	cfg.Level = lvl
	cfg.Sampling = nil
	cfg.DisableStacktrace = true
	return cfg.Build(zap.WrapCore(sampleBelowError))
}

// Sampling of entries below Error level, as in zap's production config: in
// each second, the first logSampleInitial entries with the same level and
// message, then every logSampleThereafter-th.
const (
	logSampleTick       = time.Second
	logSampleInitial    = 100
	logSampleThereafter = 100
)

// sampleBelowError samples core's entries below Error level and passes every
// entry at Error level and above.
func sampleBelowError(core zapcore.Core) zapcore.Core {
	sampled := zapcore.NewSamplerWithOptions(core, logSampleTick, logSampleInitial, logSampleThereafter)
	return zapcore.NewTee(
		levelRange{Core: sampled, errors: false},
		levelRange{Core: core, errors: true},
	)
}

// levelRange is a core that handles only the entries at Error level and
// above (errors), or only those below it.
type levelRange struct {
	zapcore.Core
	errors bool
}

func (c levelRange) handles(l zapcore.Level) bool {
	return (l >= zapcore.ErrorLevel) == c.errors
}

func (c levelRange) Enabled(l zapcore.Level) bool {
	return c.handles(l) && c.Core.Enabled(l)
}

func (c levelRange) With(fields []zapcore.Field) zapcore.Core {
	return levelRange{Core: c.Core.With(fields), errors: c.errors}
}

func (c levelRange) Check(e zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if !c.handles(e.Level) {
		return ce
	}
	return c.Core.Check(e, ce)
}
