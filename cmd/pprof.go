package cmd

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	httppprof "net/http/pprof"
	"time"

	"go.uber.org/fx"
	"go.uber.org/zap"
)

// pprofModule serves Go's runtime profiles on a listener of their own, apart
// from the S3 listener, when pprofAddr is set. Config.Validate refuses an
// address whose host is not a loopback one.
func pprofModule(pprofAddr string) fx.Option {
	if pprofAddr == "" {
		return fx.Options()
	}
	return fx.Invoke(func(lc fx.Lifecycle, logger *zap.Logger) {
		server := &http.Server{
			Handler:           newPprofHandler(),
			ReadHeaderTimeout: 10 * time.Second,
		}
		lc.Append(fx.Hook{
			OnStart: func(context.Context) error {
				// Listen here rather than in the goroutine, so a busy address
				// stops the daemon from starting instead of being logged and
				// forgotten.
				listener, err := net.Listen("tcp", pprofAddr)
				if err != nil {
					return fmt.Errorf("starting pprof listener on %s: %w", pprofAddr, err)
				}
				logger.Info("serving pprof", zap.String("addr", listener.Addr().String()))
				go func() {
					if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
						logger.Error("pprof listener failed", zap.Error(err))
					}
				}()
				return nil
			},
			OnStop: func(ctx context.Context) error {
				return server.Shutdown(ctx)
			},
		})
	})
}

// newPprofHandler routes /debug/pprof/ to the net/http/pprof handlers on a
// mux of its own. Importing net/http/pprof also registers them on
// http.DefaultServeMux, which nothing in ingot serves.
func newPprofHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", httppprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", httppprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", httppprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", httppprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", httppprof.Trace)
	return mux
}
