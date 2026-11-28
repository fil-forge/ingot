package cmd

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/fx"
	"go.uber.org/fx/fxtest"
	"go.uber.org/zap/zaptest"
)

func TestPprofHandlerServesProfiles(t *testing.T) {
	for _, path := range []string{"/debug/pprof/", "/debug/pprof/heap", "/debug/pprof/allocs", "/debug/pprof/goroutine"} {
		t.Run(path, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			newPprofHandler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
			require.Equal(t, http.StatusOK, recorder.Code, "GET %s", path)
		})
	}
}

func TestPprofModuleServesHeapProfileOnConfiguredAddr(t *testing.T) {
	addr := freeLoopbackAddr(t)
	app := fxtest.New(t, fx.Supply(zaptest.NewLogger(t)), pprofModule(addr))
	app.RequireStart()
	t.Cleanup(app.RequireStop)

	response, err := http.Get("http://" + addr + "/debug/pprof/heap")
	require.NoError(t, err, "GET heap profile")
	defer response.Body.Close()
	require.Equal(t, http.StatusOK, response.StatusCode, "GET heap profile")
}

func TestPprofModuleFailsStartWhenAddrIsTaken(t *testing.T) {
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err, "listen")
	t.Cleanup(func() { _ = busy.Close() })

	app := fxtest.New(t, fx.Supply(zaptest.NewLogger(t)), pprofModule(busy.Addr().String()))
	err = app.Start(context.Background())
	require.ErrorContains(t, err, "starting pprof listener", "Start()")
}

func freeLoopbackAddr(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err, "listen")
	addr := listener.Addr().String()
	require.NoError(t, listener.Close(), "close")
	return addr
}
