package cmd

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.uber.org/fx"
	"go.uber.org/fx/fxtest"
	"go.uber.org/zap/zaptest"
)

func TestPprofHandlerServesProfiles(t *testing.T) {
	for _, path := range []string{"/debug/pprof/", "/debug/pprof/heap", "/debug/pprof/allocs", "/debug/pprof/goroutine"} {
		t.Run(path, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			newPprofHandler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
			if recorder.Code != http.StatusOK {
				t.Fatalf("GET %s: status %d, want 200", path, recorder.Code)
			}
		})
	}
}

func TestPprofModuleServesHeapProfileOnConfiguredAddr(t *testing.T) {
	addr := freeLoopbackAddr(t)
	app := fxtest.New(t, fx.Supply(zaptest.NewLogger(t)), pprofModule(addr))
	app.RequireStart()
	t.Cleanup(app.RequireStop)

	response, err := http.Get("http://" + addr + "/debug/pprof/heap")
	if err != nil {
		t.Fatalf("GET heap profile: %v", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("GET heap profile: status %d, want 200", response.StatusCode)
	}
}

func TestPprofModuleFailsStartWhenAddrIsTaken(t *testing.T) {
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = busy.Close() })

	app := fxtest.New(t, fx.Supply(zaptest.NewLogger(t)), pprofModule(busy.Addr().String()))
	err = app.Start(context.Background())
	if err == nil || !strings.Contains(err.Error(), "starting pprof listener") {
		t.Fatalf("Start() error = %v, want one starting with the pprof listener", err)
	}
}

func freeLoopbackAddr(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	return addr
}
