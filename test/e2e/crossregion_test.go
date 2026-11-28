package e2e

import (
	"context"
	"github.com/dexisback/memecached/internal/crossregion"
	"github.com/dexisback/memecached/internal/observability"
	"github.com/dexisback/memecached/internal/pool"
	"github.com/dexisback/memecached/internal/router"
	"github.com/dexisback/memecached/internal/server"
	"github.com/dexisback/memecached/internal/store"
	"net"
	"testing"
	"time"
)

func newMarkerRouter(t *testing.T, name string) (*router.Router, func()) {
	t.Helper()
	st := store.NewStore(10*1024*1024, observability.NewRegistry())
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := server.New(server.NewHandler(st, observability.NewRegistry()), ln)
	done := make(chan error, 1)
	go func() { done <- srv.Start() }()
	port := ln.Addr().(*net.TCPAddr).Port
	sm := router.NewServerMap(map[string]pool.Pool{name: pool.NewWildcardPool(name, []pool.Server{{Addr: "127.0.0.1", TCPPort: port}})})
	r := router.NewRouter(sm, 5)
	stop := func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("marker server did not stop")
		}
	}
	return r, stop
}

func TestCrossRegionMarkerLifecycle(t *testing.T) {
	master, stopMaster := newMarkerRouter(t, "master")
	defer stopMaster()
	_, stopReplica := newMarkerRouter(t, "replica")
	defer stopReplica()
	markers := crossregion.NewMarkerManager(master, "master")
	if err := markers.SetMarker("k"); err != nil {
		t.Fatalf("SetMarker: %v", err)
	}
	if !markers.CheckMarker("k") {
		t.Fatal("CheckMarker after SetMarker = false, want true")
	}
	if err := markers.ClearMarker("k"); err != nil {
		t.Fatalf("ClearMarker: %v", err)
	}
	if markers.CheckMarker("k") {
		t.Fatal("CheckMarker after ClearMarker = true, want false")
	}
}
