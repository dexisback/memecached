package region

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dexisback/memecached/internal/observability"
	"github.com/dexisback/memecached/internal/pool"
	"github.com/dexisback/memecached/internal/router"
	"github.com/dexisback/memecached/internal/store"
)

func startMockTCPCache(t *testing.T) (pool.Server, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}

	var mu sync.Mutex
	kv := make(map[string][]byte)

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				r := bufio.NewReader(c)
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						return
					}
					parts := strings.Fields(strings.TrimRight(line, "\r\n"))
					if len(parts) == 0 {
						return
					}
					switch parts[0] {
					case "get":
						mu.Lock()
						v, ok := kv[parts[1]]
						mu.Unlock()
						if ok {
							_, _ = c.Write([]byte(fmt.Sprintf("VALUE %s 0 %d\r\n", parts[1], len(v))))
							_, _ = c.Write(v)
							_, _ = c.Write([]byte("\r\nEND\r\n"))
						} else {
							_, _ = c.Write([]byte("END\r\n"))
						}
					case "set":
						n, err := strconv.Atoi(parts[4])
						if err != nil || n < 0 {
							_, _ = c.Write([]byte("CLIENT_ERROR bad length\r\n"))
							continue
						}
						val := make([]byte, n)
						if _, err := io.ReadFull(r, val); err != nil {
							return
						}
						var tr [2]byte
						if _, err := io.ReadFull(r, tr[:]); err != nil {
							return
						}
						mu.Lock()
						kv[parts[1]] = val
						mu.Unlock()
						_, _ = c.Write([]byte("STORED\r\n"))
					case "delete":
						mu.Lock()
						delete(kv, parts[1])
						mu.Unlock()
						_, _ = c.Write([]byte("DELETED\r\n"))
					}
				}
			}(conn)
		}
	}()

	addr, portStr, _ := net.SplitHostPort(ln.Addr().String())
	port, _ := strconv.Atoi(portStr)
	return pool.Server{Addr: addr, TCPPort: port}, func() { _ = ln.Close() }
}

func TestWarmupGetPopulatesColdAndHoldOff(t *testing.T) {
	coldSrv, stopCold := startMockTCPCache(t)
	defer stopCold()
	warmSrv, stopWarm := startMockTCPCache(t)
	defer stopWarm()

	coldRouter := router.NewRouter(router.NewServerMap(map[string]pool.Pool{
		"app": pool.NewWildcardPool("app", []pool.Server{coldSrv}),
	}), 4)
	warmRouter := router.NewRouter(router.NewServerMap(map[string]pool.Pool{
		"app": pool.NewWildcardPool("app", []pool.Server{warmSrv}),
	}), 4)

	st := store.NewStore(4*1024*1024, observability.NewRegistry())
	w := NewWarmup(coldRouter, warmRouter, st, "app", time.Minute)

	// Populate only warm cluster.
	if err := warmRouter.Set("app", "user:1", []byte("alice")); err != nil {
		t.Fatalf("warm Set: %v", err)
	}

	// First Get misses cold, hits warm, and warms cold.
	got, ok := w.Get("user:1", "10.0.0.1")
	if !ok || string(got) != "alice" {
		t.Fatalf("first Get got (%q, %v), want (alice, true)", got, ok)
	}

	// Second Get hits cold directly.
	got, ok = w.Get("user:1", "10.0.0.1")
	if !ok || string(got) != "alice" {
		t.Fatalf("second Get got (%q, %v), want (alice, true)", got, ok)
	}
	if coldRouter.HitRate() <= 0 {
		t.Fatalf("expected cold HitRate > 0, got %v", coldRouter.HitRate())
	}

	// Delete on empty cold store still triggers 2s hold-off.
	st.Delete("user:2")
	if err := w.Set("user:2", []byte("stale")); !errors.Is(err, ErrHoldOff) {
		t.Fatalf("expected ErrHoldOff after delete, got %v", err)
	}
	if _, err := coldRouter.Get("app", "user:2", ""); !errors.Is(err, router.ErrCacheMiss) {
		t.Fatalf("expected user:2 not to be written during hold-off, got %v", err)
	}

	// Missing in both clusters returns false.
	if _, ok := w.Get("missing", ""); ok {
		t.Fatalf("expected miss in both clusters")
	}
}

func TestWarmupTickDeactivationAndRaces(t *testing.T) {
	coldSrv, stopCold := startMockTCPCache(t)
	defer stopCold()
	warmSrv, stopWarm := startMockTCPCache(t)
	defer stopWarm()

	coldRouter := router.NewRouter(router.NewServerMap(map[string]pool.Pool{
		"app": pool.NewWildcardPool("app", []pool.Server{coldSrv}),
	}), 4)
	warmRouter := router.NewRouter(router.NewServerMap(map[string]pool.Pool{
		"app": pool.NewWildcardPool("app", []pool.Server{warmSrv}),
	}), 4)

	st := store.NewStore(4*1024*1024, observability.NewRegistry())
	w := NewWarmup(coldRouter, warmRouter, st, "app", 20*time.Millisecond)

	// Concurrent Delete + LastDeleted + Get + Tick for -race verification.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			key := fmt.Sprintf("k:%d", id)
			st.Delete(key)
			_ = w.Set(key, []byte("v"))
			_, _ = w.Get(key, "")
			w.Tick()
		}(i)
	}
	wg.Wait()

	time.Sleep(30 * time.Millisecond)
	w.Tick()
	if w.Active() {
		t.Fatalf("expected warmup to deactivate after deadline")
	}
}
