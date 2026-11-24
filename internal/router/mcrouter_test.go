package router

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/dexisback/memecached/internal/pool"
)

func startTestTCPServer(t *testing.T, bindIP string) (pool.Server, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", net.JoinHostPort(bindIP, "0"))
	if err != nil {
		t.Fatalf("listen tcp on %s: %v", bindIP, err)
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
						if len(parts) != 2 {
							_, _ = c.Write([]byte("ERROR\r\n"))
							continue
						}
						mu.Lock()
						v, ok := kv[parts[1]]
						mu.Unlock()
						if ok {
							hdr := fmt.Sprintf("VALUE %s 0 %d\r\n", parts[1], len(v))
							_, _ = c.Write([]byte(hdr))
							_, _ = c.Write(v)
							_, _ = c.Write([]byte("\r\nEND\r\n"))
						} else {
							_, _ = c.Write([]byte("END\r\n"))
						}
					case "set":
						if len(parts) != 5 {
							_, _ = c.Write([]byte("ERROR\r\n"))
							continue
						}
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
						if len(parts) != 2 {
							_, _ = c.Write([]byte("ERROR\r\n"))
							continue
						}
						mu.Lock()
						delete(kv, parts[1])
						mu.Unlock()
						_, _ = c.Write([]byte("DELETED\r\n"))
					default:
						_, _ = c.Write([]byte("ERROR\r\n"))
					}
				}
			}(conn)
		}
	}()

	addr, portStr, _ := net.SplitHostPort(ln.Addr().String())
	port, _ := strconv.Atoi(portStr)
	return pool.Server{Addr: addr, TCPPort: port}, func() { _ = ln.Close() }
}

func TestRouterTCPSetGetDelete(t *testing.T) {
	srv, stop := startTestTCPServer(t, "127.0.0.1")
	defer stop()

	sm := NewServerMap(map[string]pool.Pool{
		"wildcard": pool.NewWildcardPool("wildcard", []pool.Server{srv}),
		"app":      pool.NewAppPool("app", []pool.Server{srv}),
	})
	r := NewRouter(sm, 4)

	// Large payload containing \r\n bytes (> 2048 bytes).
	val := bytes.Repeat([]byte("hello\r\nworld!"), 300)
	if err := r.Set("wildcard", "k1", val); err != nil {
		t.Fatalf("Set failed: %v", err)
	}

	got, err := r.Get("wildcard", "k1", "10.0.0.1")
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if !bytes.Equal(got, val) {
		t.Fatalf("Get mismatch: got len=%d, want len=%d", len(got), len(val))
	}

	if err := r.Delete("wildcard", "k1"); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}

	if _, err := r.Get("wildcard", "k1", "10.0.0.1"); !errors.Is(err, ErrCacheMiss) {
		t.Fatalf("expected ErrCacheMiss after delete, got %v", err)
	}

	// App pool smoke test
	if err := r.Set("app", "appkey", []byte("v")); err != nil {
		t.Fatalf("App Set failed: %v", err)
	}
	gotApp, err := r.Get("app", "appkey", "")
	if err != nil || string(gotApp) != "v" {
		t.Fatalf("App Get got (%q, %v), want (%q, nil)", gotApp, err, "v")
	}
}

func TestRouterUDPGet(t *testing.T) {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen udp: %v", err)
	}
	defer pc.Close()

	go func() {
		buf := make([]byte, 1024)
		for {
			n, addr, err := pc.ReadFrom(buf)
			if err != nil {
				return
			}
			req := strings.TrimSpace(string(buf[:n]))
			if req == "get ukey" {
				resp := "VALUE ukey 0 5\r\nhello\r\nEND\r\n"
				_, _ = pc.WriteTo([]byte(resp), addr)
			} else {
				_, _ = pc.WriteTo([]byte("END\r\n"), addr)
			}
		}
	}()

	addr, portStr, _ := net.SplitHostPort(pc.LocalAddr().String())
	port, _ := strconv.Atoi(portStr)
	srv := pool.Server{Addr: addr, UDPPort: port}

	r := NewRouter(NewServerMap(map[string]pool.Pool{
		"wc": pool.NewWildcardPool("wc", []pool.Server{srv}),
	}), 0)

	got, err := r.Get("wc", "ukey", "")
	if err != nil || string(got) != "hello" {
		t.Fatalf("UDP Get got (%q, %v), want (hello, nil)", got, err)
	}

	if _, err := r.Get("wc", "missing", ""); !errors.Is(err, ErrCacheMiss) {
		t.Fatalf("UDP Get missing got %v, want ErrCacheMiss", err)
	}
}

func TestRouterReplicatedPool(t *testing.T) {
	s1, stop1 := startTestTCPServer(t, "127.0.0.1")
	defer stop1()

	ln2, err := net.Listen("tcp", "127.0.0.2:0")
	if err != nil {
		t.Skipf("127.0.0.2 unavailable: %v", err)
	}
	_ = ln2.Close()

	s2, stop2 := startTestTCPServer(t, "127.0.0.2")
	defer stop2()

	rp := pool.NewReplicatedPool("rep", []pool.Server{s1, s2}, 2)
	r := NewRouter(NewServerMap(map[string]pool.Pool{"rep": rp}), 4)

	if err := r.Set("rep", "shared", []byte("replicated-val")); err != nil {
		t.Fatalf("Replicated Set failed: %v", err)
	}

	for i := 0; i < 10; i++ {
		clientIP := fmt.Sprintf("10.1.0.%d", i)
		got, err := r.Get("rep", "shared", clientIP)
		if err != nil || string(got) != "replicated-val" {
			t.Fatalf("Replicated Get for %s got (%q, %v)", clientIP, got, err)
		}
	}

	if err := r.Delete("rep", "shared"); err != nil {
		t.Fatalf("Replicated Delete failed: %v", err)
	}
	for i := 0; i < 10; i++ {
		clientIP := fmt.Sprintf("10.1.0.%d", i)
		if _, err := r.Get("rep", "shared", clientIP); !errors.Is(err, ErrCacheMiss) {
			t.Fatalf("expected ErrCacheMiss for %s after delete, got %v", clientIP, err)
		}
	}
}

func TestRouterRegionalFallbackAndGutter(t *testing.T) {
	localSrv, stopLocal := startTestTCPServer(t, "127.0.0.1")
	defer stopLocal()
	primarySrv, stopPrimary := startTestTCPServer(t, "127.0.0.1")
	defer stopPrimary()

	reg := pool.NewRegionalPool("reg", []pool.Server{localSrv}, []pool.Server{primarySrv})
	primOnly := pool.NewWildcardPool("prim", []pool.Server{primarySrv})

	r := NewRouter(NewServerMap(map[string]pool.Pool{
		"reg":  reg,
		"prim": primOnly,
	}), 4)

	// Populate only primarySrv, localSrv misses -> RegionalPool should fall back to primary.
	if err := r.Set("prim", "coldkey", []byte("from-primary")); err != nil {
		t.Fatalf("Set primary failed: %v", err)
	}

	got, err := r.Get("reg", "coldkey", "10.0.0.5")
	if err != nil || string(got) != "from-primary" {
		t.Fatalf("Regional fallback got (%q, %v), want (from-primary, nil)", got, err)
	}

	// Normal cache miss should NOT return gutter value.
	r.SetGutter("misskey", []byte("stale-gutter"))
	if _, err := r.Get("reg", "misskey", ""); !errors.Is(err, ErrCacheMiss) {
		t.Fatalf("expected ErrCacheMiss on live servers even with gutter populated, got %v", err)
	}

	// Stop both servers -> transport failure should consult gutter.
	stopLocal()
	stopPrimary()

	gotGutter, err := r.Get("reg", "misskey", "")
	if err != nil || string(gotGutter) != "stale-gutter" {
		t.Fatalf("Gutter fallback got (%q, %v), want (stale-gutter, nil)", gotGutter, err)
	}

	// Delete invalidates gutter entry even if backend is down.
	_ = r.Delete("reg", "misskey")
	if _, err := r.Get("reg", "misskey", ""); err == nil {
		t.Fatalf("expected error after gutter deletion with down servers")
	}
}

func TestRouterErrorHandling(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				buf := make([]byte, 512)
				_, _ = conn.Read(buf)
				_, _ = conn.Write([]byte("SERVER_ERROR out of memory\r\n"))
			}(c)
		}
	}()

	addr, portStr, _ := net.SplitHostPort(ln.Addr().String())
	port, _ := strconv.Atoi(portStr)
	errSrv := pool.Server{Addr: addr, TCPPort: port}

	r := NewRouter(NewServerMap(map[string]pool.Pool{
		"errpool": pool.NewWildcardPool("errpool", []pool.Server{errSrv}),
		"empty":   pool.NewWildcardPool("empty", nil),
	}), 4)

	if err := r.Set("errpool", "k", []byte("v")); err == nil || !strings.Contains(err.Error(), "SERVER_ERROR") {
		t.Fatalf("expected SERVER_ERROR on Set, got %v", err)
	}
	if err := r.Delete("errpool", "k"); err == nil || !strings.Contains(err.Error(), "SERVER_ERROR") {
		t.Fatalf("expected SERVER_ERROR on Delete, got %v", err)
	}
	if _, err := r.Get("missing-pool", "k", ""); !errors.Is(err, ErrPoolNotFound) {
		t.Fatalf("expected ErrPoolNotFound, got %v", err)
	}
	if err := r.Set("empty", "k", []byte("v")); !errors.Is(err, ErrNoServer) {
		t.Fatalf("expected ErrNoServer for empty pool Set, got %v", err)
	}
	if _, err := r.Get("empty", "k", ""); !errors.Is(err, ErrNoServer) {
		t.Fatalf("expected ErrNoServer for empty pool Get, got %v", err)
	}
	if err := r.Set("errpool", "bad key", []byte("v")); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("expected ErrInvalidKey for key with space, got %v", err)
	}
}
