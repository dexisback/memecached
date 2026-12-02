// stateless proxy (mcrouter). sits between the clients and the memcached servers
// takes a key -> asks the ServerMap for the right pool -> asks the pool for the right server -> implements sliding window for flow control -> routes the request over UDP(for gets) or TCP(for sets)
// flow control for tcp = sliding window, flow control for UDP = window channel in type Router struct {}
package router

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/dexisback/memecached/internal/gutter"
	"github.com/dexisback/memecached/internal/observability"
	"github.com/dexisback/memecached/internal/pool"
)

const (
	DefaultWindowSize = 16 // max outstanding requests per router
	UDPTimeout        = 500 * time.Millisecond
	TCPTimeout        = 2 * time.Second
	maxUDPDatagram    = 65536
)

var (
	ErrPoolNotFound = errors.New("pool not found")
	ErrNoServer     = errors.New("no server available in pool")
	ErrCacheMiss    = errors.New("cache miss")
	ErrInvalidKey   = errors.New("invalid key")
)

type Router struct {
	sm *ServerMap
	// window chan struct{} //flow control for udp
	window *SlidingWindow
	gutter *gutter.Gutter

	//stats for warmup:
	statMu sync.Mutex
	hits   int64
	misses int64

	stats *observability.Registry
}

func NewRouter(sm *ServerMap, windowSize int, registries ...*observability.Registry) *Router {
	if windowSize <= 0 {
		windowSize = DefaultWindowSize
	}
	stats := observability.NewRegistry()
	if len(registries) > 0 && registries[0] != nil {
		stats = registries[0]
	}
	return &Router{
		sm:     sm,
		window: NewSlidingWindow(windowSize),
		gutter: gutter.New(0),
		stats:  stats,
	}
}

func (r *Router) acquire()             { r.window.Acquire() }
func (r *Router) release(success bool) { r.window.Release(success) }

// RecordHit is called when a get succeeds.
func (r *Router) RecordHit() {
	r.statMu.Lock()
	r.hits++
	r.statMu.Unlock()
}

func (r *Router) RecordMiss() {
	r.statMu.Lock()
	r.misses++
	r.statMu.Unlock()
}

func (r *Router) HitRate() float64 {
	r.statMu.Lock()
	defer r.statMu.Unlock()
	total := r.hits + r.misses
	if total == 0 {
		return 0
	}
	return (float64(r.hits) / float64(total))
}

// SetGutter stores a fallback entry in the router's gutter cache (e.g. after a DB read on server failure).
func (r *Router) SetGutter(key string, value []byte) {
	r.gutter.Set(key, value)
}

// Gutter returns the router's gutter cache for maintenance (such as periodic Sweep) or inspection.
func (r *Router) Gutter() *gutter.Gutter {
	return r.gutter
}

func validateKey(key string) error {
	if key == "" || strings.ContainsAny(key, " \t\r\n") {
		return ErrInvalidKey
	}
	return nil
}

// Get fetches one key through the batched router path.
func (r *Router) Get(poolName, key, clientIP string) ([]byte, error) {
	res, err := r.MultiGet(poolName, []string{key}, clientIP)
	if err != nil {
		return nil, err
	}
	value, ok := res[key]
	if !ok {
		return nil, ErrCacheMiss
	}
	return value, nil
}

// MultiGet groups keys by server and fetches each group through the DAG.
func (r *Router) MultiGet(poolName string, keys []string, clientIP string) (map[string][]byte, error) {
	stats := r.stats.Get(poolName)
	configuredPool := r.sm.Get(poolName)
	groups, err := r.batchGroups(poolName, keys, clientIP)
	if err != nil {
		stats.Misses.Add(int64(len(keys)))
		return nil, err
	}

	result := make(map[string][]byte)
	var resultMu sync.Mutex
	dag := NewDAG()

	for srv, batch := range groups {
		srv, batch := srv, batch
		dag.AddTask(&Task{
			Name: "fetch-" + srv.Addr,
			Run: func(ctx context.Context) error {
				r.acquire()
				values, fetchErr := r.fetchBatch(srv, batch)
				r.release(fetchErr == nil)
				if fetchErr != nil {
					stats.Misses.Add(int64(len(batch)))
					resultMu.Lock()
					for _, key := range batch {
						if value, ok := r.gutter.Get(key); ok {
							result[key] = value
							stats.Hits.Add(1)
						}
					}
					resultMu.Unlock()
					return nil
				}

				// Regional pools keep a second copy in the primary region. A local
				// cache miss is not a transport failure, so try that copy before
				// consulting the gutter (which is reserved for failed backends).
				if regional, ok := configuredPool.(interface {
					Primary(string, string) pool.Server
				}); ok && len(values) < len(batch) {
					missing := make([]string, 0, len(batch)-len(values))
					for _, key := range batch {
						if _, found := values[key]; !found {
							missing = append(missing, key)
						}
					}

					primaryGroups := make(map[pool.Server][]string)
					for _, key := range missing {
						primary := regional.Primary(clientIP, key)
						if primary.Addr != "" {
							primaryGroups[primary] = append(primaryGroups[primary], key)
						}
					}
					for primary, primaryKeys := range primaryGroups {
						r.acquire()
						primaryValues, primaryErr := r.fetchBatch(primary, primaryKeys)
						r.release(primaryErr == nil)
						if primaryErr == nil {
							for key, value := range primaryValues {
								values[key] = value
							}
						}
					}
				}

				stats.Hits.Add(int64(len(values)))
				stats.Misses.Add(int64(len(batch) - len(values)))
				resultMu.Lock()
				for key, value := range values {
					result[key] = value
				}
				resultMu.Unlock()
				return nil
			},
		})
	}

	_ = dag.Run(context.Background())
	return result, nil
}

func (r *Router) getFromServer(srv pool.Server, key string) (value []byte, err error) {
	if srv.Addr == "" || (srv.UDPPort <= 0 && srv.TCPPort <= 0) {
		return nil, ErrNoServer
	}

	r.acquire() //take a slot in the sliding window
	defer func() { r.release(err == nil) }()

	payload := buildGetRequest(key)

	if srv.UDPPort > 0 {
		addr := net.JoinHostPort(srv.Addr, strconv.Itoa(srv.UDPPort))
		conn, err := net.DialTimeout("udp", addr, UDPTimeout)
		if err != nil {
			return nil, err
		}
		defer conn.Close()
		conn.SetDeadline(time.Now().Add(UDPTimeout))

		if _, err := conn.Write(payload); err != nil {
			return nil, err
		}

		buf := make([]byte, maxUDPDatagram)
		n, err := conn.Read(buf)
		if err != nil {
			return nil, err
		}
		return parseGetResponse(bufio.NewReader(bytes.NewReader(buf[:n])), key)
	}

	addr := net.JoinHostPort(srv.Addr, strconv.Itoa(srv.TCPPort))
	conn, err := net.DialTimeout("tcp", addr, TCPTimeout)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(TCPTimeout))

	if _, err := conn.Write(payload); err != nil {
		return nil, err
	}
	return parseGetResponse(bufio.NewReader(conn), key)
}

// parseGetResponse parses a memcached text GET response ("VALUE ...\r\n<bytes>\r\nEND\r\n" or "END\r\n").
func parseGetResponse(br *bufio.Reader, expectedKey string) ([]byte, error) {
	line, err := br.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimRight(line, "\r\n")

	if line == "END" {
		return nil, ErrCacheMiss
	}
	if line == "ERROR" || strings.HasPrefix(line, "CLIENT_ERROR") || strings.HasPrefix(line, "SERVER_ERROR") {
		return nil, errors.New(line)
	}
	if !strings.HasPrefix(line, "VALUE ") {
		return nil, fmt.Errorf("unexpected get response: %q", line)
	}

	fields := strings.Fields(line)
	if len(fields) < 4 {
		return nil, fmt.Errorf("malformed VALUE header: %q", line)
	}
	if fields[1] != expectedKey {
		return nil, fmt.Errorf("unexpected key in response: got %q, want %q", fields[1], expectedKey)
	}

	size, err := strconv.Atoi(fields[3])
	if err != nil || size < 0 {
		return nil, fmt.Errorf("invalid value length in header: %q", line)
	}

	val := make([]byte, size)
	if _, err := io.ReadFull(br, val); err != nil {
		return nil, err
	}

	var trailer [2]byte
	if _, err := io.ReadFull(br, trailer[:]); err != nil {
		return nil, err
	}
	if trailer[0] != '\r' || trailer[1] != '\n' {
		return nil, errors.New("malformed value trailer")
	}

	endLine, err := br.ReadString('\n')
	if err != nil {
		return nil, err
	}
	if strings.TrimRight(endLine, "\r\n") != "END" {
		return nil, fmt.Errorf("expected END after value, got %q", strings.TrimRight(endLine, "\r\n"))
	}

	return val, nil
}

// Set routes a SET request over TCP to all replicas responsible for the key.
func (r *Router) Set(poolName, key string, value []byte) error {
	return r.Storage(poolName, "set", key, value, 0, 0, 0)
}

func (r *Router) Storage(poolName, op, key string, value []byte, flags uint32, exptime int64, leaseToken uint64) error {
	payload := buildStorageRequest(op, key, value, flags, exptime, leaseToken)
	stats := r.stats.Get(poolName)
	err := r.forEachReplica(poolName, key, func(srv pool.Server) error {
		line, err := sendTCPCommand(srv, payload)
		if err != nil {
			return err
		}
		if line != "STORED" {
			return fmt.Errorf("%s failed: %s", op, line)
		}
		stats.Sets.Add(1)
		return nil
	})
	if err == nil && (op == "set" || op == "add" || op == "replace") {
		// The gutter keeps the last full value this router wrote, so a read
		// that fails on a backend can be answered without the database.
		// append and prepend only carry the fragment, not the whole value.
		r.gutter.Set(key, value)
	}
	return err
}

func (r *Router) Increment(poolName, key string, delta uint64, decrement bool) (uint64, error) {
	op := "incr"
	if decrement {
		op = "decr"
	}
	payload := buildNumericRequest(op, key, delta)
	var result uint64
	var parsed bool
	err := r.forEachReplica(poolName, key, func(srv pool.Server) error {
		line, err := sendTCPCommand(srv, payload)
		if err != nil {
			return err
		}
		n, err := strconv.ParseUint(line, 10, 64)
		if err != nil {
			return fmt.Errorf("%s failed: %s", op, line)
		}
		if !parsed {
			result, parsed = n, true
		}
		return nil
	})
	return result, err
}

func (r *Router) Touch(poolName, key string, exptime int64) error {
	payload := buildTouchRequest(key, exptime)
	return r.forEachReplica(poolName, key, func(srv pool.Server) error {
		line, err := sendTCPCommand(srv, payload)
		if err != nil {
			return err
		}
		if line != "TOUCHED" {
			return fmt.Errorf("touch failed: %s", line)
		}
		return nil
	})
}

func (r *Router) CAS(poolName, key string, value []byte, flags uint32, exptime int64, token uint64) error {
	payload := buildCASRequest(key, value, flags, exptime, token)
	err := r.forEachReplica(poolName, key, func(srv pool.Server) error {
		line, err := sendTCPCommand(srv, payload)
		if err != nil {
			return err
		}
		if line != "STORED" {
			return fmt.Errorf("cas failed: %s", line)
		}
		return nil
	})
	if err == nil {
		r.gutter.Set(key, value)
	}
	return err
}

// Delete broadcasts a DELETE over TCP to all replicas responsible for the key.
func (r *Router) Delete(poolName, key string) error {
	payload := buildDeleteRequest(key)
	stats := r.stats.Get(poolName)
	return r.forEachReplica(poolName, key, func(srv pool.Server) error {
		line, err := sendTCPCommand(srv, payload)
		if err != nil {
			return err
		}
		if line != "DELETED" && line != "NOT_FOUND" {
			return fmt.Errorf("delete failed: %s", line)
		}
		stats.Deletes.Add(1)
		return nil
	})
}

func (r *Router) BackendStats(poolName string) (map[string]int64, error) {
	p := r.sm.Get(poolName)
	if p == nil {
		return nil, ErrPoolNotFound
	}
	provider, ok := p.(interface{ Servers() []pool.Server })
	if !ok {
		return nil, ErrNoServer
	}
	result := make(map[string]int64)
	var firstErr error
	for _, srv := range provider.Servers() {
		stats, err := fetchBackendStats(srv)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		for name, value := range stats {
			result[name] += value
		}
	}
	if len(result) == 0 && firstErr != nil {
		return nil, firstErr
	}
	return result, nil
}

func fetchBackendStats(srv pool.Server) (map[string]int64, error) {
	if srv.Addr == "" || srv.TCPPort <= 0 {
		return nil, ErrNoServer
	}
	addr := net.JoinHostPort(srv.Addr, strconv.Itoa(srv.TCPPort))
	conn, err := net.DialTimeout("tcp", addr, TCPTimeout)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(TCPTimeout))
	if _, err := conn.Write([]byte("stats\r\n")); err != nil {
		return nil, err
	}
	result := make(map[string]int64)
	reader := bufio.NewReader(conn)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return nil, err
		}
		fields := strings.Fields(line)
		if len(fields) == 1 && fields[0] == "END" {
			return result, nil
		}
		if len(fields) != 3 || fields[0] != "STAT" {
			continue
		}
		value, err := strconv.ParseInt(fields[2], 10, 64)
		if err == nil {
			result[fields[1]] += value
		}
	}
}

func (r *Router) forEachReplica(poolName, key string, fn func(pool.Server) error) error {
	if err := validateKey(key); err != nil {
		return err
	}

	p := r.sm.Get(poolName)
	if p == nil {
		return ErrPoolNotFound
	}

	servers := p.Replicas(key)
	if len(servers) == 0 {
		return ErrNoServer
	}

	r.gutter.Delete(key)

	var firstErr error
	r.acquire()
	defer func() { r.release(firstErr == nil) }()
	for _, srv := range servers {
		if err := fn(srv); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func sendTCPCommand(srv pool.Server, payload []byte) (string, error) {
	if srv.Addr == "" || srv.TCPPort <= 0 {
		return "", ErrNoServer
	}

	addr := net.JoinHostPort(srv.Addr, strconv.Itoa(srv.TCPPort))
	conn, err := net.DialTimeout("tcp", addr, TCPTimeout)
	if err != nil {
		return "", err
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(TCPTimeout))

	if _, err := conn.Write(payload); err != nil {
		return "", err
	}

	line, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimRight(line, "\r\n"), nil
}
