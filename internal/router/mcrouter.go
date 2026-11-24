// stateless proxy (mcrouter). sits between the clients and the memcached servers
// takes a key -> asks the ServerMap for the right pool -> asks the pool for the right server -> implements sliding window for flow control -> routes the request over UDP(for gets) or TCP(for sets)
// flow control for tcp = sliding window, flow control for UDP = window channel in type Router struct {}
package router

import (
	"errors"
	"net"
	"strconv"
	"time"

	"github.com/dexisback/memecached/internal/gutter"
	"github.com/dexisback/memecached/internal/pool"
)

const (
	DefaultWindowSize = 16 // max outstanding requests per router
	UDPTimeout        = 500 * time.Millisecond
	TCPTimeout        = 2 * time.Second
)

type Router struct {
	sm     *ServerMap
	window chan struct{} //flow control for udp
	gutter *gutter.Gutter
}

func NewRouter(sm *ServerMap, windowSize int) *Router {
	if windowSize <= 0 {
		windowSize = DefaultWindowSize
	}
	return &Router{
		sm:     sm,
		window: make(chan struct{}, windowSize),
		gutter: gutter.New(0),
	}
}

// takes a slot in the sliding window, blocking if full
func (r *Router) acquire() { r.window <- struct{}{} }

// free a slot
func (r *Router) release() { <-r.window }

// return the corect server handout to the servermap for a given key in the pool
// if clientIP is non empty and the pool is replicated, it picks the client local replica
func (r *Router) pickServer(poolName, key, clientIP string) (pool.Server, error) {
	p := r.sm.Get(poolName)
	if p == nil {
		return pool.Server{}, errors.New("pool not found")
	}

	// Special handling for ReplicatedPool, which needs the client IP
	if rp, ok := p.(*pool.ReplicatedPool); ok && clientIP != "" {
		return rp.Pick(clientIP, key), nil
	}

	// Fallback to standard Pick
	return p.Pick(key), nil
}

// Get implements GET request to the correct server via UDP:
func (r *Router) Get(poolName, key, clientIP string) ([]byte, error) {
	srv, err := r.pickServer(poolName, key, clientIP)
	if err != nil {
		return nil, err
	}

	r.acquire() //take a slot in the sliding window
	defer r.release()

	addr := net.JoinHostPort(srv.Addr, strconv.Itoa(srv.UDPPort)) //dial udp
	conn, err := net.Dial("udp", addr)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	conn.SetDeadline(time.Now().Add(UDPTimeout))

	payload := buildGetRequest(key) //builds get/key/r/n types shi
	if _, err := conn.Write(payload); err != nil {
		return nil, err
	}

	buf := make([]byte, 2048)
	n, err := conn.Read(buf) //read res
	if err != nil {
		if v, ok := r.gutter.Get(key); ok {
			return v, nil
		}
		return nil, err
	}
	return buf[:n], nil
}

// Set routes a SET request via UDP:
func (r *Router) Set(poolName, key string, value []byte) error {
	srv, err := r.pickServer(poolName, key, "")
	if err != nil {
		return err
	}

	r.acquire()
	defer r.release()

	addr := net.JoinHostPort(srv.Addr, strconv.Itoa(srv.TCPPort))
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return err
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(TCPTimeout))

	payload := buildSetRequest(key, value) // formats "set key 0 0 <len>\r\n<value>\r\n"
	_, err = conn.Write(payload)
	if err != nil {
		return err
	}

	// Read "STORED\r\n"
	resp := make([]byte, 128)
	_, err = conn.Read(resp)
	return err
}

// delete broadcasts the delete to all replicas if the pool is replicated
func (r *Router) Delete(poolName, key string) error {
	p := r.sm.Get(poolName)
	if p == nil {
		return errors.New("pool not found")
	}

	r.acquire()
	defer r.release()

	servers := p.Replicas(key)
	var firstErr error
	for _, srv := range servers {
		addr := net.JoinHostPort(srv.Addr, strconv.Itoa(srv.TCPPort))
		conn, err := net.Dial("tcp", addr)
		if err != nil {
			firstErr = err
			continue
		}
		conn.SetDeadline(time.Now().Add(TCPTimeout))
		payload := buildDeleteRequest(key)
		_, err = conn.Write(payload)
		conn.Close()
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
