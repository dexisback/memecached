//request batching
//when the router needs to fetch multiple requests from the same server, it batches em
//TO: combine them in a single UDP packet
//acc to paper - avg batch size = 24 keys

// used by mcrouter
package router

import (
	"bufio"
	"bytes"
	"errors"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/dexisback/memecached/internal/pool"
)

// group keys by the server that owns them
func (r *Router) batchGroups(poolName string, keys []string, clientIP string) (map[pool.Server][]string, error) {
	groups := make(map[pool.Server][]string)
	for _, k := range keys {
		srv, err := r.pickServer(poolName, k, clientIP)
		if err != nil {
			return nil, err
		}
		groups[srv] = append(groups[srv], k)
	}
	return groups, nil
}

// // MultiGet fetches multiple keys, batching by server.
func (r *Router) MultiGet(poolName string, keys []string, clientIP string) (map[string][]byte, error) {
	groups, err := r.batchGroups(poolName, keys, clientIP)
	if err != nil {
		return nil, err
	}

	result := make(map[string][]byte)
	for srv, batch := range groups {
		r.acquire()
		vals, err := r.fetchBatch(srv, batch)
		r.release()
		if err != nil {
			continue
		}
		for k, v := range vals {
			result[k] = v
		}
	}
	return result, nil
}

// fetchbatch sends one UDP request with all keys and parses the response
func (r *Router) fetchBatch(srv pool.Server, keys []string) (map[string][]byte, error) {
	addr := net.JoinHostPort(srv.Addr, strconv.Itoa(srv.UDPPort))
	conn, err := net.Dial("udp", addr)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(UDPTimeout))

	var req bytes.Buffer
	req.WriteString("get ")
	req.WriteString(strings.Join(keys, " "))
	req.WriteString("\r\n")
	if _, err := conn.Write(req.Bytes()); err != nil {
		return nil, err
	}

	//read response:
	buf := make([]byte, 65535) // max UDP payload
	n, err := conn.Read(buf)
	if err != nil {
		return nil, err
	}
	return parseBatchResponse(buf[:n], keys)
}

func parseBatchResponse(data []byte, requested []string) (map[string][]byte, error) {
	wanted := make(map[string]bool, len(requested))
	for _, k := range requested {
		wanted[k] = true
	}

	out := make(map[string][]byte)
	scanner := bufio.NewScanner(bytes.NewReader(data))

	for scanner.Scan() {
		line := scanner.Text()
		if line == "END" {
			break
		}
		if !strings.HasPrefix(line, "VALUE ") {
			return nil, errors.New("bad batch response")
		}
		// VALUE <key> <flags> <bytes>
		parts := strings.Fields(line)
		if len(parts) < 4 {
			return nil, errors.New("bad VALUE line")
		}
		key := parts[1]
		size, err := strconv.Atoi(parts[3])
		if err != nil {
			return nil, err
		}

		// The next `size` bytes are the value, then a trailing \r\n.
		value := make([]byte, size)
		if !scanner.Scan() {
			return nil, errors.New("truncated value")
		}
		// Note: Scanner strips \r\n, so we can't use it for binary-safe values.
		// This is a simplification. Real code reads exact bytes from the conn.
		copy(value, scanner.Bytes())

		if wanted[key] {
			out[key] = value
		}
	}
	return out, scanner.Err()
}

func (r *Router) pickServer(
	poolName string,
	key string,
	clientIP string,
) (pool.Server, error) {
	if err := validateKey(key); err != nil {
		return pool.Server{}, err
	}

	p := r.sm.Get(poolName)
	if p == nil {
		return pool.Server{}, ErrPoolNotFound
	}

	srv := p.Pick(clientIP, key)
	if srv.Addr == "" {
		return pool.Server{}, ErrNoServer
	}

	return srv, nil
}
