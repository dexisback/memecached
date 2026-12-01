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
	"io"
	"log"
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

// fetchBatch sends one GET request for all keys and parses the response.
func (r *Router) fetchBatch(srv pool.Server, keys []string) (map[string][]byte, error) {
	network := "tcp"
	port := srv.TCPPort
	timeout := TCPTimeout
	if srv.UDPPort > 0 {
		network = "udp"
		port = srv.UDPPort
		timeout = UDPTimeout
	}
	if port <= 0 {
		return nil, ErrNoServer
	}

	addr := net.JoinHostPort(srv.Addr, strconv.Itoa(port))
	conn, err := net.DialTimeout(network, addr, timeout)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(timeout))

	var req bytes.Buffer
	req.WriteString("get ")
	req.WriteString(strings.Join(keys, " "))
	req.WriteString("\r\n")
	if _, err := conn.Write(req.Bytes()); err != nil {
		return nil, err
	}

	buf := make([]byte, maxUDPDatagram)
	n, err := conn.Read(buf)
	if err != nil {
		return nil, err
	}
	return parseBatchResponse(conn, buf[:n], keys)
}

func parseBatchResponse(conn net.Conn, initialBuf []byte, requested []string) (map[string][]byte, error) {
	wanted := make(map[string]bool, len(requested))
	for _, k := range requested {
		wanted[k] = true
	}

	out := make(map[string][]byte)
	reader := bufio.NewReader(io.MultiReader(bytes.NewReader(initialBuf), conn))

	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return nil, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "END" {
			return out, nil
		}
		if !strings.HasPrefix(line, "VALUE ") {
			return nil, errors.New("bad batch response")
		}

		parts := strings.Fields(line)
		if len(parts) < 4 {
			return nil, errors.New("bad VALUE line")
		}
		key := parts[1]
		size, err := strconv.Atoi(parts[3])
		if err != nil || size < 0 {
			return nil, errors.New("invalid value length")
		}

		value := make([]byte, size)
		if _, err := io.ReadFull(reader, value); err != nil {
			return nil, err
		}
		var trailer [2]byte
		if _, err := io.ReadFull(reader, trailer[:]); err != nil {
			return nil, err
		}
		if trailer[0] != '\r' || trailer[1] != '\n' {
			return nil, errors.New("malformed value trailer")
		}

		if wanted[key] {
			out[key] = value
		}
	}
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
	log.Printf("[mcrouter] key=%q pool=%s -> %s:%d", key, poolName, srv.Addr, srv.TCPPort)

	return srv, nil
}
