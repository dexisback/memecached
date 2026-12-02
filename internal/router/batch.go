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

const (
	// maxUDPPayload keeps a batched GET inside one datagram: below the 1500
	// byte Ethernet MTU once the IP and UDP headers are subtracted, so the
	// kernel never fragments it.
	maxUDPPayload = 1400
	// maxBatchKeys bounds a request even when the keys are very short.
	maxBatchKeys = 24
)

var errIncompleteBatch = errors.New("incomplete batch response")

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

// splitBatch cuts a server's keys into requests that each fit one datagram:
// "get " + every key + a space + the CRLF must stay under maxUDPPayload.
func splitBatch(keys []string) [][]string {
	var batches [][]string
	var current []string
	size := len("get ")
	for _, key := range keys {
		need := len(key) + 1
		if len(current) > 0 && (len(current) >= maxBatchKeys || size+need > maxUDPPayload) {
			batches = append(batches, current)
			current = nil
			size = len("get ")
		}
		current = append(current, key)
		size += need
	}
	if len(current) > 0 {
		batches = append(batches, current)
	}
	return batches
}

func buildMultiGetRequest(keys []string) []byte {
	var req bytes.Buffer
	req.WriteString("get ")
	req.WriteString(strings.Join(keys, " "))
	req.WriteString("\r\n")
	return req.Bytes()
}

// fetchBatch reads all keys from one server. UDP gets are split to fit the MTU;
// a lost or truncated datagram is re-read over TCP instead of dropping values.
func (r *Router) fetchBatch(srv pool.Server, keys []string) (map[string][]byte, error) {
	out := make(map[string][]byte, len(keys))
	if srv.UDPPort > 0 {
		for _, batch := range splitBatch(keys) {
			values, err := r.fetchUDPBatch(srv, batch)
			if err != nil {
				values, err = r.fetchTCPBatch(srv, batch)
				if err != nil {
					return nil, err
				}
			}
			for key, value := range values {
				out[key] = value
			}
		}
		return out, nil
	}

	values, err := r.fetchTCPBatch(srv, keys)
	if err != nil {
		return nil, err
	}
	return values, nil
}

// fetchUDPBatch sends one GET and parses the datagram reply. A reply without
// its END trailer was cut off (the value outgrew the datagram), and reports an
// error so the caller can retry the same keys over TCP.
func (r *Router) fetchUDPBatch(srv pool.Server, keys []string) (map[string][]byte, error) {
	if srv.UDPPort <= 0 {
		return nil, ErrNoServer
	}
	addr := net.JoinHostPort(srv.Addr, strconv.Itoa(srv.UDPPort))
	conn, err := net.DialTimeout("udp", addr, UDPTimeout)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(UDPTimeout))

	if _, err := conn.Write(buildMultiGetRequest(keys)); err != nil {
		return nil, err
	}

	buf := make([]byte, maxUDPDatagram)
	n, err := conn.Read(buf)
	if err != nil {
		return nil, err
	}

	wanted := make(map[string]bool, len(keys))
	for _, k := range keys {
		wanted[k] = true
	}
	values, ended, err := parseBatchValues(bufio.NewReader(bytes.NewReader(buf[:n])), wanted)
	if err != nil {
		return nil, err
	}
	if !ended {
		return nil, errIncompleteBatch
	}
	return values, nil
}

func (r *Router) fetchTCPBatch(srv pool.Server, keys []string) (map[string][]byte, error) {
	if srv.TCPPort <= 0 {
		return nil, ErrNoServer
	}
	addr := net.JoinHostPort(srv.Addr, strconv.Itoa(srv.TCPPort))
	conn, err := net.DialTimeout("tcp", addr, TCPTimeout)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(TCPTimeout))

	if _, err := conn.Write(buildMultiGetRequest(keys)); err != nil {
		return nil, err
	}

	wanted := make(map[string]bool, len(keys))
	for _, k := range keys {
		wanted[k] = true
	}
	values, ended, err := parseBatchValues(bufio.NewReader(conn), wanted)
	if err != nil {
		return nil, err
	}
	if !ended {
		return nil, errIncompleteBatch
	}
	return values, nil
}

// parseBatchValues reads VALUE blocks until END and reports whether END was
// seen: over UDP a missing END means the datagram was truncated.
func parseBatchValues(reader *bufio.Reader, wanted map[string]bool) (map[string][]byte, bool, error) {
	out := make(map[string][]byte)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return out, false, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "END" {
			return out, true, nil
		}
		if !strings.HasPrefix(line, "VALUE ") {
			return out, false, errors.New("bad batch response")
		}

		parts := strings.Fields(line)
		if len(parts) < 4 {
			return out, false, errors.New("bad VALUE line")
		}
		key := parts[1]
		size, err := strconv.Atoi(parts[3])
		if err != nil || size < 0 {
			return out, false, errors.New("invalid value length")
		}

		value := make([]byte, size)
		if _, err := io.ReadFull(reader, value); err != nil {
			return out, false, err
		}
		var trailer [2]byte
		if _, err := io.ReadFull(reader, trailer[:]); err != nil {
			return out, false, err
		}
		if trailer[0] != '\r' || trailer[1] != '\n' {
			return out, false, errors.New("malformed value trailer")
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
