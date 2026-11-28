package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dexisback/memecached/internal/db"
)

var errCacheMiss = fmt.Errorf("cache miss")

func main() {
	addr := flag.String("addr", "127.0.0.1:11211", "router or memcached address")
	numOps := flag.Int("n", 10000, "number of operations")
	concurrency := flag.Int("c", 50, "number of concurrent workers")
	mode := flag.String("mode", "mixed", "get, set, or mixed")
	keySpace := flag.Int("keys", 1000, "number of unique keys to use")
	dbConnStr := flag.String("db", "postgres://postgres:postgres@127.0.0.1:5432/memcache", "Postgres connection string used to fill cache misses")
	flag.Parse()

	var hits, misses, errors int64
	var totalLatency int64
	var database *db.DB
	if *mode == "get" || *mode == "mixed" {
		var err error
		database, err = db.New(context.Background(), *dbConnStr)
		if err != nil {
			fmt.Printf("Database setup failed: %v\n", err)
			return
		}
		defer database.Close()
	}

	start := time.Now()
	var wg sync.WaitGroup
	sem := make(chan struct{}, *concurrency)

	for i := 0; i < *numOps; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func(opNum int) {
			defer wg.Done()
			defer func() { <-sem }()

			key := "key:" + strconv.Itoa(rand.Intn(*keySpace))

			opStart := time.Now()
			cacheHit, err := doOp(*addr, key, *mode, database)
			atomic.AddInt64(&totalLatency, int64(time.Since(opStart)))

			if err != nil {
				atomic.AddInt64(&errors, 1)
			} else if cacheHit {
				atomic.AddInt64(&hits, 1)
			} else if *mode == "get" || *mode == "mixed" {
				atomic.AddInt64(&misses, 1)
			}
		}(i)
	}

	wg.Wait()
	elapsed := time.Since(start)

	fmt.Printf("Completed %d operations in %v\n", *numOps, elapsed)
	fmt.Printf("Throughput: %.2f ops/sec\n", float64(*numOps)/elapsed.Seconds())
	fmt.Printf("Avg Latency: %.2f ms\n", float64(atomic.LoadInt64(&totalLatency))/float64(*numOps)/float64(time.Millisecond))
	fmt.Printf("Hits: %d, Misses: %d, Errors: %d\n", hits, misses, errors)
}

func doOp(addr, key, mode string, database *db.DB) (bool, error) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		return false, err
	}

	isSet := mode == "set" || (mode == "mixed" && rand.Intn(2) == 0)

	if isSet {
		val := "value-" + strconv.Itoa(rand.Intn(1000))
		return false, writeSet(conn, key, []byte(val))
	}

	_, hit, err := readGet(conn, key)
	if err != nil {
		return false, err
	}
	if hit {
		return true, nil
	}
	if database == nil {
		return false, errCacheMiss
	}
	dbValue, err := database.Read(context.Background(), key)
	if err != nil {
		return false, err
	}
	if err := writeSet(conn, key, []byte(dbValue)); err != nil {
		return false, err
	}
	return false, nil
}

func writeSet(conn net.Conn, key string, value []byte) error {
	if _, err := fmt.Fprintf(conn, "set %s 0 0 %d\r\n%s\r\n", key, len(value), value); err != nil {
		return err
	}
	line, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		return err
	}
	if strings.TrimSpace(line) != "STORED" {
		return fmt.Errorf("set failed: %s", strings.TrimSpace(line))
	}
	return nil
}

func readGet(conn net.Conn, key string) ([]byte, bool, error) {
	if _, err := fmt.Fprintf(conn, "get %s\r\n", key); err != nil {
		return nil, false, err
	}
	reader := bufio.NewReader(conn)
	header, err := reader.ReadString('\n')
	if err != nil {
		return nil, false, err
	}
	header = strings.TrimRight(header, "\r\n")
	if header == "END" {
		return nil, false, nil
	}
	fields := strings.Fields(header)
	if len(fields) < 4 || fields[0] != "VALUE" || fields[1] != key {
		return nil, false, fmt.Errorf("malformed get response: %q", header)
	}
	size, err := strconv.Atoi(fields[3])
	if err != nil || size < 0 {
		return nil, false, fmt.Errorf("invalid get response size: %q", header)
	}
	value := make([]byte, size)
	if _, err := io.ReadFull(reader, value); err != nil {
		return nil, false, err
	}
	var trailer [2]byte
	if _, err := io.ReadFull(reader, trailer[:]); err != nil || string(trailer[:]) != "\r\n" {
		return nil, false, fmt.Errorf("invalid get response trailer")
	}
	if end, err := reader.ReadString('\n'); err != nil || strings.TrimSpace(end) != "END" {
		return nil, false, fmt.Errorf("invalid get response terminator")
	}
	return value, true, nil
}
