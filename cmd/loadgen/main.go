package main

import (
	"flag"
	"fmt"
	"math/rand"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:11211", "router or memcached address")
	numOps := flag.Int("n", 10000, "number of operations")
	concurrency := flag.Int("c", 50, "number of concurrent workers")
	mode := flag.String("mode", "mixed", "get, set, or mixed")
	keySpace := flag.Int("keys", 1000, "number of unique keys to use")
	flag.Parse()

	var hits, misses, errors int64
	var totalLatency int64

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
			err := doOp(*addr, key, *mode)
			atomic.AddInt64(&totalLatency, int64(time.Since(opStart)))

			if err != nil {
				atomic.AddInt64(&errors, 1)
			} else if *mode == "get" || *mode == "mixed" {
				atomic.AddInt64(&hits, 1)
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

func doOp(addr, key, mode string) error {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return err
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(2 * time.Second))

	isSet := mode == "set" || (mode == "mixed" && rand.Intn(2) == 0)

	if isSet {
		val := "value-" + strconv.Itoa(rand.Intn(1000))
		req := fmt.Sprintf("set %s 0 0 %d\r\n%s\r\n", key, len(val), val)
		if _, err := conn.Write([]byte(req)); err != nil {
			return err
		}
		buf := make([]byte, 1024)
		_, err = conn.Read(buf)
		return err
	}

	req := fmt.Sprintf("get %s\r\n", key)
	if _, err := conn.Write([]byte(req)); err != nil {
		return err
	}
	buf := make([]byte, 4096)
	n, err := conn.Read(buf)
	if err != nil {
		return err
	}
	if n < 3 || string(buf[:3]) == "END" {
		return fmt.Errorf("miss")
	}
	return nil
}
