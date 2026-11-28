package e2e

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dexisback/memecached/internal/observability"
	"github.com/dexisback/memecached/internal/server"
	"github.com/dexisback/memecached/internal/store"
)

func TestSingleNodeConcurrentTextProtocol(t *testing.T) {
	st := store.NewStore(10*1024*1024, observability.NewRegistry())
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := server.New(server.NewHandler(st, observability.NewRegistry()), ln)
	serverDone := make(chan error, 1)
	go func() { serverDone <- srv.Start() }()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			t.Errorf("shutdown: %v", err)
		}
		select {
		case err := <-serverDone:
			if err != nil {
				t.Errorf("server: %v", err)
			}
		case <-time.After(time.Second):
			t.Error("server did not stop")
		}
	}()

	var wg sync.WaitGroup
	var failed atomic.Bool
	for i := 0; i < 10000; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					failed.Store(true)
					t.Errorf("worker %d panicked: %v", i, r)
				}
			}()
			conn, err := net.DialTimeout("tcp", ln.Addr().String(), 10*time.Second)
			if err != nil {
				failed.Store(true)
				t.Errorf("worker %d dial: %v", i, err)
				return
			}
			defer conn.Close()
			_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
			key, value := fmt.Sprintf("k-%d", i), fmt.Sprintf("v-%d", i)
			reader := bufio.NewReader(conn)
			if _, err := fmt.Fprintf(conn, "set %s 0 0 %d\r\n%s\r\n", key, len(value), value); err != nil {
				failed.Store(true)
				t.Errorf("worker %d set write: %v", i, err)
				return
			}
			if line, err := reader.ReadString('\n'); err != nil || strings.TrimSpace(line) != "STORED" {
				failed.Store(true)
				t.Errorf("worker %d set response: %q, %v", i, line, err)
				return
			}
			if _, err := fmt.Fprintf(conn, "get %s\r\n", key); err != nil {
				failed.Store(true)
				t.Errorf("worker %d get write: %v", i, err)
				return
			}
			header, err := reader.ReadString('\n')
			if err != nil || !strings.HasPrefix(header, "VALUE "+key+" ") {
				failed.Store(true)
				t.Errorf("worker %d get header: %q, %v", i, header, err)
				return
			}
			var got string
			var flags, size int
			if _, err := fmt.Sscanf(header, "VALUE %s %d %d", &got, &flags, &size); err != nil {
				failed.Store(true)
				t.Errorf("worker %d parse header: %v", i, err)
				return
			}
			body := make([]byte, size+2)
			if _, err := io.ReadFull(reader, body); err != nil || !bytes.HasPrefix(body, []byte(value)) || !bytes.HasSuffix(body, []byte("\r\n")) {
				failed.Store(true)
				t.Errorf("worker %d get value: %q, %v", i, body, err)
				return
			}
			if end, err := reader.ReadString('\n'); err != nil || strings.TrimSpace(end) != "END" {
				failed.Store(true)
				t.Errorf("worker %d get end: %q, %v", i, end, err)
			}
		}()
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("concurrent set/get workers deadlocked or timed out")
	}
	if failed.Load() {
		t.Fail()
	}
}
