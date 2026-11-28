package e2e

import (
	"github.com/dexisback/memecached/internal/router"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSlidingWindowIncast(t *testing.T) {
	window := router.NewSlidingWindow(5)
	var inFlight atomic.Int32
	var failed atomic.Bool
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			window.Acquire()
			current := inFlight.Add(1)
			if current > 5 {
				failed.Store(true)
			}
			time.Sleep(10 * time.Millisecond)
			inFlight.Add(-1)
			window.Release(true)
		}()
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("sliding-window workers did not finish")
	}
	if failed.Load() {
		t.Fatal("sliding window allowed more than five in-flight operations")
	}
}
