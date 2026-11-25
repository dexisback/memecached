package router

import (
	"sync"
	"time"
)

const (
	WindowMin       = 2
	WindowMax       = 256
	WindowInitial   = 16
	GrowThreshold   = 100 // successes before growing the window
	ShrinkThreshold = 3   // failures before shrinking the window
)

type SlidingWindow struct {
	mu        sync.Mutex
	cond      *sync.Cond
	inFlight  int
	limit     int
	minLimit  int
	maxLimit  int
	successes int
	failures  int
}

func NewSlidingWindow(initial int) *SlidingWindow {
	if initial < WindowMin {
		initial = WindowMin
	}
	if initial > WindowMax {
		initial = WindowMax
	}
	w := &SlidingWindow{
		inFlight: 0,
		limit:    initial,
		minLimit: WindowMin,
		maxLimit: WindowMax,
	}
	w.cond = sync.NewCond(&w.mu)
	return w
}

func (w *SlidingWindow) Acquire() {
	w.mu.Lock()
	// defer w.mu.Unlock()
	for w.inFlight >= w.limit {
		w.cond.Wait()
	}
	w.inFlight++
	w.mu.Unlock()
}

// takes a bool `success` to grow on success and shrink on failure
func (w *SlidingWindow) Release(success bool) {
	w.mu.Lock()
	w.inFlight--
	if success {
		w.successes++
		w.failures = 0
		if w.successes >= GrowThreshold {
			w.limit = min(w.limit*2, w.maxLimit)
			w.successes = 0
		}

	} else {
		w.failures++
		w.successes = 0
		if w.failures >= ShrinkThreshold && w.limit > w.minLimit {
			w.limit = w.limit * (3 / 4) //multiplicative decrease, damn TIL
			w.failures = 0
		}
	}
	w.cond.Signal() //wake up one blocked goroutine
	w.mu.Unlock()
}

// current dynamic window size:
func (w *SlidingWindow) Limit() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.limit
}

// return how many reuqests are currently outstanding
func (w *SlidingWindow) InFlight() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.inFlight
}

// reset restores the initial window size
func (w *SlidingWindow) Reset(initial int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if initial < w.minLimit {
		initial = w.minLimit
	}
	if initial > w.maxLimit {
		initial = w.maxLimit
	}
	w.limit = initial
	w.successes = 0
	w.failures = 0

	_ = time.Now()
}
