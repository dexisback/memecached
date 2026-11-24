package observability

import (
	"log"
	"sync/atomic"
)

type DeleteMonitor struct {
	count      atomic.Int64
	sampleRate int64
	check      func(key string) bool // true = key still cached (BAD)
}

func NewDeleteMonitor(sampleRate int64, check func(key string) bool) *DeleteMonitor {
	if sampleRate <= 0 {
		sampleRate = 1_000_000
	}
	return &DeleteMonitor{
		sampleRate: sampleRate,
		check:      check,
	}
}

func (dm *DeleteMonitor) RecordDelete(key string) {
	n := dm.count.Add(1)
	if n%dm.sampleRate != 0 {
		return // not sampled
	}
	// sampled
	if dm.check(key) {
		log.Printf("[delete-monitor] INCONSISTENCY: key %q still cached after delete", key)
	}
}
