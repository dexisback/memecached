//this is the 1 in million checker.
//every millionth delete, it checks whether the key is ACTUALLY gone from the cluster. if aint, then delete didnt propagate.
//its cheap and caches real incosistencies so all g (acc to paper )
//called by the "delete" path

//approach : deterministic counter. count % 1000000 == 0 checker

package observability

import (
	"log"
	"sync/atomic"
)

type DeleteMonitor struct {
	count      atomic.Int64
	sampleRate int64
	check      func(key string) bool // true = key still cached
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
	if dm.check(key) { //sampled
		log.Printf("[delete-monitor] INCONSISTENCY: key %q still cached after delete", key)
	}
}
