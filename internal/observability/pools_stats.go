//per pool statistics
//hit rate, miss rate, evictions, item count, total bytes (for each pool)

// pools and routers push stats to it, and /stats reads them
package observability

import (
	"sync"
	"sync/atomic"
)

type Stats struct {
	Hits      atomic.Int64
	Misses    atomic.Int64
	Sets      atomic.Int64
	Deletes   atomic.Int64
	Evictions atomic.Int64
	Items     atomic.Int64
	Bytes     atomic.Int64
}

type Snapshot struct {
	Hits      int64
	Misses    int64
	Sets      int64
	Deletes   int64
	Evictions int64
	Items     int64
	Bytes     int64
	HitRate   float64
}

func (s *Stats) Snapshot() Snapshot {
	h := s.Hits.Load()
	m := s.Misses.Load()
	var rate float64
	if h+m > 0 {
		rate = float64(h) / float64(h+m)
	}
	return Snapshot{
		Hits:      h,
		Misses:    m,
		Sets:      s.Sets.Load(),
		Deletes:   s.Deletes.Load(),
		Evictions: s.Evictions.Load(),
		Items:     s.Items.Load(),
		Bytes:     s.Bytes.Load(),
		HitRate:   rate,
	}
}

// registry tracks stats for all pools
type Registry struct {
	mu    sync.RWMutex
	pools map[string]*Stats
}

func NewRegistry() *Registry {
	return &Registry{
		pools: make(map[string]*Stats),
	}
}

// Get returns the Stats for a pool, creating it if it doesn't exist.
func (r *Registry) Get(poolName string) *Stats {
	r.mu.RLock()
	s, ok := r.pools[poolName]
	r.mu.RUnlock()
	if ok {
		return s
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if s, ok := r.pools[poolName]; ok {
		return s
	}
	s = &Stats{}
	r.pools[poolName] = s
	return s
}

// Snapshot returns a copy of all pool stats, keyed by pool name.
func (r *Registry) Snapshot() map[string]Snapshot {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make(map[string]Snapshot, len(r.pools))
	for name, s := range r.pools {
		out[name] = s.Snapshot()
	}
	return out
}

// reset zeroes all counters, used for testing or periodic resets
func (r *Registry) Reset() {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, s := range r.pools {
		s.Hits.Store(0)
		s.Misses.Store(0)
		s.Sets.Store(0)
		s.Deletes.Store(0)
		s.Evictions.Store(0)
		s.Items.Store(0)
		s.Bytes.Store(0)
	}
}
