//cold cluster warmup
//before: when a brand new frontend cluster starts up (or comes back up from the cold restart), its cache is empty.
//now : the cold cluster fetches from the warm clusters instead of db (fallback to db only if warm cluster missed asw)

package region

import (
	"errors"
	"sync"
	"time"

	"github.com/dexisback/memecached/internal/router"
	"github.com/dexisback/memecached/internal/store"
)

const deleteHoldOff = 2 * time.Second

var ErrHoldOff = errors.New("rejected: recent delete hold-off")

// MarkerChecker reports whether a master-region write is still invalidating a
// key, in which case a cold-cluster copy cannot be trusted.
type MarkerChecker interface {
	CheckMarker(key string) bool
}

type Warmup struct {
	mu       sync.RWMutex
	cold     *router.Router
	warm     *router.Router
	poolName string
	store    *store.Store // Need store to check LastDeleted
	markers  MarkerChecker
	active   bool //true means its still in warmup phase
	deadline time.Time
}

func NewWarmup(cold, warm *router.Router, store *store.Store, poolName string, duration time.Duration) *Warmup {
	return &Warmup{
		cold:     cold,
		warm:     warm,
		store:    store,
		poolName: poolName,
		active:   true,
		deadline: time.Now().Add(duration), //duration = how long the warmup phase lasts
	}
}

// SetMarkers wires the cross-region markers. Reads in a replica region check
// the marker before trusting a cold-cluster value.
func (w *Warmup) SetMarkers(m MarkerChecker) {
	w.mu.Lock()
	w.markers = m
	w.mu.Unlock()
}

func (w *Warmup) marked(key string) bool {
	w.mu.RLock()
	m := w.markers
	w.mu.RUnlock()
	return m != nil && m.CheckMarker(key)
}

// Get tries the cold cluster first, falls back to the warm cluster during active warmup
// (populating cold unless blocked by the delete hold-off), and returns false if both miss.
func (w *Warmup) Get(key, clientIP string) ([]byte, bool) {
	// cold cluster
	if w.cold != nil {
		if val, err := w.cold.Get(w.poolName, key, clientIP); err == nil {
			if w.marked(key) {
				// A master-region write has not invalidated this copy yet, so
				// the hit is stale: drop it and read the authoritative copy.
				_ = w.cold.Delete(w.poolName, key)
				w.cold.RecordMiss()
			} else {
				w.cold.RecordHit()
				return val, true
			}
		} else {
			w.cold.RecordMiss()
		}
	}

	// try warm cluster
	w.mu.RLock()
	active := w.active
	warm := w.warm
	w.mu.RUnlock()

	if active && warm != nil {
		if val, err := warm.Get(w.poolName, key, clientIP); err == nil {
			_ = w.Set(key, val)
			return val, true
		}
	}

	// both missed, then caller goes to DB
	return nil, false
}

// MultiGet keeps the warmup fallback on the router's grouped request path.
func (w *Warmup) MultiGet(keys []string, clientIP string) map[string][]byte {
	values := make(map[string][]byte, len(keys))
	if w.cold != nil {
		if result, err := w.cold.MultiGet(w.poolName, keys, clientIP); err == nil {
			for key, value := range result {
				if w.marked(key) {
					continue // waiting on invalidation; re-read from the master region
				}
				values[key] = value
			}
		}
	}
	w.mu.RLock()
	active, warm := w.active, w.warm
	w.mu.RUnlock()
	if !active || warm == nil {
		return values
	}
	missing := make([]string, 0, len(keys)-len(values))
	for _, key := range keys {
		if _, ok := values[key]; !ok {
			missing = append(missing, key)
		}
	}
	if result, err := warm.MultiGet(w.poolName, missing, clientIP); err == nil {
		for key, value := range result {
			values[key] = value
			_ = w.Set(key, value)
		}
	}
	return values
}

// Set writes to the cold cluster unless key is within the hold-off window of a recent delete.
func (w *Warmup) Set(key string, value []byte) error {
	if w.store != nil {
		deletedAt := w.store.LastDeleted(key)
		if !deletedAt.IsZero() && time.Since(deletedAt) < deleteHoldOff { // deletes to the cold cluster carry a 2 second holdoff
			return ErrHoldOff
		}
	}
	if w.cold == nil {
		return router.ErrNoServer
	}
	return w.cold.Set(w.poolName, key, value)
}

// Active reports whether the warmup phase is currently active.
func (w *Warmup) Active() bool {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.active
}

func (w *Warmup) Deactivate() {
	w.mu.Lock()
	w.active = false
	w.mu.Unlock()
}

// Tick checks if the deadline has passed or hit rate > 90% and deactivates warmup if so.
func (w *Warmup) Tick() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.active {
		return
	}
	// end warmup if we've hit the deadline or hit rate > 90%
	if time.Now().After(w.deadline) || (w.cold != nil && w.cold.HitRate() > 0.90) {
		w.active = false
	}
}
