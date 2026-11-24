//small set of servers (~1% of the cluster) us
//used when a client asks something and a nomral memcached server doesnt respond
//if the gutter misses, the client fetches from the DB finally
//gutter entries expire quickly so they dont hold stale data for too long

package gutter

import (
	"sync"
	"time"
)

const DefaultTTL = 3 * time.Second

type entry struct {
	value     []byte
	expiresAt time.Time
}

type Gutter struct {
	mu      sync.Mutex
	entries map[string]*entry
	ttl     time.Duration
}

func New(ttl time.Duration) *Gutter {
	if ttl <= 0 {
		ttl = DefaultTTL
	}
	return &Gutter{
		entries: make(map[string]*entry),
		ttl:     ttl,
	}
}

// ab gutter ke liye get set del
func (g *Gutter) Get(key string) ([]byte, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()

	e, ok := g.entries[key]
	if !ok {
		return nil, false
	}
	if time.Now().After(e.expiresAt) {
		delete(g.entries, key) // lazy expiry
		return nil, false
	}
	return e.value, true
}

func (g *Gutter) Set(key string, value []byte) {
	g.mu.Lock()
	defer g.mu.Unlock()

	// Copy value so caller can't mutate it under us.
	v := make([]byte, len(value))
	copy(v, value)

	g.entries[key] = &entry{
		value:     v,
		expiresAt: time.Now().Add(g.ttl),
	}
}

// Delete removes a key from the gutter cache if present.
func (g *Gutter) Delete(key string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.entries, key)
}

// Sweep removes all expired entries. Called periodically.
func (g *Gutter) Sweep() {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := time.Now()
	for k, e := range g.entries {
		if now.After(e.expiresAt) {
			delete(g.entries, k)
		}
	}
}

// Len returns the number of live entries (for stats/debugging).
func (g *Gutter) Len() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.entries)
}
