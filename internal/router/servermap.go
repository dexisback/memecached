package router

import (
	"sync"

	"github.com/dexisback/memecached/internal/pool"
)

// ServerMap holds the current topology: pool name -> Pool object.
// In production, this is fed by ZooKeeper (or a config file).
type ServerMap struct {
	mu    sync.RWMutex
	pools map[string]pool.Pool
}

func NewServerMap(pools map[string]pool.Pool) *ServerMap {
	return &ServerMap{pools: pools}
}

// Get returns the pool with the given name, or nil if it doesn't exist.
func (sm *ServerMap) Get(name string) pool.Pool {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return sm.pools[name]
}

// Reload replaces the entire topology atomically. Called by the config
// system when servers are added or removed.
func (sm *ServerMap) Reload(pools map[string]pool.Pool) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.pools = pools
}

// List returns the names of all pools. Useful for stats/debugging.
func (sm *ServerMap) List() []string {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	names := make([]string, 0, len(sm.pools))
	for name := range sm.pools {
		names = append(names, name)
	}
	return names
}
