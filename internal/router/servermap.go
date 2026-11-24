//is the directory that tells the router which pool to use
//when mcrouter gets a request, it doesnt know where user:42 lives. it has to look it up
//when user:42 enters, and knows it belongs to the "wildcard" pool. now this asks the ServerMap to hand back the WildCardPool
//mcrouter calls .PIck("user:42") on that pool to get the exact server IP

//without the ServerMap, the router would have to hardcode the pools. With it, the router can dynamically look up any pool (wilcard, app, replicated, regional) by name and route the request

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
