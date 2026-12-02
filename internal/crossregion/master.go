// master region's write coordinator. ties together the marker buffer and the delete buffer
package crossregion

import (
	"context"
	"sync"

	"github.com/dexisback/memecached/internal/router"
)

type MasterRegion struct {
	mu       sync.RWMutex
	local    *router.Router
	replicas []*router.Router
	buffers  []*DeleteBuffer
	poolName string
	markers  *MarkerManager

	// pending counts the replica invalidations still outstanding per key.
	// The marker stays set until the last replica confirms its delete, so a
	// replica read can never trust a value the master region replaced.
	pending map[string]int
}

func NewMasterRegion(local *router.Router, replicas []*router.Router, poolName string) *MasterRegion {
	m := &MasterRegion{
		local:    local,
		replicas: replicas,
		buffers:  make([]*DeleteBuffer, len(replicas)),
		poolName: poolName,
		markers:  NewMarkerManager(local, poolName),
		pending:  make(map[string]int),
	}
	for i, replica := range replicas {
		rep := replica
		buf := NewDeleteBuffer(func(key string) error {
			if err := rep.Delete(poolName, key); err != nil {
				return err
			}
			m.resolved(key)
			return nil
		}, 10)
		buf.SetOnDrop(m.drop)
		m.buffers[i] = buf
	}
	return m
}

func (m *MasterRegion) Set(key string, value []byte) error {
	return m.SetWith(key, value, 0, 0, 0)
}

func (m *MasterRegion) SetWith(key string, value []byte, flags uint32, exptime int64, leaseToken uint64) error {
	return m.write("set", key, value, flags, exptime, leaseToken, -1)
}

// handles a write that was originated in a replica
func (m *MasterRegion) SetFromReplica(key string, value []byte, originReplica int) error {
	return m.write("set", key, value, 0, 0, 0, originReplica)
}

// Storage applies any storage command (add, replace, append, prepend) to the
// master region's authoritative copy, then invalidates every other replica. A
// replica's own copy is never authoritative, so checking add/replace against
// it would let an existing key look absent after the replica was invalidated.
func (m *MasterRegion) Storage(op, key string, value []byte, flags uint32, exptime int64, leaseToken uint64) error {
	return m.write(op, key, value, flags, exptime, leaseToken, -1)
}

// write marks the key, replaces the master region's copy, then invalidates every
// other replica. The marker only comes off once the last invalidation lands:
// until then a replica holding the old value must not serve it.
func (m *MasterRegion) write(op, key string, value []byte, flags uint32, exptime int64, leaseToken uint64, origin int) error {
	targets := 0
	for i := range m.buffers {
		if i != origin {
			targets++
		}
	}

	if m.markers != nil && targets > 0 {
		if err := m.markers.SetMarker(key); err != nil {
			return err
		}
	}

	//write to local cache:
	if err := m.local.Storage(m.poolName, op, key, value, flags, exptime, leaseToken); err != nil {
		// Nothing was invalidated, so the marker must not outlive the failed
		// write: otherwise replica reads would bypass their cache for this
		// key forever.
		if m.markers != nil && targets > 0 {
			_ = m.markers.ClearMarker(key)
		}
		return err
	}

	if targets == 0 {
		// No other replica caches this key, so no copy can be stale.
		return nil
	}

	// Count before enqueuing: a buffer may deliver synchronously.
	m.mark(key, targets)
	for i, buf := range m.buffers {
		if i == origin {
			continue // originator already did its own delete
		}
		buf.Enqueue(key)
	}
	return nil
}

func (m *MasterRegion) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for _, buf := range m.buffers {
		wg.Add(1)
		go func(b *DeleteBuffer) {
			defer wg.Done()
			b.Run(ctx)
		}(buf)
	}
	wg.Wait()
}

func (m *MasterRegion) PendingDeletes() int {
	total := 0

	for _, buf := range m.buffers {
		total += buf.Len()
	}
	return total
}

// Markers exposes the marker manager so replica-region readers can tell
// whether a local copy is still waiting to be invalidated.
func (m *MasterRegion) Markers() *MarkerManager {
	return m.markers
}

func (m *MasterRegion) mark(key string, n int) {
	m.mu.Lock()
	m.pending[key] += n
	m.mu.Unlock()
}

// resolved records one confirmed replica delete and clears the marker once no
// replica is left holding the previous value.
func (m *MasterRegion) resolved(key string) {
	m.mu.Lock()
	n := m.pending[key]
	if n <= 1 {
		delete(m.pending, key)
	} else {
		m.pending[key] = n - 1
	}
	m.mu.Unlock()

	if n <= 1 && m.markers != nil {
		_ = m.markers.ClearMarker(key)
	}
}

// drop releases a key whose invalidations were abandoned. Its marker stays:
// the replica never confirmed the delete, so its reads must keep going to the
// master region instead of serving the stale local copy.
func (m *MasterRegion) drop(key string) {
	m.mu.Lock()
	delete(m.pending, key)
	m.mu.Unlock()
}
