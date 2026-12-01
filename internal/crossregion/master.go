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
}

func NewMasterRegion(local *router.Router, replicas []*router.Router, poolName string) *MasterRegion {
	buffers := make([]*DeleteBuffer, len(replicas))
	for i, replica := range replicas {
		rep := replica
		buffers[i] = NewDeleteBuffer(func(key string) error {
			return rep.Delete(poolName, key)
		}, 10)
	}
	return &MasterRegion{
		local:    local,
		replicas: replicas,
		buffers:  buffers,
		poolName: poolName,
		markers:  NewMarkerManager(local, poolName),
	}
}

func (m *MasterRegion) Set(key string, value []byte) error {
	return m.SetWith(key, value, 0, 0, 0)
}

func (m *MasterRegion) SetWith(key string, value []byte, flags uint32, exptime int64, leaseToken uint64) error {
	if m.markers != nil {
		if err := m.markers.SetMarker(key); err != nil {
			return err
		}
	}
	//write to local cache:
	if err := m.local.Storage(m.poolName, "set", key, value, flags, exptime, leaseToken); err != nil {
		return err
	}

	//invalidate all caches:
	for _, buf := range m.buffers {
		buf.Enqueue(key)
	}
	return nil
}

// handles a write that was originated in a replica
func (m *MasterRegion) SetFromReplica(key string, value []byte, originReplica int) error {
	if m.markers != nil {
		if err := m.markers.SetMarker(key); err != nil {
			return err
		}
	}
	if err := m.local.Set(m.poolName, key, value); err != nil {
		return err
	}
	for i, buf := range m.buffers {
		if i == originReplica {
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
