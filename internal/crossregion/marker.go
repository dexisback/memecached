//the remote marker mechanism
//when a client in a replica region(ex: india) writes to a key, the write goes to the master region(ex: us )
//then the local indian cache must be invalidated, but the invalidatoin travels over a cross region link which is slow and can fall
//the remote marker is a special key `rk` . which basically if used shows that bhai i wrote to the master , dont trust me until i delete the marker

package crossregion

import (
	"fmt"
	"sync"
	"time"

	"github.com/dexisback/memecached/internal/router"
)

type MarkerManager struct {
	mu       sync.Mutex
	master   *router.Router
	poolName string
}

func NewMarkerManager(master *router.Router, poolName string) *MarkerManager {
	return &MarkerManager{
		master:   master,
		poolName: poolName,
	}
}

// generates the remote marker for a given data key
func markerKey(key string) string {
	return "rk:" + key
}

//SetMarker writes the marker to the master region's cache
//called after a write to the master DB, before the local delete

func (m *MarkerManager) SetMarker(key string) error {
	rk := markerKey(key)
	val := []byte(fmt.Sprintf("%d", time.Now().Unix()))
	return m.master.Set(m.poolName, rk, val)
}

func (m *MarkerManager) CheckMarker(key string) bool {
	rk := markerKey(key)
	val, err := m.master.Get(m.poolName, rk, "")
	return err == nil && val != nil
}

// called when the local replica has caught up with the master db
func (m *MarkerManager) ClearMarker(key string) error {
	rk := markerKey(key)
	return m.master.Delete(m.poolName, rk)
}
