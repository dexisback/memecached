//single unit of storage
//every set creates one, every get returns one
//the slab allocator sizes memory around it
//the LRU list links them
//the transient cache evicts them by expiry

package store

import (
	"sync"
	"sync/atomic"
)

// Item is always handled through a pointer: the refcount, touch time, expiry
// and CAS token are atomic because readers and the slab rebalancer touch them
// without the item lock.
//
// Once an item is visible to readers its value chunk is never mutated. A
// mutation publishes a fresh chunk and retires the old one; a chunk is handed
// back to the allocator only when no reader holds a reference (see Store.reclaim).
type Item struct {
	key       string
	value     atomic.Pointer[[]byte] // published, immutable chunk
	Flags     uint32
	cas       atomic.Uint64 // gets/cas token, unique for the life of the store
	refs      atomic.Int32  // readers copying Value; the LRU skips refs > 0
	exp       atomic.Int64  // absolute unix seconds; 0 = never
	lastTouch atomic.Int64  // unix seconds of last get/set; drives slab reassignment
	dead      atomic.Bool   // removed from the hashtable
	freed     atomic.Bool   // chunk returned to the allocator exactly once
	retired   [][]byte      // chunks replaced while a reader still held a ref

	Lock sync.Mutex // guards Value, retired and the incr/cas read-modify-write
}

// Value returns the current value. The returned slice is never mutated: a
// mutation publishes a new chunk, and the old one stays alive until every
// reader that can see it has released its reference.
func (it *Item) Value() []byte {
	if p := it.value.Load(); p != nil {
		return *p
	}
	return nil
}

func (it *Item) setValue(v []byte) { it.value.Store(&v) }

// Accessors: (for slab.Evictable)
func (it *Item) Key() string      { return it.key }
func (it *Item) Chunk() []byte    { return it.Value() }
func (it *Item) RefCount() int32  { return it.refs.Load() }
func (it *Item) LastTouch() int64 { return it.lastTouch.Load() }

// CAS returns the item's compare-and-swap token.
func (it *Item) CAS() uint64 { return it.cas.Load() }

// Expiry returns the item's absolute expiry, or 0 when it never expires.
func (it *Item) Expiry() int64 { return it.exp.Load() }

// Mutators:
func (it *Item) AddRef()             { it.refs.Add(1) }
func (it *Item) Unref() int32        { return it.refs.Add(-1) }
func (it *Item) Touch(now int64)     { it.lastTouch.Store(now) }
func (it *Item) SetExpiry(exp int64) { it.exp.Store(exp) }
func (it *Item) SetCAS(token uint64) { it.cas.Store(token) }
func (it *Item) markDead()           { it.dead.Store(true) }
func (it *Item) isDead() bool        { return it.dead.Load() }

func (it *Item) Expired(now int64) bool {
	exp := it.exp.Load()
	return exp != 0 && now >= exp
}

func (it *Item) Size() int {
	return len(it.Value())
}
