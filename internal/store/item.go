//single unit of storage
//every set creates one, every get returns one
//the slab allocator sizes memory around it
//the LRU list links them
//the transient cache evicts them by expiry

package store

import "sync"

type Item struct {
	key       string
	Value     []byte
	Flags     uint32
	Exp       int64  // absolute unix seconds; 0 = never
	CAS       uint64 //compare and swap token . incremented on every mutation. drives gets/cas and the stale set protection
	refs      int32  //the LRU walk skips any item with RefCount>0
	Stale     bool
	lastTouch int64 // unix seconds of last get/set; drives slab reassignment

	Lock sync.Mutex // guards Value and CAS for incr/decr atomicity
}

//NOTE: Size() is used by slab sizing (og memcached counts size as key + value + header)

// Accessors: (for slab.Evictable)
func (it *Item) Key() string      { return it.key }
func (it *Item) Chunk() []byte    { return it.Value }
func (it *Item) RefCount() int32  { return it.refs }
func (it *Item) LastTouch() int64 { return it.lastTouch }

// Mutators:
func (it *Item) AddRef()         { it.refs++ }
func (it *Item) Unref()          { it.refs-- }
func (it *Item) Touch(now int64) { it.lastTouch = now }

func (it *Item) Expired(now int64) bool {
	return it.Exp != 0 && now >= it.Exp
}

func (it *Item) Size() int {
	return len(it.Value)
}
