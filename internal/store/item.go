//single unit of storage
//every set creates one, every get returns one
//the slab allocator sizes memory around it
//the LRU list links them
//the transient cache evicts them by expiry

package store

import "sync"

type Item struct {
	Key       string
	Value     []byte
	Flags     uint32
	Exp       int64  // absolute unix seconds; 0 = never
	CAS       uint64 //compare and swap token . incremented on every mutation. drives gets/cas and the stale set protection
	RefCount  int32  //the LRU walk skips any item with RefCount>0
	Stale     bool
	LastTouch int64 // unix seconds of last get/set; drives slab reassignment

	Lock sync.Mutex // guards Value and CAS for incr/decr atomicity
}

func (it *Item) Touch(now int64) { it.LastTouch = now }

// reports whether the item is past its expiry at time.Now()
func (it *Item) Expired(now int64) bool {
	return it.Exp != 0 && now >= it.Exp
}

// size returns the number of value bytes. not length. (Slab will use this later on)
func (it *Item) Size() int {
	return len(it.Value)
}

//NOTE: Size() is used by slab sizing (og memcached counts size as key + value + header)
