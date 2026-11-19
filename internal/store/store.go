//brain
//expose get , set , delete, and hold all other(hashtable, item, )

package store

import (
	"sync"
	"time"

	"github.com/dexisback/memecached/internal/store/slab"
	"github.com/dexisback/memecached/internal/store/transient"
)

type Store struct {
	mu    sync.RWMutex
	ht    *HashTable
	alloc *slab.Allocator
	lrus  map[int]*slab.ClassLRU
	tic   *transient.TIC
}

func NewStore(maxMem int) *Store {
	alloc := slab.NewAllocator(maxMem)
	lrus := make(map[int]*slab.ClassLRU)
	for i := range slab.Classes {
		id := slab.Classes[i].ID
		lrus[id] = slab.NewClassLRU(alloc)
	}

	s := &Store{
		ht:    NewHashTable(),
		alloc: alloc,

	return s
}

func (s *Store) Get(key string) (*Item, bool) {
	it := s.ht.Get(key)
	if it == nil {
		return nil, false
	}

	now := time.Now().Unix()
	if it.Expired(now) {
		s.Delete(key)
		return nil, false
	}

	it.Touch(now)
	it.RefCount() // hold ref while server encodes response
	c := slab.ClassForSize(it.Size())
	if c != nil {
		s.lrus[c.ID].Touch(it)
	}

	return it, true
}

func (s *Store) Release(it *Item) {
	it.Unref()
}

func (s *Store) Set(key string, val []byte, flags uint32, exptime int64) error {
	// 1. allocate memory
	chunk := s.alloc.Alloc(len(val))
	if chunk == nil {
		// out of memory — try to evict
		c := slab.ClassForSize(len(val))
		if c == nil {
			return ErrBadFormat
		}
		evicted, ok := s.lrus[c.ID].EvictOne()
		if !ok {
			return ErrOutOfMemory
		}
		s.ht.Delete(evicted.Key())
		// retry alloc
		chunk = s.alloc.Alloc(len(val))
		if chunk == nil {
			return ErrOutOfMemory
		}
	}

	// 2. copy value into chunk
	copy(chunk, val)

	// 3. build the item
	it := &Item{
		key:       key,
		Value:     chunk,
		Flags:     flags,
		Exp:       exptime,
		CAS:       1,
		lastTouch: time.Now().Unix(),
	}

	// 4. hash table insert
	prev := s.ht.Set(key, it)
	if prev != nil {
		// free the old item's chunk
		s.alloc.Free(prev.Chunk())
		c := slab.ClassForSize(prev.Size())
		if c != nil {
			s.lrus[c.ID].Remove(prev)
		}
	}

	// 5. LRU touch
	c := slab.ClassForSize(it.Size())
	if c != nil {
		s.lrus[c.ID].Touch(it)
	}

	// 6. TIC insert
	ttl := exptime - time.Now().Unix()
	if ttl > 0 {
		s.tic.Insert(time.Now().Unix(), ttl, uint64(it.CAS)) // id = CAS for simplicity
	}

	return nil
}

func (s *Store) Delete(key string) {
	it := s.ht.Delete(key)
	if it == nil {
		return
	}
	s.alloc.Free(it.Chunk())
	c := slab.ClassForSize(it.Size())
	if c != nil {
		s.lrus[c.ID].Remove(it)
	}
}

func (s *Store) ExpireItem(id uint64) {
	// We need to find the item by CAS. Linear scan is too slow.
	// For now: TIC must hold the key, not the id. Let's fix TIC to hold key.
	_ = id
}
