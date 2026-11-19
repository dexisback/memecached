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
		lrus:  lrus,
	}

	// TIC takes the Store as the Deletable interface
	s.tic = transient.New(s, time.Now().Unix())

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
	it.AddRef() // FIX: Increment the ref count so LRU doesn't evict it while in use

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
			return ErrTooLarge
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
		s.tic.Insert(time.Now().Unix(), ttl, key) // FIX: pass key, not CAS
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

// FIX: ExpireItem now takes a string (the key) to satisfy the transient.Deletable interface
func (s *Store) ExpireItem(key string) {
	s.Delete(key)
}
