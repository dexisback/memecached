package store

import (
	"errors"
	"sync"
	"time"

	"github.com/dexisback/memecached/internal/observability"
	"github.com/dexisback/memecached/internal/store/slab"
	"github.com/dexisback/memecached/internal/store/transient"
)

var ErrKeyExists = errors.New("key exists")

type Store struct {
	mu          sync.RWMutex
	ht          *HashTable
	alloc       *slab.Allocator
	lrus        map[int]*slab.ClassLRU
	tic         *transient.TIC
	leases      *LeaseManager
	lastDeleted map[string]time.Time
	stats       *observability.Registry // <-- ADD
}

func (s *Store) AllocStats() (assigned int, max int) {
	return s.alloc.Stats()
}

func NewStore(maxMem int, stats *observability.Registry) *Store {
	alloc := slab.NewAllocator(maxMem)
	lrus := make(map[int]*slab.ClassLRU)
	for i := range slab.Classes {
		id := slab.Classes[i].ID
		lrus[id] = slab.NewClassLRU(alloc)
	}

	s := &Store{
		ht:          NewHashTable(),
		alloc:       alloc,
		lrus:        lrus,
		lastDeleted: make(map[string]time.Time),
		stats:       stats,
	}
	s.ht.stats = stats

	s.tic = transient.New(s, time.Now().Unix())
	s.leases = NewLeaseManager()
	return s
}

// Get returns (item, hit, leaseToken).
// If hit is true, item is non-nil and leaseToken is 0.
// If hit is false, item is nil. If leaseToken > 0, this client "won" the miss
// and must fetch from DB and set with this token. If leaseToken == 0, another
// client is already fetching (client should WAIT).
func (s *Store) Get(key string) (*Item, bool, uint64) {
	now := time.Now().Unix()
	it := s.ht.Get(key)

	if it != nil && !it.Expired(now) {
		// HIT
		it.Touch(now)
		it.AddRef()
		c := slab.ClassForSize(it.Size())
		if c != nil {
			s.lrus[c.ID].Touch(it)
		}
		return it, true, 0
	}

	// MISS (or expired)
	if it != nil {
		// it existed but was expired, clean it up
		s.Delete(key)
	}

	// Issue a lease
	token, ok := s.leases.Issue(key, now)
	if !ok {
		// another client is already fetching; tell caller to wait
		return nil, false, 0
	}
	return nil, false, token
}

func (s *Store) Release(it *Item) {
	it.Unref()
}

func (s *Store) Set(key string, val []byte, flags uint32, exptime int64, leaseToken uint64) error {
	// 0. Validate lease (if provided)
	if leaseToken != 0 {
		if !s.leases.Validate(key, leaseToken) {
			return ErrLeaseInvalid
		}
	}

	// 1. allocate memory
	chunk := s.alloc.Alloc(len(val))
	if chunk == nil {
		c := slab.ClassForSize(len(val))
		if c == nil {
			return ErrTooLarge
		}

		// 1. Try to steal a slab from another class (adaptive reassignment)
		donorID := s.alloc.StealFrom(c.ID, s.lrus)
		if donorID != 0 {
			s.alloc.MoveSlab(donorID, c.ID)
			chunk = s.alloc.Alloc(len(val))
		}

		// 2. If still no memory, evict from our own LRU
		if chunk == nil {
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
		s.tic.Insert(time.Now().Unix(), ttl, key)
	}
	if s.stats != nil {
		st := s.stats.Get("global")
		st.Items.Add(1)
		st.Bytes.Add(int64(len(val)))
	}

	return nil
}

func (s *Store) Touch(key string, exptime int64) error {
	it := s.ht.Get(key)
	now := time.Now().Unix()
	if it == nil || it.Expired(now) {
		return ErrNotFound
	}

	it.Lock.Lock()
	it.Exp = exptime
	it.Touch(now)
	it.Lock.Unlock()

	ttl := exptime - now
	if ttl > 0 {
		s.tic.Insert(now, ttl, key)
	}
	return nil
}

func (s *Store) Add(key string, val []byte, flags uint32, exptime int64, leaseToken uint64) error {
	if s.ht.Get(key) != nil {
		return ErrKeyExists
	}
	return s.Set(key, val, flags, exptime, leaseToken)
}

func (s *Store) Replace(key string, val []byte, flags uint32, exptime int64, leaseToken uint64) error {
	if s.ht.Get(key) == nil {
		return ErrNotFound
	}
	return s.Set(key, val, flags, exptime, leaseToken)
}

func (s *Store) Append(key string, val []byte) error {
	it := s.ht.Get(key)
	if it == nil {
		return ErrNotFound
	}
	it.Lock.Lock()
	it.Value = append(it.Value, val...)
	it.CAS++
	it.Lock.Unlock()
	return nil
}

func (s *Store) Prepend(key string, val []byte) error {
	it := s.ht.Get(key)
	if it == nil {
		return ErrNotFound
	}
	it.Lock.Lock()
	value := make([]byte, 0, len(val)+len(it.Value))
	value = append(value, val...)
	value = append(value, it.Value...)
	it.Value = value
	it.CAS++
	it.Lock.Unlock()
	return nil
}

func (s *Store) Incr(key string, delta uint64) (uint64, error) {
	return s.ht.Incr(key, delta)
}

func (s *Store) Decr(key string, delta uint64) (uint64, error) {
	return s.ht.Decr(key, delta)
}

func (s *Store) CASSet(key string, token uint64, val []byte) error {
	return s.ht.CASSet(key, token, val)
}

func (s *Store) Delete(key string) {
	s.deleteItem(key, true)
}

func (s *Store) ExpireItem(key string) {
	s.deleteItem(key, false)
}

func (s *Store) deleteItem(key string, recordHoldOff bool) {
	s.leases.Invalidate(key)

	if recordHoldOff {
		s.mu.Lock()
		s.lastDeleted[key] = time.Now()
		s.mu.Unlock()
	}

	it := s.ht.Delete(key)
	if it == nil {
		return
	}
	if s.stats != nil {
		st := s.stats.Get("global")
		st.Items.Add(-1)
		st.Bytes.Add(-int64(len(it.Value)))
	}
	s.alloc.Free(it.Chunk())
	c := slab.ClassForSize(it.Size())
	if c != nil {
		s.lrus[c.ID].Remove(it)
	}
}

func (s *Store) Tick(now int64) {
	s.tic.Tick(now)
	s.leases.Sweep(now)
}

func (s *Store) LastDeleted(key string) time.Time {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lastDeleted[key]
}

// AllocStats returns currently assigned memory and the configured memory limit.
