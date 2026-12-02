package store

import (
	"errors"
	"strconv"
	"sync"
	"time"

	"github.com/dexisback/memecached/internal/observability"
	"github.com/dexisback/memecached/internal/store/slab"
	"github.com/dexisback/memecached/internal/store/transient"
)

var ErrKeyExists = errors.New("key exists")

const expirationCutoff = 30 * 24 * 60 * 60

func normalizeExpiration(exptime, now int64) int64 {
	if exptime <= 0 {
		return 0
	}
	if exptime <= expirationCutoff {
		return now + exptime
	}
	return exptime
}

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

// discardStats absorbs class counters when the store has no registry.
var discardStats = &observability.Stats{}

// classStats returns the per-class counters reported by "stats slabs".
func (s *Store) classStats(c *slab.Class) *observability.Stats {
	if c == nil || s.stats == nil {
		return discardStats
	}
	return s.stats.Get("class:" + strconv.Itoa(c.ID))
}

// noteClass adds (delta=+1) or removes (delta=-1) an item from its slab
// class's counters. The item's value must still be readable.
func (s *Store) noteClass(it *Item, delta int64) {
	if it == nil {
		return
	}
	st := s.classStats(slab.ClassForSize(it.Size()))
	st.Items.Add(delta)
	st.Bytes.Add(delta * int64(len(it.Value)))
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
	s.alloc.SetEvictHook(s.evictFromSlab)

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

	now := time.Now().Unix()
	exp := normalizeExpiration(exptime, now)

	// 1. allocate memory
	chunk := s.alloc.Alloc(len(val))
	if chunk == nil {
		c := slab.ClassForSize(len(val))
		if c == nil {
			return ErrTooLarge
		}

		// 1. Try to steal a slab from a class with colder items (adaptive
		// reassignment). Its live items are evicted during the move.
		donorID := s.alloc.StealFrom(c.ID, s.lrus, now)
		if donorID != 0 && s.alloc.MoveSlab(donorID, c.ID, s.lrus) {
			chunk = s.alloc.Alloc(len(val))
		}

		// 2. If still no memory, evict from our own LRU
		if chunk == nil {
			evicted, ok := s.lrus[c.ID].EvictOne()
			if !ok {
				return ErrOutOfMemory
			}
			s.ht.Delete(evicted.Key())
			if it, ok := evicted.(*Item); ok {
				s.noteClass(it, -1)
			}
			s.classStats(slab.ClassForSize(len(evicted.Chunk()))).Evictions.Add(1)
			if s.stats != nil {
				st := s.stats.Get("global")
				st.Items.Add(-1)
				st.Bytes.Add(-int64(len(evicted.Chunk())))
				st.Evictions.Add(1)
			}
			// retry alloc
			chunk = s.alloc.Alloc(len(val))
			if chunk == nil {
				return ErrOutOfMemory
			}
		}
	}

	// 2. copy value into chunk
	copy(chunk, val)
	chunk = chunk[:len(val)]

	// 3. build the item
	it := &Item{
		key:       key,
		Value:     chunk,
		Flags:     flags,
		Exp:       exp,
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
	ttl := exp - time.Now().Unix()
	if ttl > 0 {
		s.tic.Insert(time.Now().Unix(), ttl, key)
	}
	if s.stats != nil {
		st := s.stats.Get("global")
		st.Sets.Add(1)
		if prev == nil {
			st.Items.Add(1)
		}
		if prev != nil {
			st.Bytes.Add(int64(len(val) - len(prev.Value)))
		} else {
			st.Bytes.Add(int64(len(val)))
		}
	}
	if prev != nil {
		s.noteClass(prev, -1)
	}
	s.noteClass(it, 1)
	s.classStats(slab.ClassForSize(it.Size())).Sets.Add(1)

	return nil
}

func (s *Store) Touch(key string, exptime int64) error {
	it := s.ht.Get(key)
	now := time.Now().Unix()
	if it == nil || it.Expired(now) {
		return ErrNotFound
	}

	it.Lock.Lock()
	it.Exp = normalizeExpiration(exptime, now)
	it.Touch(now)
	it.Lock.Unlock()

	ttl := it.Exp - now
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
	return s.mutateValue(key, func(old []byte) ([]byte, error) {
		out := make([]byte, 0, len(old)+len(val))
		out = append(out, old...)
		return append(out, val...), nil
	})
}

func (s *Store) Prepend(key string, val []byte) error {
	return s.mutateValue(key, func(old []byte) ([]byte, error) {
		value := make([]byte, 0, len(val)+len(old))
		value = append(value, val...)
		return append(value, old...), nil
	})
}

func (s *Store) Incr(key string, delta uint64) (uint64, error) {
	return s.mutateNumeric(key, delta, false)
}

func (s *Store) Decr(key string, delta uint64) (uint64, error) {
	return s.mutateNumeric(key, delta, true)
}

func (s *Store) CASSet(key string, token uint64, val []byte) error {
	il := s.ht.locks.forKey(key)
	il.Lock()
	defer il.Unlock()
	it := s.ht.Get(key)
	if it == nil {
		return ErrNotFound
	}
	it.Lock.Lock()
	defer it.Lock.Unlock()
	if it.CAS != token {
		return ErrCASMismatch
	}
	if err := s.replaceValueLocked(it, append([]byte(nil), val...)); err != nil {
		return err
	}
	it.CAS++
	return nil
}

func (s *Store) mutateValue(key string, fn func([]byte) ([]byte, error)) error {
	il := s.ht.locks.forKey(key)
	il.Lock()
	defer il.Unlock()
	it := s.ht.Get(key)
	if it == nil {
		return ErrNotFound
	}
	it.Lock.Lock()
	defer it.Lock.Unlock()
	value, err := fn(append([]byte(nil), it.Value...))
	if err != nil {
		return err
	}
	if err := s.replaceValueLocked(it, value); err != nil {
		return err
	}
	it.CAS++
	return nil
}

func (s *Store) mutateNumeric(key string, delta uint64, decrement bool) (uint64, error) {
	il := s.ht.locks.forKey(key)
	il.Lock()
	defer il.Unlock()
	it := s.ht.Get(key)
	if it == nil {
		return 0, ErrNotFound
	}
	it.Lock.Lock()
	defer it.Lock.Unlock()
	n, err := strconv.ParseUint(string(it.Value), 10, 64)
	if err != nil {
		return 0, ErrNotNumeric
	}
	if decrement {
		if delta > n {
			n = 0
		} else {
			n -= delta
		}
	} else {
		n += delta
	}
	if err := s.replaceValueLocked(it, []byte(strconv.FormatUint(n, 10))); err != nil {
		return 0, err
	}
	it.CAS++
	return n, nil
}

func (s *Store) replaceValueLocked(it *Item, value []byte) error {
	old := it.Value
	oldLen := len(old)
	oldClass := slab.ClassForSize(oldLen)
	if len(value) <= cap(old) {
		it.Value = old[:len(value)]
		copy(it.Value, value)
	} else {
		chunk := s.alloc.Alloc(len(value))
		if chunk == nil {
			return ErrOutOfMemory
		}
		copy(chunk, value)
		oldClass := slab.ClassForSize(len(old))
		if oldClass != nil {
			s.lrus[oldClass.ID].Remove(it)
		}
		s.alloc.Free(old)
		it.Value = chunk
		newClass := slab.ClassForSize(len(value))
		if newClass != nil {
			s.lrus[newClass.ID].Touch(it)
		}
	}
	if s.stats != nil {
		s.stats.Get("global").Bytes.Add(int64(len(value) - oldLen))
	}
	newClass := slab.ClassForSize(len(value))
	switch {
	case oldClass != nil && newClass != nil && oldClass.ID != newClass.ID:
		// A resize can move an item into another slab class.
		s.classStats(oldClass).Items.Add(-1)
		s.classStats(oldClass).Bytes.Add(-int64(oldLen))
		s.classStats(newClass).Items.Add(1)
		s.classStats(newClass).Bytes.Add(int64(len(value)))
	default:
		s.classStats(newClass).Bytes.Add(int64(len(value) - oldLen))
	}
	return nil
}

func (s *Store) Delete(key string) {
	s.deleteItem(key, true)
}

func (s *Store) DeleteIfExists(key string) bool {
	if s.ht.Get(key) == nil {
		return false
	}
	s.Delete(key)
	return true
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
	s.noteClass(it, -1)
	s.classStats(slab.ClassForSize(it.Size())).Deletes.Add(1)
	if s.stats != nil {
		st := s.stats.Get("global")
		st.Deletes.Add(1)
		st.Items.Add(-1)
		st.Bytes.Add(-int64(len(it.Value)))
	}
	s.alloc.Free(it.Chunk())
	c := slab.ClassForSize(it.Size())
	if c != nil {
		s.lrus[c.ID].Remove(it)
	}
}

// evictFromSlab drops an item the allocator is about to overwrite: the slab
// is being re-carved for another class, so only the hashtable entry and the
// accounting need cleanup.
func (s *Store) evictFromSlab(key string) {
	it := s.ht.Delete(key)
	if it == nil {
		return
	}
	s.noteClass(it, -1)
	s.classStats(slab.ClassForSize(it.Size())).Evictions.Add(1)
	if s.stats != nil {
		st := s.stats.Get("global")
		st.Items.Add(-1)
		st.Bytes.Add(-int64(len(it.Value)))
		st.Evictions.Add(1)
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
