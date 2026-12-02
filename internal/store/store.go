package store

import (
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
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

// A delete carries a 2 second hold-off for warm-up writes. Only a bounded
// window of recent deletes is kept, never one entry per key ever deleted.
const (
	lastDeletedTTL = 10 * time.Second
	lastDeletedCap = 4096
)

type deleteRecord struct {
	key string
	at  time.Time
}

type Store struct {
	mu           sync.RWMutex
	ht           *HashTable
	alloc        *slab.Allocator
	lrus         map[int]*slab.ClassLRU
	tic          *transient.TIC
	leases       *LeaseManager
	lastDeleted  map[string]time.Time
	lastDeletedQ []deleteRecord // insertion order, for pruning
	casSeq       atomic.Uint64
	stats        *observability.Registry // <-- ADD
}

// nextCAS hands out a token no other item has ever held, so a stale gets
// token can never match a rebuilt item (no ABA).
func (s *Store) nextCAS() uint64 { return s.casSeq.Add(1) }

// recordDelete remembers key for the warm-up hold-off, dropping entries older
// than lastDeletedTTL and never keeping more than lastDeletedCap of them.
func (s *Store) recordDelete(key string) {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastDeleted[key] = now
	s.lastDeletedQ = append(s.lastDeletedQ, deleteRecord{key: key, at: now})
	for len(s.lastDeletedQ) > 0 {
		head := s.lastDeletedQ[0]
		if now.Sub(head.at) <= lastDeletedTTL && len(s.lastDeletedQ) <= lastDeletedCap {
			break
		}
		s.lastDeletedQ = s.lastDeletedQ[1:]
		if at, ok := s.lastDeleted[head.key]; ok && at.Equal(head.at) {
			delete(s.lastDeleted, head.key)
		}
	}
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
	st.Bytes.Add(delta * int64(len(it.Value())))
}

func NewStore(maxMem int, stats *observability.Registry) *Store {
	alloc := slab.NewAllocator(maxMem)
	lrus := make(map[int]*slab.ClassLRU)
	for i := range slab.Classes {
		id := slab.Classes[i].ID
		lrus[id] = slab.NewClassLRU()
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
	if it, ok := s.lookup(key, now); ok {
		return it, true, 0
	}

	// Issue a lease
	token, ok := s.leases.Issue(key, now)
	if !ok {
		// another client is already fetching; tell caller to wait
		return nil, false, 0
	}
	return nil, false, token
}

// Peek returns (item, hit) without issuing a lease. A batched get uses it: one
// reply cannot carry a lease per missing key, so batch misses are reported the
// way upstream memcached reports them, by leaving the key out of the reply.
func (s *Store) Peek(key string) (*Item, bool) {
	return s.lookup(key, time.Now().Unix())
}

// lookup pins a live item and stamps its LRU. The reference is taken while the
// bucket lock is still held, so an eviction or delete can never free this item's
// chunk between the lookup and the pin.
func (s *Store) lookup(key string, now int64) (*Item, bool) {
	it := s.ht.GetRef(key)

	if it != nil && !it.Expired(now) {
		// HIT
		it.Touch(now)
		c := slab.ClassForSize(it.Size())
		if c != nil {
			s.lrus[c.ID].Touch(it)
		}
		return it, true
	}

	// MISS (or expired)
	if it != nil {
		// it existed but was expired, clean it up
		s.Release(it)
		s.Delete(key)
	}
	return nil, false
}

// Release drops the caller's reference. The last reader of a deleted or
// replaced item is the one that hands its chunk back to the allocator.
func (s *Store) Release(it *Item) {
	if it == nil {
		return
	}
	if it.Unref() > 0 {
		return
	}
	s.reclaim(it)
}

// dropItem unlinks an item that is no longer reachable by key and frees its
// memory once no reader holds a reference. A reader's slice must stay valid
// until its Release, so a live reader defers the free.
func (s *Store) dropItem(it *Item) {
	it.markDead()
	if c := slab.ClassForSize(it.Size()); c != nil {
		s.lrus[c.ID].Remove(it)
	}
	if it.RefCount() == 0 {
		s.reclaim(it)
	}
}

// reclaim hands every chunk the item no longer uses back to the allocator.
// Chunks on a slab that was reassigned to another class are ignored by
// Allocator.Free, because that memory is no longer this class's to hand out.
func (s *Store) reclaim(it *Item) {
	it.Lock.Lock()
	retired := it.retired
	it.retired = nil
	dead := it.isDead()
	chunk := it.Value()
	it.Lock.Unlock()

	for _, old := range retired {
		s.alloc.Free(old)
	}
	if dead && it.freed.CompareAndSwap(false, true) {
		s.alloc.Free(chunk)
	}
}

func (s *Store) Set(key string, val []byte, flags uint32, exptime int64, leaseToken uint64) error {
	// 0. Validate lease (if provided)
	if leaseToken != 0 {
		if !s.leases.Validate(key, leaseToken) {
			return ErrLeaseInvalid
		}
	}

	// One writer per key: incr/decr/cas hold the same stripe lock while they
	// rewrite a value, so a set can no longer free a chunk underneath them.
	il := s.ht.locks.forKey(key)
	il.Lock()
	defer il.Unlock()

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
			it, _ := evicted.(*Item)
			if s.ht.Delete(evicted.Key()) != nil && it != nil {
				s.noteClass(it, -1)
				s.classStats(c).Evictions.Add(1)
				if s.stats != nil {
					st := s.stats.Get("global")
					st.Items.Add(-1)
					st.Bytes.Add(-int64(len(it.Value())))
					st.Evictions.Add(1)
				}
				// A reader may have pinned the item after the LRU scan; dropItem
				// frees the chunk only when the last reference is gone.
				s.dropItem(it)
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

	// 3. build the item. The CAS token comes from a store-wide counter, so a
	// stale gets token can never match a rebuilt item.
	it := &Item{
		key:   key,
		Flags: flags,
	}
	it.setValue(chunk)
	it.SetExpiry(exp)
	it.SetCAS(s.nextCAS())
	it.Touch(time.Now().Unix())

	// 4. hash table insert
	prev := s.ht.Set(key, it)
	if prev != nil {
		// The old item may still be referenced by a reader; dropItem frees its
		// chunk only after the last one releases.
		s.dropItem(prev)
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
			st.Bytes.Add(int64(len(val) - len(prev.Value())))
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
	exp := normalizeExpiration(exptime, now)
	it.SetExpiry(exp)
	it.Touch(now)
	it.Lock.Unlock()

	ttl := exp - now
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
	if it.CAS() != token {
		return ErrCASMismatch
	}
	if err := s.replaceValueLocked(it, append([]byte(nil), val...)); err != nil {
		return err
	}
	it.SetCAS(s.nextCAS())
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
	value, err := fn(append([]byte(nil), it.Value()...))
	if err != nil {
		return err
	}
	if err := s.replaceValueLocked(it, value); err != nil {
		return err
	}
	it.SetCAS(s.nextCAS())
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
	n, err := strconv.ParseUint(string(it.Value()), 10, 64)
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
	it.SetCAS(s.nextCAS())
	return n, nil
}

func (s *Store) replaceValueLocked(it *Item, value []byte) error {
	old := it.Value()
	oldLen := len(old)
	oldClass := slab.ClassForSize(oldLen)

	// Never write into a chunk a reader may be copying: publish a fresh chunk
	// and retire the old one, which is freed once the last reader releases.
	chunk := s.alloc.Alloc(len(value))
	if chunk == nil {
		return ErrOutOfMemory
	}
	copy(chunk, value)
	chunk = chunk[:len(value)]

	if oldClass != nil {
		s.lrus[oldClass.ID].Remove(it)
	}
	if it.RefCount() == 0 {
		s.alloc.Free(old)
	} else {
		it.retired = append(it.retired, old)
	}
	it.setValue(chunk)
	newClass := slab.ClassForSize(len(value))
	if newClass != nil {
		s.lrus[newClass.ID].Touch(it)
	}
	if s.stats != nil {
		s.stats.Get("global").Bytes.Add(int64(len(value) - oldLen))
	}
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
	// Hold the key's writer lock so a concurrent incr/cas cannot be rewriting
	// the value while its chunk is handed back to the allocator.
	il := s.ht.locks.forKey(key)
	il.Lock()
	defer il.Unlock()

	s.leases.Invalidate(key)

	if recordHoldOff {
		s.recordDelete(key)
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
		st.Bytes.Add(-int64(len(it.Value())))
	}
	s.dropItem(it)
}

// evictFromSlab releases the items a slab reassignment is about to overwrite.
// It reports false when a reader pinned one of them after the LRU scan: that
// memory is still in use, so the caller must not re-carve the slab.
//
// The allocator lock is held here, so nothing may call back into the
// allocator; the chunks are not freed because the move hands the memory to
// another class anyway.
func (s *Store) evictFromSlab(items []slab.Evictable) bool {
	released := true
	for _, e := range items {
		it, isItem := e.(*Item)
		if !isItem {
			continue
		}
		if s.ht.Delete(it.key) == nil {
			continue // already gone
		}
		it.markDead()
		s.noteClass(it, -1)
		s.classStats(slab.ClassForSize(it.Size())).Evictions.Add(1)
		if s.stats != nil {
			st := s.stats.Get("global")
			st.Items.Add(-1)
			st.Bytes.Add(-int64(len(it.Value())))
			st.Evictions.Add(1)
		}
		if c := slab.ClassForSize(it.Size()); c != nil {
			s.lrus[c.ID].Remove(it)
		}
		if it.RefCount() > 0 {
			released = false
		}
	}
	return released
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
