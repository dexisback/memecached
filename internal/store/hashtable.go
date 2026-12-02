package store

import (
	"hash/fnv"
	"sync"

	"github.com/dexisback/memecached/internal/observability"
)

//does smth with "items"
//auto expanding (research paper had this)
//fine grained locking : not one global mutex, each bucket (or group) has its own lock. (this is what we did in itemlock.go)

const (
	initialBuckets = 1024
	loadFactor     = 0.75 //average number of items per bucket  (count / len(buckets)). a measure of how full the table is, when loadFactor exceeds 0.75, double the bucket count and rehash (that prevents O(n) from happening)
)

// you cannot apply locks to key->value maps individually, thats why wrap every key-> value with a lock . so later, we have fine grained control
type bucket struct {
	mu sync.RWMutex
	m  map[string]*Item //the actual key->item map that this bucket owns
}

type HashTable struct {
	mu      sync.RWMutex //guards bucket slice + count during expansion
	buckets []bucket
	count   int64
	locks   *itemLocks
	stats   *observability.Registry
}

func NewHashTable() *HashTable {
	ht := &HashTable{
		buckets: make([]bucket, initialBuckets),
		locks:   &itemLocks{},
	}
	for i := range ht.buckets {
		ht.buckets[i].m = make(map[string]*Item)
	}
	return ht
}

func (ht *HashTable) bucketIndex(key string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(key))
	return h.Sum32() % uint32(len(ht.buckets))
}

// get returns the item for key, or nil. does not check expiry
// expiry is the caller's job (transient cache/lazy check)
func (ht *HashTable) Get(key string) *Item {
	ht.mu.RLock()
	b := &ht.buckets[ht.bucketIndex(key)]
	b.mu.RLock()
	it := b.m[key]
	b.mu.RUnlock()
	ht.mu.RUnlock()
	return it
}

// GetRef returns the item for key with a reference already taken. The pin
// happens under the bucket lock, so an eviction or delete running at the same
// time can see the reference and defer freeing the chunk until Get's caller
// releases it. Returns nil when the key is absent.
func (ht *HashTable) GetRef(key string) *Item {
	ht.mu.RLock()
	b := &ht.buckets[ht.bucketIndex(key)]
	b.mu.RLock()
	it := b.m[key]
	if it != nil {
		it.AddRef()
	}
	b.mu.RUnlock()
	ht.mu.RUnlock()
	return it
}

// Set inserts or replaces. Returns the previous item if any.
func (ht *HashTable) Set(key string, it *Item) *Item {
	ht.mu.RLock()
	b := &ht.buckets[ht.bucketIndex(key)]
	b.mu.Lock()
	prev := b.m[key]
	b.m[key] = it
	b.mu.Unlock()
	ht.mu.RUnlock()

	if prev == nil {
		ht.maybeGrow()
	}
	return prev
}

// delete removes key. returns the removed item, or nil
func (ht *HashTable) Delete(key string) *Item {
	ht.mu.RLock()
	b := &ht.buckets[ht.bucketIndex(key)]
	b.mu.Lock()

	prev := b.m[key]
	delete(b.m, key)
	b.mu.Unlock()
	ht.mu.RUnlock()

	if prev != nil {
		ht.dec() //decrement the val
	}
	return prev
}

func (ht *HashTable) inc() {
	ht.mu.Lock()

	ht.count++
	n := ht.count //just store n

	ht.mu.Unlock()
	_ = n
}

func (ht *HashTable) dec() {
	ht.mu.Lock()

	ht.count--

	ht.mu.Unlock()
}

// maybeGrow bumps the count and grows the bucket array if the load
// factor is exceeded. The check and the rehash are one function with
// an early return: cheap path returns immediately, expensive path only
// runs when the threshold is crossed.
func (ht *HashTable) maybeGrow() {
	ht.mu.Lock()
	ht.count++
	if float64(ht.count) <= float64(len(ht.buckets))*loadFactor {
		ht.mu.Unlock()
		return
	}
	// Threshold crossed — grow while still holding the write lock,
	// so no second goroutine can decide to grow concurrently.
	old := ht.buckets
	ht.buckets = make([]bucket, len(old)*2)
	for i := range ht.buckets {
		ht.buckets[i].m = make(map[string]*Item)
	}
	for i := range old {
		old[i].mu.Lock()
		for k, it := range old[i].m {
			idx := ht.bucketIndex(k)
			ht.buckets[idx].m[k] = it
		}
		old[i].mu.Unlock()
	}
	ht.mu.Unlock()
}
