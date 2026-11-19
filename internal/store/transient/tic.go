//when an item is inserted with a TTL, remember when it should expire, and notify the Store when that time arrives.
//It does NOT store cached values, allocate memory, or decide which item to evict because of memory pressure

package transient

import (
	"container/list" //for linked list
	"sync"
)

const numBuckets = 3600 // one hour of seconds

type Deletable interface {
	ExpireItem(id uint64) // Must be idempotent (safe to call twice)
}

type TIC struct {
	mu      sync.Mutex
	buckets [numBuckets]*list.List
	head    int //head starts from the beginning and ticks constantly as a background process (moves forward ) and poitns at the items whom to dlt
	d       Deletable
}

func New(d Deletable, now int64) *TIC {
	return &TIC{
		d: d,
		// FIX 1: Align the head with the current wall clock
		head: int(now % numBuckets),
	}
}

func (t *TIC) Insert(now int64, ttlSeconds int64, id uint64) {
	if ttlSeconds <= 0 || ttlSeconds > numBuckets {
		return
	}
	exp := now + ttlSeconds
	slot := int(exp % numBuckets)

	t.mu.Lock()
	if t.buckets[slot] == nil {
		t.buckets[slot] = list.New()
	}
	t.buckets[slot].PushBack(id)
	t.mu.Unlock()
}

// FIX 2: Tick now takes 'now' so it advances exactly one second per call
func (t *TIC) Tick(now int64) {
	t.mu.Lock()

	// Calculate which slot corresponds to the current second
	currentSlot := int(now % numBuckets)

	// If time jumped (e.g., server was paused), fast-forward and evict skipped buckets
	//so keep moving the head forward, and keep deleting/evicting those slots
	for t.head != currentSlot {
		slotToEvict := t.head
		t.head = (t.head + 1) % numBuckets

		l := t.buckets[slotToEvict]
		t.buckets[slotToEvict] = nil

		// Unlock while calling the deleter to avoid deadlocks
		t.mu.Unlock()
		if l != nil {
			for el := l.Front(); el != nil; el = el.Next() {
				t.d.ExpireItem(el.Value.(uint64))
			}
		}
		t.mu.Lock()
	}

	t.mu.Unlock()
}
