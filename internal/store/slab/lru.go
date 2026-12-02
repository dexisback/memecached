// store.Item satisfies Evictable through the accessors in internal/store/item.go.

package slab

//eviction policy that closes the allocator's loop

//front of the list = most recently used, back = least recently used

// store imports slab. so slab cannot import store.
// soln : we define a minimal evictable interface
// Implemented by *store.Item; defined here to avoid slab -> store import.

import (
	"container/list"
	"sync"
	"unsafe"
)

type evictEntry struct {
	item Evictable
}

type Evictable interface {
	RefCount() int32
	Chunk() []byte // the chunk this item's value lives in
	Key() string   // for the caller's hashtable cleanup
	LastTouch() int64
}

// LRU list for one class
type ClassLRU struct {
	mu    sync.Mutex
	l     *list.List                // front = MRU, back = LRU
	index map[uintptr]*list.Element // chunk ptr -> element
}

func NewClassLRU() *ClassLRU {
	return &ClassLRU{
		l:     list.New(),
		index: make(map[uintptr]*list.Element),
	}
}

func chunkPtr(ch []byte) uintptr {
	if len(ch) == 0 {
		return 0
	}
	return uintptr(unsafe.Pointer(&ch[0]))
}

// Touch mvoes the item's chunk to the front (MRU). if not present, inserts it. Called on every get/set of an item
func (c *ClassLRU) Touch(item Evictable) {
	p := chunkPtr(item.Chunk())
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.index[p]; ok {
		c.l.MoveToFront(el)
		return
	}
	el := c.l.PushFront(&evictEntry{item: item})
	c.index[p] = el
}

//remove drops the item from the LRU (called when an item is deleted) explicitly , not by eviction. Does NOT free the chunk

func (c *ClassLRU) Remove(item Evictable) {
	p := chunkPtr(item.Chunk())
	c.mu.Lock()
	defer c.mu.Unlock()

	if element, ok := c.index[p]; ok {
		c.l.Remove(element)
		delete(c.index, p)
	}

}

// EvictOne unlinks the coldest unpinned item and returns it. The caller owns
// the item's memory now: it must drop the key and free the chunk once no
// reader holds a reference (Store.dropItem), because a reader may have pinned
// the item after this check.
func (c *ClassLRU) EvictOne() (Evictable, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for el := c.l.Back(); el != nil; el = el.Prev() {
		e := el.Value.(*evictEntry)
		if e.item.RefCount() > 0 {
			continue
		}
		c.l.Remove(el)
		delete(c.index, chunkPtr(e.item.Chunk()))
		return e.item, true
	}

	return nil, false
}

// Len returns the number of itesm in this class's ka LRU:
func (c *ClassLRU) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.l.Len()
}
