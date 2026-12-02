//the allocator in itself. it owns the 1MB slab:
// carves them into class sized chunks
// tracks a free list per class
// hands out chunks on Alloc
// takes them back on Free
// and finally, assigns new 1MB slabs to a class when its free list runs dry

// for each class, we keep a list of free chunks
// Alloc(class) pops one.
// Free(chunk) pushes it back.
// when a class has no free chunk -> means it needs more memory -> which means either its slab carving is in process rn or it needs to get a new 1MB slab
package slab

import (
	"sync"
	"unsafe"
)

// 1Mb block of raw mem assigned to a class
type slab struct {
	data []byte //len == SlabSize
}

type ClassAlloc struct {
	class    *Class
	free     [][]byte //free chunks ready to hand out
	slabs    []*slab  //1 MB blocks
	carveOff int      //how far into the last slab have we carved
}

type Allocator struct {
	mu       sync.Mutex
	classes  []*ClassAlloc
	totalMem int
	maxMem   int
	evict    func(items []Evictable) bool // owner releases keys whose slab is being re-carved
}

func NewAllocator(maxMem int) *Allocator {
	a := &Allocator{
		maxMem: maxMem,
	}
	a.classes = make([]*ClassAlloc, len(Classes)+1)
	for i := range Classes {
		a.classes[i+1] = &ClassAlloc{class: &Classes[i]}
	}
	return a
}

//alloc returns a chunks of at least size bytes, or nil if it doesnt have a free chunk / no mem to assign a slab

func (a *Allocator) Alloc(size int) []byte {
	c := ClassForSize(size) //gain the class size which would be apt for the incoming thing
	if c == nil {           //if class size is nil, means size is empty
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()

	ca := a.classes[c.ID] //c is a pointer to the selected class that is most apt for the thing, then c.ID is the ID of that class

	// 1. free list has a chunk
	if n := len(ca.free); n > 0 {
		ch := ca.free[n-1]
		ca.free = ca.free[:n-1]
		return ch
	}

	// 2. carve from an alr assigned slab
	if ch := ca.carveLocked(); ch != nil {
		return ch
	}

	// 3. assign a new 1MB slab, then carve
	if a.maxMem > 0 && a.totalMem+SlabSize > a.maxMem {
		return nil // out of memory; caller must evict and retry
	}

	s := &slab{data: make([]byte, SlabSize)}
	ca.slabs = append(ca.slabs, s)
	ca.carveOff = 0
	a.totalMem += SlabSize
	return ca.carveLocked()
}

// carveLocked carves one chunk out of the class's current slab if it has room.
func (ca *ClassAlloc) carveLocked() []byte {
	if len(ca.slabs) == 0 {
		return nil
	}
	s := ca.slabs[len(ca.slabs)-1]
	chunk := ca.class.ChunkSize
	if ca.carveOff+chunk > len(s.data) {
		return nil //current slab fullly carved
	}

	ch := s.data[ca.carveOff : ca.carveOff+chunk : ca.carveOff+chunk]
	ca.carveOff += chunk
	return ch

}

// SetEvictHook registers the callback invoked for items evicted while a slab
// is reassigned: their chunks are reused, so the owner must drop the keys
// before the memory is handed to another class. It reports whether every item
// was actually released; a pinned item means the memory is still in use and
// the move must be abandoned.
func (a *Allocator) SetEvictHook(fn func(items []Evictable) bool) {
	a.mu.Lock()
	a.evict = fn
	a.mu.Unlock()
}

// owns reports whether chunk's memory still lives on one of this class's slabs.
// Caller holds the allocator lock.
func (ca *ClassAlloc) owns(chunk []byte) bool {
	for _, s := range ca.slabs {
		if chunkInSlab(chunk, s) {
			return true
		}
	}
	return false
}

// Free returns a chunk to its class's free list. The caller must know
// which class the chunk came from; we infer it from chunk length.
func (a *Allocator) Free(chunk []byte) {
	if chunk == nil {
		return
	}
	size := cap(chunk)
	c := ClassForSize(size)
	if c == nil || c.ChunkSize != size {
		// try to find exact class by chunk size
		for i := range Classes {
			if Classes[i].ChunkSize == size {
				c = &Classes[i]
				break
			}
		}
		if c == nil {
			return // not a slab chunk; ignore
		}
	}
	a.mu.Lock()
	ca := a.classes[c.ID]
	if !ca.owns(chunk) {
		// The chunk's slab was reassigned to another class while a delete
		// was in flight: its memory is no longer this class's to hand out.
		a.mu.Unlock()
		return
	}
	ca.free = append(ca.free, chunk[:size:size])
	a.mu.Unlock()
}

func chunkInSlab(chunk []byte, s *slab) bool {
	if len(chunk) == 0 || s == nil || len(s.data) == 0 {
		return false
	}
	ptr := uintptr(unsafe.Pointer(&chunk[0]))
	start := uintptr(unsafe.Pointer(&s.data[0]))
	return ptr >= start && ptr < start+uintptr(len(s.data))
}

// stats returns total memory currently assigned to slabs
func (afuckitiamnamingthiswtvjustbecauseican *Allocator) Stats() (assigned int, max int) {
	afuckitiamnamingthiswtvjustbecauseican.mu.Lock()
	defer afuckitiamnamingthiswtvjustbecauseican.mu.Unlock()
	return afuckitiamnamingthiswtvjustbecauseican.totalMem, afuckitiamnamingthiswtvjustbecauseican.maxMem
}

//final -- Alloc jus returns `nil` on out of memory, it does not evit.
//Eviction is the LRU's job, and eviction calls `free` back into the allocator
//so the slab.go only knows about chunks and slabs. no LRU no keys no items
