package slab

import "testing"

// fakeItem is a minimal Evictable: the reassignment logic only needs a chunk,
// a refcount and a touch time.
type fakeItem struct {
	key   string
	chunk []byte
	refs  int32
	touch int64
}

func (f *fakeItem) RefCount() int32  { return f.refs }
func (f *fakeItem) Chunk() []byte    { return f.chunk }
func (f *fakeItem) Key() string      { return f.key }
func (f *fakeItem) LastTouch() int64 { return f.touch }

func testLRUs(a *Allocator) map[int]*ClassLRU {
	lrus := make(map[int]*ClassLRU, len(Classes))
	for i := range Classes {
		lrus[Classes[i].ID] = NewClassLRU()
	}
	return lrus
}

// addSlab gives class id a fresh 1MB slab so it counts as a donor.
func addSlab(a *Allocator, id int) *slab {
	s := &slab{data: make([]byte, SlabSize)}
	a.classes[id].slabs = append(a.classes[id].slabs, s)
	a.totalMem += SlabSize
	return s
}

// chunkOf carves a chunk of class id's size out of s at offset off.
func chunkOf(s *slab, id, off int) []byte {
	size := Classes[id-1].ChunkSize
	return s.data[off : off+size : off+size]
}

func TestStealFromPicksColdestClass(t *testing.T) {
	const now = int64(1_000_000)
	a := NewAllocator(0)
	lrus := testLRUs(a)

	warmSlab := addSlab(a, 5)
	coldSlab := addSlab(a, 9)
	needSlab := addSlab(a, 7)

	lrus[5].Touch(&fakeItem{key: "warm", chunk: chunkOf(warmSlab, 5, 0), touch: now - 10})
	lrus[9].Touch(&fakeItem{key: "cold", chunk: chunkOf(coldSlab, 9, 0), touch: now - 500})
	lrus[7].Touch(&fakeItem{key: "need", chunk: chunkOf(needSlab, 7, 0), touch: now - 5})

	if got := a.StealFrom(7, lrus, now); got != 9 {
		t.Fatalf("StealFrom = %d, want the coldest class 9", got)
	}
}

func TestStealFromKeepsWarmerData(t *testing.T) {
	const now = int64(1_000_000)
	a := NewAllocator(0)
	lrus := testLRUs(a)

	// need's next victim is 100s old; 120s is not 20% older, so neither donor qualifies.
	for _, id := range []int{5, 9} {
		sl := addSlab(a, id)
		lrus[id].Touch(&fakeItem{key: "d", chunk: chunkOf(sl, id, 0), touch: now - 110})
	}
	needSlab := addSlab(a, 7)
	lrus[7].Touch(&fakeItem{key: "need", chunk: chunkOf(needSlab, 7, 0), touch: now - 100})

	if got := a.StealFrom(7, lrus, now); got != 0 {
		t.Fatalf("StealFrom = %d, want 0 (no donor is 20%% colder)", got)
	}
}

func TestStealFromPrefersIdleClass(t *testing.T) {
	const now = int64(1_000_000)
	a := NewAllocator(0)
	lrus := testLRUs(a)

	busy := addSlab(a, 5)
	lrus[5].Touch(&fakeItem{key: "busy", chunk: chunkOf(busy, 5, 0), touch: now}) // fresher than need
	addSlab(a, 9)                                                                 // slab with nothing live on it
	needSlab := addSlab(a, 7)
	lrus[7].Touch(&fakeItem{key: "need", chunk: chunkOf(needSlab, 7, 0), touch: now})

	if got := a.StealFrom(7, lrus, now); got != 9 {
		t.Fatalf("StealFrom = %d, want the idle class 9", got)
	}
}

func TestStealFromUnderPressureIgnoresRecency(t *testing.T) {
	const now = int64(1_000_000)
	a := NewAllocator(0)
	lrus := testLRUs(a)

	donor := addSlab(a, 5)
	lrus[5].Touch(&fakeItem{key: "fresh", chunk: chunkOf(donor, 5, 0), touch: now})
	addSlab(a, 7) // need has a slab but no evictable item: it needs memory now

	if got := a.StealFrom(7, lrus, now); got != 5 {
		t.Fatalf("StealFrom = %d, want 5 under memory pressure", got)
	}
}

func TestStealFromWithoutDonorSlabs(t *testing.T) {
	const now = int64(1_000_000)
	a := NewAllocator(0)
	lrus := testLRUs(a)

	needSlab := addSlab(a, 7)
	lrus[7].Touch(&fakeItem{key: "need", chunk: chunkOf(needSlab, 7, 0), touch: now - 5})

	if got := a.StealFrom(7, lrus, now); got != 0 {
		t.Fatalf("StealFrom = %d, want 0 when no class has a slab to give", got)
	}
}

func TestMoveSlabTakesColdestSlab(t *testing.T) {
	const now = int64(1_000_000)
	a := NewAllocator(0)
	lrus := testLRUs(a)

	coldSlab := addSlab(a, 5)
	hotSlab := addSlab(a, 5)
	needSlab := addSlab(a, 9)

	cold := &fakeItem{key: "cold", chunk: chunkOf(coldSlab, 5, 0), touch: now - 900}
	hot := &fakeItem{key: "hot", chunk: chunkOf(hotSlab, 5, 0), touch: now - 1}
	lrus[5].Touch(cold)
	lrus[5].Touch(hot) // most recently used

	var evicted []string
	a.SetEvictHook(func(items []Evictable) bool {
		for _, it := range items {
			evicted = append(evicted, it.Key())
		}
		return true
	})

	if !a.MoveSlab(5, 9, lrus) {
		t.Fatal("MoveSlab refused a donor with an unpinned slab")
	}
	if got := a.classes[5].slabs; len(got) != 1 || got[0] != hotSlab {
		t.Fatalf("donor kept the wrong slab: %v", got)
	}
	if got := a.classes[9].slabs; len(got) != 2 || got[1] != coldSlab {
		t.Fatalf("need did not receive the coldest slab: %v", got)
	}
	if len(evicted) != 1 || evicted[0] != "cold" {
		t.Fatalf("evicted %v, want just the cold item", evicted)
	}
	if lrus[5].Len() != 1 {
		t.Fatalf("donor LRU still holds evicted items: %d", lrus[5].Len())
	}
	_ = needSlab
}

func TestMoveSlabSkipsPinnedItems(t *testing.T) {
	const now = int64(1_000_000)
	a := NewAllocator(0)
	lrus := testLRUs(a)

	sl := addSlab(a, 5)
	pinned := &fakeItem{key: "pinned", chunk: chunkOf(sl, 5, 0), refs: 1, touch: now - 900}
	lrus[5].Touch(pinned)

	hookCalled := false
	a.SetEvictHook(func([]Evictable) bool {
		hookCalled = true
		return true
	})

	if a.MoveSlab(5, 9, lrus) {
		t.Fatal("MoveSlab moved a slab whose only item a reader still holds")
	}
	if hookCalled {
		t.Fatal("evict hook ran for a pinned slab")
	}
	if len(a.classes[5].slabs) != 1 {
		t.Fatal("donor lost its slab")
	}
	if len(a.classes[9].slabs) != 0 {
		t.Fatal("need gained a slab it must not have")
	}
}

func TestMoveSlabAbortsWhenHookVetoes(t *testing.T) {
	a := NewAllocator(0)
	lrus := testLRUs(a)

	sl := addSlab(a, 5)
	item := &fakeItem{key: "k", chunk: chunkOf(sl, 5, 0)}
	lrus[5].Touch(item)
	a.SetEvictHook(func([]Evictable) bool { return false })

	if a.MoveSlab(5, 9, lrus) {
		t.Fatal("MoveSlab re-carved a slab the owner could not release")
	}
	if len(a.classes[5].slabs) != 1 || a.classes[5].slabs[0] != sl {
		t.Fatal("donor lost its slab after a vetoed move")
	}
	if len(a.classes[9].slabs) != 0 {
		t.Fatal("need gained a slab after a vetoed move")
	}
	if lrus[5].Len() != 1 {
		t.Fatal("donor dropped the item from its LRU after a vetoed move")
	}
}

func TestMoveSlabCarvesForTheNewClass(t *testing.T) {
	a := NewAllocator(0)
	lrus := testLRUs(a)

	sl := addSlab(a, 5)
	old := &fakeItem{key: "old", chunk: chunkOf(sl, 5, 0)}
	lrus[5].Touch(old)
	a.SetEvictHook(func([]Evictable) bool { return true })

	before, _ := a.Stats()
	if !a.MoveSlab(5, 9, lrus) {
		t.Fatal("MoveSlab failed")
	}
	after, _ := a.Stats()
	if before != after {
		t.Fatalf("move changed assigned memory: %d -> %d", before, after)
	}

	chunk := a.Alloc(Classes[8].ChunkSize)
	if chunk == nil {
		t.Fatal("need class could not carve the moved slab")
	}
	if !chunkInSlab(chunk, sl) {
		t.Fatal("need class carved memory outside the moved slab")
	}

	// A late Free from the old class must not hand out memory that now belongs
	// to another class.
	a.Free(old.chunk)
	if len(a.classes[5].free) != 0 {
		t.Fatalf("donor took back a chunk from the moved slab: %d free", len(a.classes[5].free))
	}
}

func TestMoveSlabWithoutDonorSlabs(t *testing.T) {
	a := NewAllocator(0)
	lrus := testLRUs(a)

	if a.MoveSlab(5, 9, lrus) {
		t.Fatal("MoveSlab succeeded without a donor slab")
	}
}

func TestMoveSlabRejectsSameClass(t *testing.T) {
	a := NewAllocator(0)
	lrus := testLRUs(a)
	addSlab(a, 5)

	if a.MoveSlab(5, 5, lrus) {
		t.Fatal("MoveSlab moved a slab onto its own class")
	}
}
