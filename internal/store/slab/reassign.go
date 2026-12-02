//adaptive slab allocator rule. when a class is under memory pressure and evicting items that were used very recently compared to other classes, that class steals a whole ass 1MB slab from a class whose items are colder

// this decides : instead of evicting from this hot class, take a slab from that cold class
package slab

// age returns how many seconds ago an item was last used, clamped to zero.
func age(now, lastTouch int64) int64 {
	if lastTouch >= now {
		return 0
	}
	return now - lastTouch
}

// victimAge returns the age of the item this class would evict next, or -1
// when it has no evictable item. Caller holds no lock.
func (c *ClassLRU) victimAge(now int64) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	for el := c.l.Back(); el != nil; el = el.Prev() {
		item := el.Value.(*evictEntry).item
		if item.RefCount() > 0 {
			continue
		}
		return age(now, item.LastTouch())
	}
	return -1
}

// avgAge returns the mean age of this class's items, or -1 when the class is
// empty. Only called on the rare slab-reassignment path.
func (c *ClassLRU) avgAge(now int64) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := c.l.Len()
	if n == 0 {
		return -1
	}
	var total int64
	for el := c.l.Back(); el != nil; el = el.Prev() {
		total += age(now, el.Value.(*evictEntry).item.LastTouch())
	}
	return total / int64(n)
}

// itemsInSlab returns the unpinned items whose chunk lives on s, and whether
// any item on that slab is pinned by an in-flight read.
func (c *ClassLRU) itemsInSlab(s *slab) (live []Evictable, pinned bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for el := c.l.Back(); el != nil; el = el.Prev() {
		item := el.Value.(*evictEntry).item
		if !chunkInSlab(item.Chunk(), s) {
			continue
		}
		if item.RefCount() > 0 {
			return nil, true
		}
		live = append(live, item)
	}
	return live, false
}

// forget drops items from the LRU without freeing their chunks: the slab they
// live on is being re-carved, so that memory belongs to the new class now.
func (c *ClassLRU) forget(items []Evictable) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, item := range items {
		p := chunkPtr(item.Chunk())
		if el, ok := c.index[p]; ok {
			c.l.Remove(el)
			delete(c.index, p)
		}
	}
}

// StealFrom decides whether `needID` (the class that wants memory) should steal a slab, and if so from which class
// NOTE: memcache paper states that if the victim `needID` would evict is used atleast 20% more recently than the average LRU item in another class, steal the slab holding the oldest item in another class
// TAKING THE SLAB WITHOUT EVICTING IT IS NOT ENOUGH. MoveSlab evicts the items that still live on it
func (a *Allocator) StealFrom(needID int, lrus map[int]*ClassLRU, now int64) int {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.classes[needID] == nil {
		return 0
	}
	needLRU := lrus[needID]
	if needLRU == nil {
		return 0
	}

	needAge := needLRU.victimAge(now)
	needPressure := needAge < 0 // nothing to evict, so it needs a slab right now

	donorID, donorAge := 0, int64(0)
	for id, lru := range lrus {
		if id == needID {
			continue
		}
		ca := a.classes[id]
		if ca == nil || len(ca.slabs) == 0 {
			continue
		}
		avg := lru.avgAge(now)
		if avg < 0 {
			avg = 0 // every item was deleted or expired: the coldest class
		}
		// need's victim must be at least 20% more recently used than the
		// donor class's average item, or the donor must be empty anyway.
		if !needPressure && float64(avg) <= float64(needAge)*1.2 {
			continue
		}
		if donorID == 0 || avg > donorAge {
			donorID, donorAge = id, avg // oldest data gives up the slab
		}
	}
	return donorID
}

// MoveSlab reassigns one 1MB slab from donorID to needID and re-carves it at
// the new chunk size. Items still on that slab are evicted through the
// allocator's hook; a slab with a pinned item is skipped, because its memory
// cannot be reused while a reader still holds it.
func (a *Allocator) MoveSlab(donorID, needID int, lrus map[int]*ClassLRU) bool {
	a.mu.Lock()
	defer a.mu.Unlock()

	donor, need := a.classes[donorID], a.classes[needID]
	donorLRU := lrus[donorID]
	if donor == nil || need == nil || donorLRU == nil || len(donor.slabs) == 0 {
		return false
	}

	idx := -1
	var live []Evictable
	for i := len(donor.slabs) - 1; i >= 0; i-- {
		items, pinned := donorLRU.itemsInSlab(donor.slabs[i])
		if pinned {
			continue
		}
		idx, live = i, items
		break
	}
	if idx < 0 {
		return false
	}

	s := donor.slabs[idx]
	donor.slabs = append(donor.slabs[:idx], donor.slabs[idx+1:]...)
	filtered := donor.free[:0]
	for _, chunk := range donor.free {
		if !chunkInSlab(chunk, s) {
			filtered = append(filtered, chunk)
		}
	}
	donor.free = filtered
	// Remaining donor slabs are partially carved and their offsets are not
	// tracked, so the donor opens a fresh slab instead of re-carving one.
	if len(donor.slabs) == 0 {
		donor.carveOff = 0
	} else {
		donor.carveOff = SlabSize
	}

	donorLRU.forget(live)
	for _, item := range live {
		if a.evict != nil {
			a.evict(item.Key())
		}
	}

	need.slabs = append(need.slabs, s)
	need.carveOff = 0
	return true
}
