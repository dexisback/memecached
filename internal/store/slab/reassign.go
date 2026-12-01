//adaptive slab allocator rule. when a class is under memory pressure and evicting items that were used very recently compared to other classes, that class steals a whole ass 1MB slab from a class whose items are colder

// this decides : instead of evicting from this hot class, take a slab from that cold class
package slab

// victimAge returns the "age" proxy for the item this class would evict
// next: its position from MRU. We use list position, not wall-clock, so
// the comparison is uniform across classes. Returns -1 if empty.
// Caller holds nothing; we take the LRU's own lock.
func (c *ClassLRU) victimRank() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := c.l.Len()

	if n == 0 {
		return -1
	}
	//back = oldest = rank 0 . We return n (so bigger = more recently used victim, meaning hotter(excuse me wtf). Exact numbers dont matter, only ordering does)
	return n

}

// LRUBackAge returns the number of seconds-ish "rank" of the oldest item in this class, or -1 if empty . ts used by the 20% rule
func (c *ClassLRU) lruBackRank() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.l.Len() == 0 {
		return -1
	}
	return 1 // the back item is always the single oldest; rank 1
}

// StealFrom decides whether `needID` (the class that wants memory) should steal a slab, and if so from which class
// NOTE: memcache paper states that if the victim `needID` would evict is used atleast 20% more recently than the average LRU item in another class, steal the slab holding the oldest item in another class
func (a *Allocator) StealFrom(needID int, lrus map[int]*ClassLRU) int {
	a.mu.Lock()
	defer a.mu.Unlock()

	need := a.classes[needID]
	if need == nil {
		return 0
	}

	needLRU := lrus[needID]
	if needLRU == nil {
		return 0
	}
	needHasNoSlabs := len(need.slabs) == 0
	needVictimRank := needLRU.victimRank()

	// A slab can only be moved safely when its source class has no live
	// items. Free chunks are filtered out by MoveSlab.
	donorID := 0
	for id, lru := range lrus {
		if id == needID || lru.Len() != 0 {
			continue
		}
		if ca := a.classes[id]; ca != nil && len(ca.slabs) > 0 {
			donorID = id
			break
		}
	}
	if donorID == 0 {
		return 0
	}

	// With no slab, the target class has immediate allocation pressure. For
	// existing classes retain a conservative hotness guard.
	if needHasNoSlabs || needVictimRank < 0 || float64(needVictimRank) >= 1.2 {
		return donorID
	}
	return 0
}

// MoveSlab reassigns one 1MB slab from donorID to needID and re-carves it at the new chunk's class size.
func (a *Allocator) MoveSlab(donorID, needID int) bool {
	a.mu.Lock()
	defer a.mu.Unlock()

	donor := a.classes[donorID]
	need := a.classes[needID]
	if donor == nil || need == nil || len(donor.slabs) == 0 {
		return false
	}
	// pop last slab from donor
	s := donor.slabs[len(donor.slabs)-1]
	donor.slabs = donor.slabs[:len(donor.slabs)-1]
	filtered := donor.free[:0]
	for _, chunk := range donor.free {
		if !chunkInSlab(chunk, s) {
			filtered = append(filtered, chunk)
		}
	}
	donor.free = filtered
	// if that was donor's active carving slab, reset its carve offset
	if len(donor.slabs) == 0 {
		donor.carveOff = 0
	} else {
		donor.carveOff = SlabSize
	}
	// give to need, re-carve from 0
	need.slabs = append(need.slabs, s)
	need.carveOff = 0
	return true
}
