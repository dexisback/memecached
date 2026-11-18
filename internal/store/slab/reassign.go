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
	if need == nil || len(need.slabs) == 0 {
		return 0
	}

	needLRU := lrus[needID]
	if needLRU == nil {
		return 0
	}
	needVictimRank := needLRU.victimRank()
	if needVictimRank < 0 {
		return 0 // need class is empty; nothing to compare
	}

	// average victim-rank across other classes that have items
	sum, count := 0, 0
	donorID, donorOldest := 0, -1
	for id, lru := range lrus {
		if id == needID {
			continue
		}
		r := lru.victimRank()
		if r < 0 {
			continue
		}
		sum += r
		count++
		// donor = class whose oldest item is coldest (smallest rank)
		if donorOldest < 0 || r < donorOldest {
			donorOldest = r
			donorID = id
		}
	}
	if count == 0 || donorID == 0 {
		return 0
	}
	avg := float64(sum) / float64(count)

	// need class's victim is "more recently used" than avg by >= 20%?
	// bigger rank = more recently used. needVictimRank > 1.2 * avg
	if float64(needVictimRank) >= 1.2*avg {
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
	// if that was donor's active carving slab, reset its carve offset
	if donor.carveOff > 0 && len(donor.slabs) == 0 {
		donor.carveOff = 0
	}
	// give to need, re-carve from 0
	need.slabs = append(need.slabs, s)
	need.carveOff = 0
	return true
}
