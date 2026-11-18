//store lies b/w item and hashtable

//this is a per-key lock registry. it gives us a mutex for a key even when the item doesnt exist yet
//this helps in lock needed cases like: incr, lease-check on set, lease.go

//example 1 : why cant we just do Item.Lock? because when two clients hit a key at the same time . both lookup the key, both find nothing .
//there;s no *Item to lock yet because theres no item yet

// example 2: lease flow : get k misses -> hands out a lease token .
//now a set k arrives -> must check the lease under a lock. if the item doesnt exist yet, then Item.Lock will be useless

// So: a striped lock keyed by the key string, independent of whether an item exists
package store

import (
	"hash/fnv"
	"sync"
)

// pre allocating an array of 4096 mutexes up front. Whenever i want to touch any key , just has the key name to deterministically pick one of these locks
const lockStripes = 4096

type itemLocks struct {
	stripes [lockStripes]sync.Mutex
}

func (l *itemLocks) forKey(key string) *sync.Mutex {
	h := fnv.New32a()                            //create a 32 bit hasher
	h.Write([]byte(key))                         //convert string to bytes and feed it to the hasher
	return &l.stripes[h.Sum32()&(lockStripes-1)] //spit out final number in int

}
