//increment decrement logic (and casset logic)
//these above are ops that cant be a plain map (like get/set) cuz they mutate smth and so MUST be atomic, as per the paper

//lock order -> item lock(striped, by key) is taken first, then Item.Lock. this is why we made 2 different things

package store

import (
	"errors"
	"strconv"
)

var (
	ErrNotFound     = errors.New("not found")
	ErrNotNumeric   = errors.New("value is not a valid decimal number")
	ErrCASMismatch  = errors.New("cas token mismatch")
	ErrOutOfMemory  = errors.New("out of memory")
	ErrTooLarge     = errors.New("object too large for cache")
	ErrLeaseInvalid = errors.New("lease token invalid or expired")
)

//incr atomically adds delta to the item at key. the value must be a valid unsigned decimal string. Returns the new value

// lock order : item lock first, then Item.Lock
func (ht *HashTable) Incr(key string, delta uint64) (uint64, error) {
	il := ht.locks.forKey(key)
	il.Lock()
	defer il.Unlock()

	it := ht.Get(key)
	if it == nil {
		return 0, ErrNotFound
	}
	//now Item Lock
	it.Lock.Lock()
	defer it.Lock.Unlock()
	oldLen := len(it.Value)

	n, err := strconv.ParseUint(string(it.Value), 10, 64)
	if err != nil {
		return 0, ErrNotNumeric
	}

	n += delta
	it.Value = []byte(strconv.FormatUint(n, 10))
	it.CAS++
	if ht.stats != nil {
		ht.stats.Get("global").Bytes.Add(int64(len(it.Value) - oldLen))
	}
	return n, nil
}

func (ht *HashTable) Decr(key string, delta uint64) (uint64, error) {
	il := ht.locks.forKey(key)
	il.Lock()
	defer il.Unlock()

	it := ht.Get(key)
	if it == nil {
		return 0, ErrNotFound
	}

	it.Lock.Lock()
	defer it.Lock.Unlock()
	oldLen := len(it.Value)

	n, err := strconv.ParseUint(string(it.Value), 10, 64)
	if err != nil {
		return 0, ErrNotNumeric
	}
	if delta > n {
		n = 0
	} else {
		n -= delta
	}
	it.Value = []byte(strconv.FormatUint(n, 10))
	it.CAS++
	if ht.stats != nil {
		ht.stats.Get("global").Bytes.Add(int64(len(it.Value) - oldLen))
	}
	return n, nil
}

// CASSet writes newVal only if the item's current CAS equals token.
// Returns ErrCASMismatch if another writer changed it since the client's
// gets. Returns ErrNotFound if the key no longer exists.
func (ht *HashTable) CASSet(key string, token uint64, newVal []byte) error {
	il := ht.locks.forKey(key)
	il.Lock()
	defer il.Unlock()

	it := ht.Get(key)
	if it == nil {
		return ErrNotFound
	}

	it.Lock.Lock()
	defer it.Lock.Unlock()

	if it.CAS != token {
		return ErrCASMismatch
	}
	it.Value = newVal
	it.CAS++
	return nil
}

//Why Decr floors at 0: memcached values are unsigned; decr k 10 on a value of 5 yields 0, not an error and not a negative
//delta = amount to add

//-> protocol/text.parser reads "cas k 100 6"
//-> server dispatches command "cas"
//-> calls store.CASSet(k, 100, []byte("6"))
//0> CASMismatch = reply "exists"
//-> success = reply "stored"
