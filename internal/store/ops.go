//increment decrement logic (and casset logic) lives on Store, not on the
//hashtable: those ops are not a plain map mutation (like get/set) cuz they must
//allocate, bill chunks, touch the class LRU and update the transient cache, as
//per the paper

//lock order -> item lock(striped, by key) is taken first, then Item.Lock. this
//is why we made 2 different things

package store

import "errors"

var (
	ErrNotFound     = errors.New("not found")
	ErrNotNumeric   = errors.New("value is not a valid decimal number")
	ErrCASMismatch  = errors.New("cas token mismatch")
	ErrOutOfMemory  = errors.New("out of memory")
	ErrTooLarge     = errors.New("object too large for cache")
	ErrLeaseInvalid = errors.New("lease token invalid or expired")
)

//Why Decr floors at 0: memcached values are unsigned; decr k 10 on a value of 5 yields 0, not an error and not a negative
//delta = amount to add

//-> protocol/text.parser reads "cas k 100 6"
//-> server dispatches command "cas"
//-> calls store.CASSet(k, 100, []byte("6"))
//0> CASMismatch = reply "exists"
//-> success = reply "stored"
