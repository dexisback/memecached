//finally, lease

//solves: stale cache and thundering herds
//when a get misses, we hand out 64 bit token(a lease)
//when client tries to set the value back, check if that lease is still valid
//if someone else dlted they key in the meantime, the lease is invalid and set is rejected

package store

import (
	"sync"
)

const leaseWindow = 10

type LeaseManager struct {
	mu     sync.Mutex
	tokens map[string]uint64 // key -> active lease token
	expiry map[string]int64  // key -> unix time when lease expires (10s window)
	next   uint64            // monotonically increasing token counter
}

func NewLeaseManager() *LeaseManager {
	return &LeaseManager{
		tokens: make(map[string]uint64),
		expiry: make(map[string]int64),
		next:   0,
	}
}

func (lm *LeaseManager) Issue(key string, now int64) (uint64, bool) {
	lm.mu.Lock()
	defer lm.mu.Unlock()

	if expiry, ok := lm.expiry[key]; ok {
		if now < expiry {
			return 0, false //active lease exists, caller must wait
		}
		//else lease has expired. so remove it
		delete(lm.tokens, key)
		delete(lm.expiry, key)

	}

	lm.next++
	token := lm.next
	lm.tokens[key] = token
	lm.expiry[key] = now + leaseWindow
	return token, true

}

func (lm *LeaseManager) Validate(key string, token uint64) bool {
	lm.mu.Lock()
	defer lm.mu.Unlock()

	t, ok := lm.tokens[key]
	if !ok || t != token {
		return false
	}
	delete(lm.tokens, key)
	delete(lm.expiry, key)

	return true
}

func (lm *LeaseManager) Invalidate(key string) {
	lm.mu.Lock()
	defer lm.mu.Unlock()

	delete(lm.tokens, key)
	delete(lm.expiry, key)
}

func (lm *LeaseManager) Sweep(now int64) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	for k, exp := range lm.expiry {
		if now >= exp {
			delete(lm.tokens, k)
			delete(lm.expiry, k)
		}
	}
}
