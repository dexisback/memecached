package e2e

import (
	"github.com/dexisback/memecached/internal/observability"
	"github.com/dexisback/memecached/internal/store"
	"testing"
)

func TestLeaseInvalidatedByDelete(t *testing.T) {
	st := store.NewStore(10*1024*1024, observability.NewRegistry())
	item, hit, token := st.Get("k")
	if item != nil || hit || token == 0 {
		t.Fatalf("Get miss = (%v, %v, %d), want (nil, false, token > 0)", item, hit, token)
	}
	st.Delete("k")
	if err := st.Set("k", []byte("value"), 0, 0, token); err != store.ErrLeaseInvalid {
		t.Fatalf("Set with invalidated lease = %v, want %v", err, store.ErrLeaseInvalid)
	}
}
