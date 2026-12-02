package store

import (
	"bytes"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/dexisback/memecached/internal/store/slab"
)

// A class whose items are much colder must give up its slab when another class
// runs out of memory, and its live items must be evicted with it.
func TestSlabReassignmentEvictsColderClass(t *testing.T) {
	s := NewStore(3*slab.SlabSize, nil)

	small := bytes.Repeat([]byte("s"), 96)
	for i := 0; i < 4000; i++ {
		if err := s.Set("small:"+strconv.Itoa(i), small, 0, 0, 0); err != nil {
			t.Fatalf("set small:%d: %v", i, err)
		}
	}
	// Age the whole class past the 20% rule.
	aged := time.Now().Unix() - 100
	for i := 0; i < 4000; i++ {
		s.ht.Get("small:" + strconv.Itoa(i)).Touch(aged)
	}

	big := bytes.Repeat([]byte("b"), 600*1024)
	for i := 0; i < 3; i++ {
		if err := s.Set("big:"+strconv.Itoa(i), big, 0, 0, 0); err != nil {
			t.Fatalf("set big:%d: %v", i, err)
		}
	}

	assigned, max := s.AllocStats()
	if assigned > max {
		t.Fatalf("assigned %d exceeds max %d", assigned, max)
	}
	for i := 0; i < 3; i++ {
		if _, ok, _ := s.Get("big:" + strconv.Itoa(i)); !ok {
			t.Fatalf("big:%d missing after the move", i)
		}
	}
	cached := 0
	for i := 0; i < 4000; i++ {
		if _, ok, _ := s.Get("small:" + strconv.Itoa(i)); ok {
			cached++
		}
	}
	if cached != 0 {
		t.Fatalf("expected the moved slab's items to be evicted, %d still cached", cached)
	}
}

// A chunk a reader is copying must not be recycled until that reader releases.
func TestPinnedItemSurvivesDeleteUntilRelease(t *testing.T) {
	s := NewStore(4*slab.SlabSize, nil)
	value := []byte("pinned-value")
	if err := s.Set("k", value, 0, 0, 0); err != nil {
		t.Fatal(err)
	}

	it, ok, _ := s.Get("k")
	if !ok {
		t.Fatal("miss on a key just set")
	}
	s.Delete("k")

	if got := string(it.Value()); got != "pinned-value" {
		t.Fatalf("pinned value changed to %q", got)
	}
	if _, ok, _ := s.Get("k"); ok {
		t.Fatal("key still visible after delete")
	}

	reused := s.alloc.Alloc(len(value))
	if reused == nil {
		t.Fatal("alloc failed")
	}
	if &reused[0] == &it.Value()[0] {
		t.Fatal("chunk handed out again while a reader still pins it")
	}

	s.Release(it)
	next := s.alloc.Alloc(len(value))
	if next == nil || &next[0] != &it.Value()[0] {
		t.Fatal("chunk was not returned to the allocator after the last release")
	}
}

// A gets token must never be reused, not even after the key is deleted and
// recreated (CAS ABA).
func TestCASTokenNeverRepeats(t *testing.T) {
	s := NewStore(4*slab.SlabSize, nil)

	if err := s.Set("k", []byte("a"), 0, 0, 0); err != nil {
		t.Fatal(err)
	}
	it, _, _ := s.Get("k")
	first := it.CAS()
	s.Release(it)

	if err := s.Set("k", []byte("b"), 0, 0, 0); err != nil {
		t.Fatal(err)
	}
	it, _, _ = s.Get("k")
	second := it.CAS()
	s.Release(it)
	if first == second {
		t.Fatal("overwrite reused the previous CAS token")
	}
	if err := s.CASSet("k", first, []byte("c")); err != ErrCASMismatch {
		t.Fatalf("stale token accepted: %v", err)
	}

	s.Delete("k")
	if err := s.Set("k", []byte("a"), 0, 0, 0); err != nil {
		t.Fatal(err)
	}
	if err := s.CASSet("k", first, []byte("c")); err != ErrCASMismatch {
		t.Fatalf("token from a deleted item accepted: %v", err)
	}
	if err := s.CASSet("k", second, []byte("c")); err != ErrCASMismatch {
		t.Fatalf("token from the deleted item accepted: %v", err)
	}

	it, _, _ = s.Get("k")
	current := it.CAS()
	s.Release(it)
	if err := s.CASSet("k", current, []byte("c")); err != nil {
		t.Fatalf("current token rejected: %v", err)
	}
}

// The warm-up hold-off only needs recent deletes; the log must not grow with
// one entry per key ever deleted.
func TestDeleteLogStaysBounded(t *testing.T) {
	s := NewStore(8*slab.SlabSize, nil)
	value := []byte("v")
	total := 3 * lastDeletedCap

	for i := 0; i < total; i++ {
		key := "k:" + strconv.Itoa(i)
		if err := s.Set(key, value, 0, 0, 0); err != nil {
			t.Fatal(err)
		}
		s.Delete(key)
	}

	s.mu.RLock()
	n, q := len(s.lastDeleted), len(s.lastDeletedQ)
	s.mu.RUnlock()
	if n > lastDeletedCap || q > lastDeletedCap {
		t.Fatalf("delete log grew to map=%d queue=%d, cap=%d", n, q, lastDeletedCap)
	}
	if s.LastDeleted("k:" + strconv.Itoa(total-1)).IsZero() {
		t.Fatal("most recent delete was pruned")
	}
}

// set/incr/get on one key must never interleave into a broken value.
func TestConcurrentSetIncrGet(t *testing.T) {
	s := NewStore(8*slab.SlabSize, nil)
	if err := s.Set("k", []byte("0"), 0, 0, 0); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for worker := 0; worker < 9; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 300; i++ {
				switch worker % 3 {
				case 0:
					_ = s.Set("k", []byte(strconv.Itoa(i)), 0, 0, 0)
				case 1:
					if _, err := s.Incr("k", 1); err != nil && err != ErrNotNumeric {
						t.Errorf("incr: %v", err)
					}
				case 2:
					it, ok, _ := s.Get("k")
					if ok {
						_ = it.Value()
						_ = it.CAS()
						s.Release(it)
					}
				}
			}
		}(worker)
	}
	wg.Wait()

	it, ok, _ := s.Get("k")
	if !ok {
		t.Fatal("key disappeared")
	}
	defer s.Release(it)
	if _, err := strconv.ParseUint(string(it.Value()), 10, 64); err != nil {
		t.Fatalf("value was corrupted to %q", it.Value())
	}
}

// Readers must always see the value that was published for the key, even while
// another goroutine deletes and rebuilds it and the chunks are recycled.
func TestReadersSeeIntactValuesWhileKeysChurn(t *testing.T) {
	s := NewStore(2*slab.SlabSize, nil)
	const key = "k"
	payload := bytes.Repeat([]byte("x"), 512)
	if err := s.Set(key, payload, 0, 0, 0); err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				s.Delete(key)
				_ = s.Set(key, payload, 0, 0, 0)
			}
		}
	}()

	for i := 0; i < 500; i++ {
		it, ok, _ := s.Get(key)
		if !ok {
			continue
		}
		if got := it.Value(); !bytes.Equal(got, payload) {
			t.Fatalf("reader saw a corrupted value: %q", got)
		}
		s.Release(it)
	}
	close(stop)
	wg.Wait()
}
