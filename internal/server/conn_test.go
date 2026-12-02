package server

import (
	"strings"
	"testing"

	"github.com/dexisback/memecached/internal/observability"
	"github.com/dexisback/memecached/internal/protocol/text"
	"github.com/dexisback/memecached/internal/store"
)

// A batched get must not lose its hits when one key misses. Before this was
// fixed, "get a b c" with only c missing returned a single LEASE line and
// dropped a and b.
func TestDispatchBatchGetKeepsHits(t *testing.T) {
	reg := observability.NewRegistry()
	st := store.NewStore(1<<20, reg)
	if err := st.Set("a", []byte("1"), 0, 0, 0); err != nil {
		t.Fatalf("Set a: %v", err)
	}
	if err := st.Set("b", []byte("2"), 0, 0, 0); err != nil {
		t.Fatalf("Set b: %v", err)
	}
	h := NewHandler(st, reg)

	var out strings.Builder
	w := text.NewWriter(func(b []byte) error {
		out.Write(b)
		return nil
	})
	h.dispatch(&text.Command{Op: "get", Keys: []string{"a", "b", "c"}}, w)

	want := "VALUE a 0 1\r\n1\r\nVALUE b 0 1\r\n2\r\nEND\r\n"
	if got := out.String(); got != want {
		t.Fatalf("batch get = %q, want %q", got, want)
	}
}
