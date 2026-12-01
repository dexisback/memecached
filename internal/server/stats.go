package server

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/dexisback/memecached/internal/observability"
	"github.com/dexisback/memecached/internal/store"
	"github.com/dexisback/memecached/internal/store/slab"
)

//stats command handler. when a client sends stats\r\n, it dumps the observability.Registry in memcched's format

//what is the format? STAT <name> <value> \r\n for each metric, ending with "r" and an "n"

// stats can also take arguments, like stat slabs, stats items ,stats settings,
type Writer interface {
	WriteError(string) error
}

type StatsHandler struct {
	st      *store.Store
	reg     *observability.Registry
	started time.Time
}

func NewStatsHandler(st *store.Store, reg *observability.Registry) *StatsHandler {
	return &StatsHandler{
		st:      st,
		reg:     reg,
		started: time.Now(),
	}
}

func (h *StatsHandler) RecordGet(hit bool) {
	s := h.reg.Get("global")
	if hit {
		s.Hits.Add(1)
	} else {
		s.Misses.Add(1)
	}
}

func (h *StatsHandler) HandleStats(arg string, w Writer) {
	switch arg {
	case "":
		h.writeGeneral(w)
	case "slabs":
		h.writeSlabs(w)
	case "pools":
		h.writePools(w)
	default:
		w.WriteError("CLIENT_ERROR bad command line")
		return
	}
}
func (h *StatsHandler) writeGeneral(w Writer) {
	assigned, max := h.st.AllocStats()

	h.line(w, "pid", strconv.Itoa(os.Getpid()))
	h.line(w, "uptime", strconv.FormatInt(int64(time.Since(h.started).Seconds()), 10))
	h.line(w, "time", strconv.FormatInt(time.Now().Unix(), 10))
	h.line(w, "version", "memecached-0.1.0")
	h.line(w, "bytes", strconv.Itoa(assigned))
	h.line(w, "limit_maxbytes", strconv.Itoa(max))

	// Aggregate across all pools
	totalHits, totalMisses := int64(0), int64(0)
	for _, snap := range h.reg.Snapshot() {
		totalHits += snap.Hits
		totalMisses += snap.Misses
	}
	h.line(w, "cmd_get", strconv.FormatInt(totalHits+totalMisses, 10))
	h.line(w, "cmd_set", strconv.FormatInt(h.reg.Get("global").Sets.Load(), 10))
	h.line(w, "get_hits", strconv.FormatInt(totalHits, 10))
	h.line(w, "get_misses", strconv.FormatInt(totalMisses, 10))

	// Per-class item count
	totalItems := int64(0)
	for _, snap := range h.reg.Snapshot() {
		totalItems += snap.Items
	}
	h.line(w, "curr_items", strconv.FormatInt(totalItems, 10))

	_ = w.WriteError("END")
}

func (h *StatsHandler) writeSlabs(w Writer) {
	// One block per class
	for _, c := range slab.Classes {
		snap := h.reg.Get(fmt.Sprintf("class:%d", c.ID)).Snapshot()
		h.line(w, fmt.Sprintf("STAT %d:chunk_size", c.ID), strconv.Itoa(c.ChunkSize))
		h.line(w, fmt.Sprintf("STAT %d:total_items", c.ID), strconv.FormatInt(snap.Items, 10))
		h.line(w, fmt.Sprintf("STAT %d:total_bytes", c.ID), strconv.FormatInt(snap.Bytes, 10))
	}
	_ = w.WriteError("END")
}

func (h *StatsHandler) writePools(w Writer) {
	for name, snap := range h.reg.Snapshot() {
		prefix := "pool:" + name
		h.line(w, prefix+":hits", strconv.FormatInt(snap.Hits, 10))
		h.line(w, prefix+":misses", strconv.FormatInt(snap.Misses, 10))
		h.line(w, prefix+":sets", strconv.FormatInt(snap.Sets, 10))
		h.line(w, prefix+":deletes", strconv.FormatInt(snap.Deletes, 10))
		h.line(w, prefix+":evictions", strconv.FormatInt(snap.Evictions, 10))
		h.line(w, prefix+":items", strconv.FormatInt(snap.Items, 10))
		h.line(w, prefix+":bytes", strconv.FormatInt(snap.Bytes, 10))
		h.line(w, prefix+":hit_rate", strconv.FormatFloat(snap.HitRate, 'f', 4, 64))
	}
	_ = w.WriteError("END")
}

// line writes "STAT <name> <value>\r\n".
func (h *StatsHandler) line(w Writer, name, value string) {
	_ = w.WriteError("STAT " + name + " " + value)
}
