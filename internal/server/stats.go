package server

import (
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

	// The node keeps its counters under "global"; the per-class entries are
	// reported separately by "stats slabs" and must not be summed here.
	snap := h.reg.Get("global").Snapshot()

	h.line(w, "pid", strconv.Itoa(os.Getpid()))
	h.line(w, "uptime", strconv.FormatInt(int64(time.Since(h.started).Seconds()), 10))
	h.line(w, "time", strconv.FormatInt(time.Now().Unix(), 10))
	h.line(w, "version", "memecached-0.1.0")
	h.line(w, "bytes", strconv.Itoa(assigned))
	h.line(w, "limit_maxbytes", strconv.Itoa(max))

	h.line(w, "cmd_get", strconv.FormatInt(snap.Hits+snap.Misses, 10))
	h.line(w, "cmd_set", strconv.FormatInt(snap.Sets, 10))
	h.line(w, "get_hits", strconv.FormatInt(snap.Hits, 10))
	h.line(w, "get_misses", strconv.FormatInt(snap.Misses, 10))
	h.line(w, "evictions", strconv.FormatInt(snap.Evictions, 10))
	h.line(w, "curr_items", strconv.FormatInt(snap.Items, 10))

	_ = w.WriteError("END")
}

// writeSlabs reports only the slab classes that hold items, like the
// original: empty classes would just be noise.
func (h *StatsHandler) writeSlabs(w Writer) {
	for _, c := range slab.Classes {
		snap := h.reg.Get("class:" + strconv.Itoa(c.ID)).Snapshot()
		if snap.Items == 0 && snap.Bytes == 0 && snap.Evictions == 0 {
			continue
		}
		prefix := strconv.Itoa(c.ID) + ":"
		h.line(w, prefix+"chunk_size", strconv.Itoa(c.ChunkSize))
		h.line(w, prefix+"total_items", strconv.FormatInt(snap.Items, 10))
		h.line(w, prefix+"mem_requested", strconv.FormatInt(snap.Bytes, 10))
		h.line(w, prefix+"evictions", strconv.FormatInt(snap.Evictions, 10))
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
