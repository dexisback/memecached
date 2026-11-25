//Handler = "what to do with a single connection." Stateless-ish, testable without a real socket (pass it a net.Pipe())
//Server = "the process-level concerns": accept loop, graceful shutdown, WaitGroup tracking, the listener

package server

import (
	"bufio"
	"errors"
	"io"
	"net"

	"github.com/dexisback/memecached/internal/observability"
	"github.com/dexisback/memecached/internal/protocol/text"
	"github.com/dexisback/memecached/internal/store"
)

type Handler struct {
	st *store.Store
	// reg   *observability.Registry
	stats *StatsHandler
}

func NewHandler(st *store.Store, reg *observability.Registry) *Handler {
	return &Handler{
		st: st,
		// reg:   reg,
		stats: NewStatsHandler(st, reg),
	}
}

// accept connections on the listener and spawn a goroutine per connection:
func (h *Handler) HandleConn(conn net.Conn) {
	defer conn.Close()
	r := bufio.NewReader(conn)
	w := text.NewWriter(func(b []byte) error {
		_, err := conn.Write(b)
		return err
	})

	for {
		cmd, err := text.Parse(r)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return
			}
			w.WriteError("ERROR")
			return
		}
		h.dispatch(cmd, w)
	}
}

// route a parsed command to the right Store method and encoder:
func (h *Handler) dispatch(cmd *text.Command, w *text.Writer) {
	switch cmd.Op {
	case "get", "gets":
		items := make([]*store.Item, 0, len(cmd.Keys))
		for _, k := range cmd.Keys {
			it, ok, _ := h.st.Get(k)
			if ok {
				items = append(items, it)
			}
		}

		// Write the response
		w.WriteValue(cmd, items)

		// Release the items so they can be evicted if memory is tight
		for _, it := range items {
			h.st.Release(it)
		}

	case "set", "add", "replace", "append", "prepend":
		// We'll handle the different semantics (add/replace) later.
		// For now, treat them all as a basic set.
		err := h.st.Set(cmd.Key, cmd.Value, cmd.Flags, cmd.Exptime, 0)
		if err != nil {
			w.WriteError("SERVER_ERROR " + err.Error())
			return
		}
		w.WriteStored(cmd)

	case "delete":
		h.st.Delete(cmd.Key)
		w.WriteDeleted(cmd)
	case "stats":
		arg := ""
		if len(cmd.Key) > 0 {
			arg = cmd.Key
		}
		h.stats.HandleStats(arg, w)

	case "incr", "decr":
		// We'll wire this up to store.Incr/Decr in the next step
		w.WriteError("SERVER_ERROR not implemented yet")

	default:
		w.WriteError("ERROR")
	}
}
