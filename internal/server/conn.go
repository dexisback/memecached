package server

import (
	"bufio"
	"errors"
	"io"
	"net"

	"github.com/dexisback/memecached/internal/protocol/text"
	"github.com/dexisback/memecached/internal/store"
)

type Handler struct {
	st *store.Store
}

func NewHandler(st *store.Store) *Handler {
	return &Handler{st: st}
}

// accept connections on the listener and spawn a goroutine per connection:
func (h *Handler) ServeTCP(l net.Listener) error {
	for {
		conn, err := l.Accept()
		if err != nil {
			return err
		}
		go h.handleConn(conn)
	}
}

func (h *Handler) handleConn(conn net.Conn) {
	defer conn.Close()

	// Buffer the reader and writer for performance
	r := bufio.NewReader(conn)

	// We wrap conn.Write in a closure so the text.Writer can call it
	w := text.NewWriter(func(b []byte) error {
		_, err := conn.Write(b)
		return err
	})

	for {
		cmd, err := text.Parse(r)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return // client disconnected cleanly
			}
			// Protocol error: tell the client and close the connection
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
			it, ok := h.st.Get(k)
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
		err := h.st.Set(cmd.Key, cmd.Value, cmd.Flags, cmd.Exptime)
		if err != nil {
			w.WriteError("SERVER_ERROR " + err.Error())
			return
		}
		w.WriteStored(cmd)

	case "delete":
		h.st.Delete(cmd.Key)
		w.WriteDeleted(cmd)

	case "incr", "decr":
		// We'll wire this up to store.Incr/Decr in the next step
		w.WriteError("SERVER_ERROR not implemented yet")

	default:
		w.WriteError("ERROR")
	}
}
