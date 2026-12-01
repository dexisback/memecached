//Handler = "what to do with a single connection." Stateless-ish, testable without a real socket (pass it a net.Pipe())
//Server = "the process-level concerns": accept loop, graceful shutdown, WaitGroup tracking, the listener

package server

import (
	"bufio"
	"errors"
	"io"
	"net"

	"github.com/dexisback/memecached/internal/observability"
	"github.com/dexisback/memecached/internal/protocol/binary"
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
	if first, err := r.Peek(1); err == nil && first[0] == binary.MagicRequest {
		h.handleBinary(conn, r)
		return
	}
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

func (h *Handler) handleBinary(conn net.Conn, r *bufio.Reader) {
	for {
		header, _, key, value, err := binary.Parse(r)
		if err != nil {
			return
		}

		var response []byte
		switch header.Opcode {
		case binary.OpGet:
			item, hit, _ := h.st.Get(string(key))
			if hit {
				response = item.Value
				h.st.Release(item)
			}
		case binary.OpSet:
			if err := h.st.Set(string(key), value, 0, 0, 0); err != nil {
				return
			}
		case binary.OpAdd:
			if err := h.st.Add(string(key), value, 0, 0, 0); err != nil {
				return
			}
		case binary.OpReplace:
			if err := h.st.Replace(string(key), value, 0, 0, 0); err != nil {
				return
			}
		case binary.OpDelete:
			h.st.Delete(string(key))
		case binary.OpAppend:
			if err := h.st.Append(string(key), value); err != nil {
				return
			}
		case binary.OpPrepend:
			if err := h.st.Prepend(string(key), value); err != nil {
				return
			}
		default:
			return
		}

		if err := binary.WriteResponse(conn, header, response); err != nil {
			return
		}
	}
}

// route a parsed command to the right Store method and encoder:
func (h *Handler) dispatch(cmd *text.Command, w *text.Writer) {
	switch cmd.Op {
	case "get", "gets":
		items := make([]*store.Item, 0, len(cmd.Keys))
		wait := false
		for _, k := range cmd.Keys {
			it, ok, token := h.st.Get(k)
			if ok {
				items = append(items, it)
			} else if token == 0 {
				wait = true
			}
		}

		// Write the response
		if wait {
			w.WriteWait()
		} else {
			w.WriteValue(cmd, items)
		}

		// Release the items so they can be evicted if memory is tight
		for _, it := range items {
			h.st.Release(it)
		}

	case "set", "add", "replace", "append", "prepend":
		var err error
		switch cmd.Op {
		case "set":
			err = h.st.Set(cmd.Key, cmd.Value, cmd.Flags, cmd.Exptime, 0)
		case "add":
			err = h.st.Add(cmd.Key, cmd.Value, cmd.Flags, cmd.Exptime, 0)
		case "replace":
			err = h.st.Replace(cmd.Key, cmd.Value, cmd.Flags, cmd.Exptime, 0)
		case "append":
			err = h.st.Append(cmd.Key, cmd.Value)
		case "prepend":
			err = h.st.Prepend(cmd.Key, cmd.Value)
		}
		if err != nil {
			if !cmd.NoReply {
				if errors.Is(err, store.ErrKeyExists) || errors.Is(err, store.ErrNotFound) {
					w.WriteNotStored(cmd)
				} else {
					w.WriteError("SERVER_ERROR " + err.Error())
				}
			}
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
		var n uint64
		var err error
		if cmd.Op == "incr" {
			n, err = h.st.Incr(cmd.Key, cmd.Delta)
		} else {
			n, err = h.st.Decr(cmd.Key, cmd.Delta)
		}
		if err != nil {
			if !cmd.NoReply {
				if errors.Is(err, store.ErrNotFound) {
					w.WriteNotFound(cmd)
				} else if errors.Is(err, store.ErrNotNumeric) {
					w.WriteError("CLIENT_ERROR cannot increment or decrement non-numeric value")
				} else {
					w.WriteError("SERVER_ERROR " + err.Error())
				}
			}
			return
		}
		w.WriteNumber(cmd, n)

	case "cas":
		err := h.st.CASSet(cmd.Key, cmd.Token, cmd.Value)
		if err != nil {
			if !cmd.NoReply {
				if errors.Is(err, store.ErrCASMismatch) {
					w.WriteExists(cmd)
				} else if errors.Is(err, store.ErrNotFound) {
					w.WriteNotFound(cmd)
				} else {
					w.WriteError("SERVER_ERROR " + err.Error())
				}
			}
			return
		}
		w.WriteStored(cmd)

	case "touch":
		err := h.st.Touch(cmd.Key, cmd.Exptime)
		if err != nil {
			if !cmd.NoReply {
				if errors.Is(err, store.ErrNotFound) {
					w.WriteNotFound(cmd)
				} else {
					w.WriteError("SERVER_ERROR " + err.Error())
				}
			}
			return
		}
		if !cmd.NoReply {
			w.WriteError("TOUCHED")
		}

	default:
		w.WriteError("ERROR")
	}
}
