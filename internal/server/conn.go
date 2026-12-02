//Handler = "what to do with a single connection." Stateless-ish, testable without a real socket (pass it a net.Pipe())
//Server = "the process-level concerns": accept loop, graceful shutdown, WaitGroup tracking, the listener

package server

import (
	"bufio"
	stdbinary "encoding/binary"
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
		header, extras, key, value, err := binary.Parse(r)
		if err != nil {
			return
		}

		status := uint16(binary.StatusSuccess)
		var responseExtras []byte
		var response []byte
		var responseCAS uint64
		storageError := func(err error) {
			status = uint16(binary.StatusInvalidArgs)
			if errors.Is(err, store.ErrNotFound) {
				status = binary.StatusKeyNotFound
			} else if errors.Is(err, store.ErrKeyExists) {
				status = binary.StatusKeyExists
			} else if errors.Is(err, store.ErrOutOfMemory) {
				status = binary.StatusOutOfMemory
			}
		}
		switch header.Opcode {
		case binary.OpGet:
			item, hit, _ := h.st.Get(string(key))
			h.stats.RecordGet(hit)
			if hit {
				response = item.Value()
				responseCAS = item.CAS()
				responseExtras = make([]byte, 4)
				stdbinary.BigEndian.PutUint32(responseExtras, item.Flags)
				h.st.Release(item)
			} else {
				status = binary.StatusKeyNotFound
			}
		case binary.OpSet:
			flags, exptime := binaryStorageExtras(extras)
			if err := h.st.Set(string(key), value, flags, exptime, 0); err != nil {
				storageError(err)
			}
		case binary.OpAdd:
			flags, exptime := binaryStorageExtras(extras)
			if err := h.st.Add(string(key), value, flags, exptime, 0); err != nil {
				storageError(err)
			}
		case binary.OpReplace:
			flags, exptime := binaryStorageExtras(extras)
			if err := h.st.Replace(string(key), value, flags, exptime, 0); err != nil {
				storageError(err)
			}
		case binary.OpDelete:
			if h.st.DeleteIfExists(string(key)) == false {
				status = binary.StatusKeyNotFound
			}
		case binary.OpAppend:
			if err := h.st.Append(string(key), value); err != nil {
				storageError(err)
			}
		case binary.OpPrepend:
			if err := h.st.Prepend(string(key), value); err != nil {
				storageError(err)
			}
		case binary.OpIncrement, binary.OpDecrement:
			if len(extras) < 20 {
				status = binary.StatusInvalidArgs
				break
			}
			delta := stdbinary.BigEndian.Uint64(extras[:8])
			result, err := h.st.Incr(string(key), delta)
			if header.Opcode == binary.OpDecrement {
				result, err = h.st.Decr(string(key), delta)
			}
			if err != nil {
				if errors.Is(err, store.ErrNotFound) {
					status = binary.StatusKeyNotFound
				} else {
					status = binary.StatusIncrDecrNonNum
				}
			} else {
				response = make([]byte, 8)
				stdbinary.BigEndian.PutUint64(response, result)
			}
		case binary.OpTouch:
			if len(extras) < 4 {
				status = binary.StatusInvalidArgs
				break
			}
			if err := h.st.Touch(string(key), int64(stdbinary.BigEndian.Uint32(extras[:4]))); err != nil {
				storageError(err)
			}
		default:
			status = binary.StatusUnknownCommand
		}

		if err := binary.WriteResponseParts(conn, header, status, responseCAS, responseExtras, response); err != nil {
			return
		}
	}
}

func binaryStorageExtras(extras []byte) (uint32, int64) {
	if len(extras) < 8 {
		return 0, 0
	}
	return stdbinary.BigEndian.Uint32(extras[:4]), int64(stdbinary.BigEndian.Uint32(extras[4:8]))
}

// route a parsed command to the right Store method and encoder:
func (h *Handler) dispatch(cmd *text.Command, w *text.Writer) {
	switch cmd.Op {
	case "get", "gets":
		items := make([]*store.Item, 0, len(cmd.Keys))

		// A batch has no way to carry a lease per missing key, so it reports
		// misses the memcached way: the key is just left out of the reply.
		// Leases stay on the single-key path, where the reply has room for
		// the token.
		if len(cmd.Keys) > 1 {
			for _, k := range cmd.Keys {
				it, ok := h.st.Peek(k)
				h.stats.RecordGet(ok)
				if ok {
					items = append(items, it)
				}
			}
			w.WriteValue(cmd, items)

			for _, it := range items {
				h.st.Release(it)
			}
			break
		}

		wait := false
		var leaseToken uint64
		for _, k := range cmd.Keys {
			it, ok, token := h.st.Get(k)
			h.stats.RecordGet(ok)
			if ok {
				items = append(items, it)
			} else if token == 0 {
				wait = true
			} else {
				leaseToken = token
			}
		}

		// Write the response
		if wait {
			w.WriteWait()
		} else if leaseToken > 0 {
			w.WriteLease(leaseToken)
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
			err = h.st.Set(cmd.Key, cmd.Value, cmd.Flags, cmd.Exptime, cmd.LeaseToken)
		case "add":
			err = h.st.Add(cmd.Key, cmd.Value, cmd.Flags, cmd.Exptime, cmd.LeaseToken)
		case "replace":
			err = h.st.Replace(cmd.Key, cmd.Value, cmd.Flags, cmd.Exptime, cmd.LeaseToken)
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
