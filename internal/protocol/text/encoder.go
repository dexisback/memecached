// this is the reverse of the parser. used while returning resopnse(on cycle up)
package text

import (
	"strconv"

	"github.com/dexisback/memecached/internal/store"
)

// writer handles formatting responses back to the client. We pass in an function so we can test the encoder without needing a real TCP connection
type Writer struct {
	out func([]byte) error
}

func NewWriter(out func([]byte) error) *Writer {
	return &Writer{out: out}
}

func (w *Writer) WriteRaw(b []byte) error {
	return w.out(b)
}

// WriteValue formats a succesful GET or GETS response
func (w *Writer) WriteValue(cmd *Command, items []*store.Item) error {
	var buf []byte

	for _, it := range items {
		buf = append(buf, "VALUE "...)
		buf = append(buf, it.Key()...)
		buf = append(buf, ' ')
		buf = strconv.AppendUint(buf, uint64(it.Flags), 10)
		buf = append(buf, ' ')
		value := it.Value()
		buf = strconv.AppendInt(buf, int64(len(value)), 10)

		// For GETS, memecached adds the CAS token: VALUE <key> <flags> <bytes> <cas>
		if cmd.Op == "gets" {
			buf = append(buf, ' ')
			buf = strconv.AppendUint(buf, it.CAS(), 10)
		}

		buf = append(buf, "\r\n"...)
		buf = append(buf, value...)
		buf = append(buf, "\r\n"...)
	}

	buf = append(buf, "END\r\n"...) //we always terminate w END

	return w.out(buf)
}

func (w *Writer) WriteValues(cmd *Command, values map[string][]byte) error {
	var buf []byte
	for _, key := range cmd.Keys {
		value, ok := values[key]
		if !ok {
			continue
		}
		buf = append(buf, "VALUE "...)
		buf = append(buf, key...)
		buf = append(buf, " 0 "...)
		buf = strconv.AppendInt(buf, int64(len(value)), 10)
		if cmd.Op == "gets" {
			buf = append(buf, " 0"...)
		}
		buf = append(buf, "\r\n"...)
		buf = append(buf, value...)
		buf = append(buf, "\r\n"...)
	}
	buf = append(buf, "END\r\n"...)
	return w.out(buf)
}

func (w *Writer) WriteStored(cmd *Command) error {
	if cmd.NoReply {
		return nil
	}
	return w.out([]byte("STORED\r\n"))
}

func (w *Writer) WriteNotStored(cmd *Command) error {
	if cmd.NoReply {
		return nil
	}
	return w.out([]byte("NOT_STORED\r\n"))
}

func (w *Writer) WriteDeleted(cmd *Command) error {
	if cmd.NoReply {
		return nil
	}
	return w.out([]byte("DELETED\r\n"))
}

func (w *Writer) WriteNotFound(cmd *Command) error {
	if cmd.NoReply {
		return nil
	}
	return w.out([]byte("NOT_FOUND\r\n"))
}

func (w *Writer) WriteExists(cmd *Command) error {
	if cmd.NoReply {
		return nil
	}
	return w.out([]byte("EXISTS\r\n"))
}

func (w *Writer) WriteNumber(cmd *Command, n uint64) error {
	if cmd.NoReply {
		return nil
	}
	buf := strconv.AppendUint(nil, n, 10)
	buf = append(buf, "\r\n"...)
	return w.out(buf)
}

func (w *Writer) WriteWait() error {
	return w.out([]byte("WAIT\r\n"))
}

func (w *Writer) WriteLease(token uint64) error {
	return w.out([]byte("LEASE " + strconv.FormatUint(token, 10) + "\r\n"))
}

func (w *Writer) WriteError(msg string) error {
	return w.out([]byte(msg + "\r\n"))
}

//GETS is exactly like GET, but it also returns the CAS token with the value
//why ? because if a client wants to do a safe read-modify-write , it must use GETS to get hold of CAS token to figure out if someone else did or no
//why not include CAS in GET in itself? because not everyone wants to read then write shanaya, this is high scale we're talking about, oh my god
