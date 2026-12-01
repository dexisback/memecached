// the binary parser and encoder. because client can send through text (ASCII interpretation then we do), or binaries aswell (which we will interpret here)
package binary

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

var ErrBadMagic = errors.New("bad magic byte")

func Parse(r io.Reader) (*Header, []byte, []byte, []byte, error) {
	var h Header

	// 1. Read exactly 24 bytes into the struct. binary.Read automatically handles Endianness and field sizes.
	if err := binary.Read(r, binary.BigEndian, &h); err != nil {
		return nil, nil, nil, nil, err
	}

	// 2. Validate magic
	if h.Magic != MagicRequest {
		return nil, nil, nil, nil, ErrBadMagic
	}

	// 3. Read the body
	body := make([]byte, h.TotalBody)
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, nil, nil, nil, err
	}

	// 4. Slice the body into Extras, Key, and Value based on lengths
	// The order in the body is always: Extras, Key, Value.
	var extras, key, value []byte

	if h.ExtrasLength > 0 {
		extras = body[:h.ExtrasLength]
	}

	keyStart := h.ExtrasLength
	keyEnd := int(keyStart) + int(h.KeyLength)
	if int(keyStart) > len(body) || keyEnd > len(body) {
		return nil, nil, nil, nil, fmt.Errorf("invalid binary body lengths")
	}
	key = body[keyStart:keyEnd]

	if len(body) > int(keyEnd) {
		value = body[keyEnd:]
	}

	return &h, extras, key, value, nil
}

// writing back -- serialises a binary response back to the network
func WriteResponse(w io.Writer, h *Header, value []byte) error {
	return WriteResponseStatus(w, h, StatusSuccess, value)
}

func WriteResponseStatus(w io.Writer, h *Header, status uint16, value []byte) error {
	return WriteResponseParts(w, h, status, h.CAS, nil, value)
}

func WriteResponseParts(w io.Writer, h *Header, status uint16, cas uint64, extras, value []byte) error {
	resp := Header{
		Magic:        MagicResponse,
		Opcode:       h.Opcode,
		Opaque:       h.Opaque,
		VBucket:      status,
		CAS:          cas,
		ExtrasLength: uint8(len(extras)),
		KeyLength:    0,
		TotalBody:    uint32(len(extras) + len(value)),
	}

	if err := binary.Write(w, binary.BigEndian, resp); err != nil {
		return err
	}

	if len(extras) > 0 {
		if _, err := w.Write(extras); err != nil {
			return err
		}
	}
	if len(value) > 0 {
		if _, err := w.Write(value); err != nil {
			return err
		}
	}

	return nil

}
