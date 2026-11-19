// the binary parser and encoder. because client can send through text (ASCII interpretation then we do), or binaries aswell (which we will interpret here)
package binary

import (
	"encoding/binary"
	"errors"
	"io"
)

const (
	MagicRequest  = 0x80
	MagicResponse = 0x81

	// Opcodes
	OpGet       = 0x00
	OpSet       = 0x01
	OpAdd       = 0x02
	OpReplace   = 0x03
	OpDelete    = 0x04
	OpIncrement = 0x05
	OpDecrement = 0x06
	OpQuit      = 0x07
	OpFlush     = 0x08
	OpGetQ      = 0x09
	OpNoop      = 0x0a
	OpGetK      = 0x0c
	OpGetKQ     = 0x0d
	OpAppend    = 0x0e
	OpPrepend   = 0x0f
	OpTouch     = 0x1c
	OpGAT       = 0x1d
	OpGATQ      = 0x1e
) //well this is how they do it in the og repo

// Header is the exact 24-byte struct layout of a memcached binary packet.
type Header struct {
	Magic        uint8
	Opcode       uint8
	KeyLength    uint16
	ExtrasLength uint8
	DataType     uint8
	VBucket      uint16
	TotalBody    uint32
	Opaque       uint32
	CAS          uint64
}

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
	keyEnd := keyStart + uint8(h.KeyLength) // KeyLength is uint16, but safely fits in uint8 here
	key = body[keyStart:keyEnd]

	if len(body) > int(keyEnd) {
		value = body[keyEnd:]
	}

	return &h, extras, key, value, nil
}

// writing back -- serialises a binary response back to the network
func WriteResponse(w io.Writer, h *Header, value []byte) error {
	resp := Header{
		Magic:     MagicResponse,
		Opcode:    h.Opcode,
		Opaque:    h.Opaque,
		CAS:       h.CAS, //server bumps this if needed
		KeyLength: 0,
		TotalBody: uint32(len(value)),
	}

	if err := binary.Write(w, binary.BigEndian, resp); err != nil {
		return err
	}

	// Write the value payload
	if len(value) > 0 {
		if _, err := w.Write(value); err != nil {
			return err
		}
	}

	return nil

}
