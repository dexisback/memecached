package binary

// Status codes (for responses)
const (
	StatusSuccess         = 0x00
	StatusKeyNotFound     = 0x01
	StatusKeyExists       = 0x02
	StatusValueTooLarge   = 0x03
	StatusInvalidArgs     = 0x04
	StatusItemNotStored   = 0x05
	StatusIncrDecrNonNum  = 0x06
	StatusVBucketMismatch = 0x07
	StatusAuthError       = 0x08
	StatusAuthContinue    = 0x09
	StatusUnknownCommand  = 0x81
	StatusOutOfMemory     = 0x82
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
