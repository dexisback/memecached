package binary

import (
	"bytes"
	stdBinary "encoding/binary"
	"errors"
	"io"
	"testing"
)

func buildRawRequest(h Header, extras, key, value []byte) []byte {
	h.ExtrasLength = uint8(len(extras))
	h.KeyLength = uint16(len(key))
	h.TotalBody = uint32(len(extras) + len(key) + len(value))

	var buf bytes.Buffer
	_ = stdBinary.Write(&buf, stdBinary.BigEndian, h)
	buf.Write(extras)
	buf.Write(key)
	buf.Write(value)
	return buf.Bytes()
}

func TestParseRequests(t *testing.T) {
	tests := []struct {
		name       string
		header     Header
		extras     []byte
		key        []byte
		value      []byte
		wantExtras []byte
		wantKey    []byte
		wantValue  []byte
	}{
		{
			name: "get with key only",
			header: Header{
				Magic:  MagicRequest,
				Opcode: OpGet,
				Opaque: 0x11223344,
				CAS:    42,
			},
			key:       []byte("user:42"),
			wantKey:   []byte("user:42"),
			wantValue: nil,
		},
		{
			name: "set with extras key and value",
			header: Header{
				Magic:    MagicRequest,
				Opcode:   OpSet,
				DataType: 0x01,
				VBucket:  7,
				Opaque:   0xdeadbeef,
				CAS:      99,
			},
			extras:     []byte{0, 0, 0, 1, 0, 0, 1, 44},
			key:        []byte("session:abc"),
			value:      []byte("payload-bytes"),
			wantExtras: []byte{0, 0, 0, 1, 0, 0, 1, 44},
			wantKey:    []byte("session:abc"),
			wantValue:  []byte("payload-bytes"),
		},
		{
			name: "noop empty body",
			header: Header{
				Magic:  MagicRequest,
				Opcode: OpNoop,
				Opaque: 5,
			},
		},
		{
			name: "extras and key without value",
			header: Header{
				Magic:  MagicRequest,
				Opcode: OpTouch,
				Opaque: 9,
			},
			extras:     []byte{0, 0, 0, 60},
			key:        []byte("k1"),
			wantExtras: []byte{0, 0, 0, 60},
			wantKey:    []byte("k1"),
		},
		{
			name: "extras and value without key",
			header: Header{
				Magic:  MagicRequest,
				Opcode: OpFlush,
			},
			extras:     []byte{0, 0, 0, 10},
			value:      []byte("v"),
			wantExtras: []byte{0, 0, 0, 10},
			wantValue:  []byte("v"),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pkt := buildRawRequest(tc.header, tc.extras, tc.key, tc.value)
			h, extras, key, value, err := Parse(bytes.NewReader(pkt))
			if err != nil {
				t.Fatalf("Parse unexpected error: %v", err)
			}
			if h.Magic != MagicRequest || h.Opcode != tc.header.Opcode || h.Opaque != tc.header.Opaque || h.CAS != tc.header.CAS || h.VBucket != tc.header.VBucket || h.DataType != tc.header.DataType {
				t.Fatalf("parsed header mismatch: got %+v, want like %+v", h, tc.header)
			}
			if !bytes.Equal(extras, tc.wantExtras) {
				t.Fatalf("extras = %x, want %x", extras, tc.wantExtras)
			}
			if !bytes.Equal(key, tc.wantKey) {
				t.Fatalf("key = %q, want %q", key, tc.wantKey)
			}
			if !bytes.Equal(value, tc.wantValue) {
				t.Fatalf("value = %q, want %q", value, tc.wantValue)
			}
		})
	}
}

func TestParseWireByteOrder(t *testing.T) {
	// Exact 24-byte header in network byte order (big-endian) + key "ab" + val "xyz".
	raw := []byte{
		MagicRequest, OpDelete, // Magic, Opcode
		0x00, 0x02, // KeyLength = 2
		0x00,       // ExtrasLength = 0
		0x00,       // DataType = 0
		0x00, 0x03, // VBucket = 3
		0x00, 0x00, 0x00, 0x05, // TotalBody = 5
		0x01, 0x02, 0x03, 0x04, // Opaque
		0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x09, // CAS = 9
		'a', 'b', 'x', 'y', 'z',
	}

	h, extras, key, val, err := Parse(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("Parse error: %v", err)
	}
	if h.KeyLength != 2 || h.VBucket != 3 || h.TotalBody != 5 || h.Opaque != 0x01020304 || h.CAS != 9 {
		t.Fatalf("unexpected header: %+v", h)
	}
	if extras != nil || string(key) != "ab" || string(val) != "xyz" {
		t.Fatalf("got extras=%v key=%q val=%q", extras, key, val)
	}
}

func TestParseErrors(t *testing.T) {
	t.Run("empty reader returns EOF", func(t *testing.T) {
		_, _, _, _, err := Parse(bytes.NewReader(nil))
		if !errors.Is(err, io.EOF) {
			t.Fatalf("got %v, want io.EOF", err)
		}
	})

	t.Run("truncated header returns UnexpectedEOF", func(t *testing.T) {
		_, _, _, _, err := Parse(bytes.NewReader([]byte{MagicRequest, OpGet, 0, 1}))
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("got %v, want io.ErrUnexpectedEOF", err)
		}
	})

	t.Run("bad magic returns ErrBadMagic", func(t *testing.T) {
		pkt := buildRawRequest(Header{Magic: MagicResponse, Opcode: OpGet}, nil, []byte("k"), nil)
		_, _, _, _, err := Parse(bytes.NewReader(pkt))
		if !errors.Is(err, ErrBadMagic) {
			t.Fatalf("got %v, want ErrBadMagic", err)
		}
	})

	t.Run("truncated body returns UnexpectedEOF", func(t *testing.T) {
		pkt := buildRawRequest(Header{Magic: MagicRequest, Opcode: OpSet}, nil, []byte("k"), []byte("12345"))
		truncated := pkt[:len(pkt)-3]
		_, _, _, _, err := Parse(bytes.NewReader(truncated))
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("got %v, want io.ErrUnexpectedEOF", err)
		}
	})
}

type oneByteReader struct {
	r io.Reader
}

func (o oneByteReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	return o.r.Read(p[:1])
}

func TestParseStreamAndChunkedReads(t *testing.T) {
	var stream bytes.Buffer
	stream.Write(buildRawRequest(Header{Magic: MagicRequest, Opcode: OpSet, Opaque: 1}, []byte{0, 0, 0, 0, 0, 0, 0, 5}, []byte("k1"), []byte("v1")))
	stream.Write(buildRawRequest(Header{Magic: MagicRequest, Opcode: OpGet, Opaque: 2}, nil, []byte("k1"), nil))
	stream.Write(buildRawRequest(Header{Magic: MagicRequest, Opcode: OpDelete, Opaque: 3}, nil, []byte("k1"), nil))

	r := oneByteReader{r: &stream}
	wantOps := []uint8{OpSet, OpGet, OpDelete}
	for i, op := range wantOps {
		h, _, key, _, err := Parse(r)
		if err != nil {
			t.Fatalf("packet[%d] Parse error: %v", i, err)
		}
		if h.Opcode != op || h.Opaque != uint32(i+1) || string(key) != "k1" {
			t.Fatalf("packet[%d] mismatch: header=%+v key=%q", i, h, key)
		}
	}

	if _, _, _, _, err := Parse(r); !errors.Is(err, io.EOF) {
		t.Fatalf("after stream end got %v, want io.EOF", err)
	}
}

func TestWriteResponse(t *testing.T) {
	t.Run("with value", func(t *testing.T) {
		req := &Header{
			Magic:  MagicRequest,
			Opcode: OpGet,
			Opaque: 0xabcdef01,
			CAS:    777,
		}
		var out bytes.Buffer
		if err := WriteResponse(&out, req, []byte("hello")); err != nil {
			t.Fatalf("WriteResponse error: %v", err)
		}

		raw := out.Bytes()
		if len(raw) != 24+5 {
			t.Fatalf("len = %d, want 29", len(raw))
		}
		var resp Header
		if err := stdBinary.Read(bytes.NewReader(raw[:24]), stdBinary.BigEndian, &resp); err != nil {
			t.Fatalf("decode response header: %v", err)
		}
		if resp.Magic != MagicResponse || resp.Opcode != OpGet || resp.Opaque != 0xabcdef01 || resp.CAS != 777 || resp.KeyLength != 0 || resp.TotalBody != 5 {
			t.Fatalf("unexpected response header: %+v", resp)
		}
		if string(raw[24:]) != "hello" {
			t.Fatalf("body = %q, want %q", raw[24:], "hello")
		}
	})

	t.Run("empty value", func(t *testing.T) {
		req := &Header{Opcode: OpDelete, Opaque: 12, CAS: 0}
		var out bytes.Buffer
		if err := WriteResponse(&out, req, nil); err != nil {
			t.Fatalf("WriteResponse error: %v", err)
		}
		if out.Len() != 24 {
			t.Fatalf("len = %d, want 24", out.Len())
		}
		var resp Header
		_ = stdBinary.Read(bytes.NewReader(out.Bytes()), stdBinary.BigEndian, &resp)
		if resp.Magic != MagicResponse || resp.Opcode != OpDelete || resp.TotalBody != 0 || resp.Opaque != 12 {
			t.Fatalf("unexpected empty response header: %+v", resp)
		}
	})

	t.Run("writer errors", func(t *testing.T) {
		errWrite := errors.New("write failed")
		failHeader := &failingWriter{failAfter: 0, err: errWrite}
		if err := WriteResponse(failHeader, &Header{Opcode: OpGet}, []byte("hi")); !errors.Is(err, errWrite) {
			t.Fatalf("expected header write error, got %v", err)
		}

		failBody := &failingWriter{failAfter: 1, err: errWrite}
		if err := WriteResponse(failBody, &Header{Opcode: OpGet}, []byte("hi")); !errors.Is(err, errWrite) {
			t.Fatalf("expected body write error, got %v", err)
		}
	})
}

type failingWriter struct {
	calls     int
	failAfter int
	err       error
}

func (f *failingWriter) Write(p []byte) (int, error) {
	if f.calls >= f.failAfter {
		return 0, f.err
	}
	f.calls++
	return len(p), nil
}
