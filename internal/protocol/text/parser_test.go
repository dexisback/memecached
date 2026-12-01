package text

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestParseGetAndGets(t *testing.T) {
	tests := []struct {
		name      string
		input     string
		wantOp    string
		wantKeys  []string
		wantNoRep bool
	}{
		{
			name:     "single key get",
			input:    "get user:42\r\n",
			wantOp:   "get",
			wantKeys: []string{"user:42"},
		},
		{
			name:     "multi key gets with extra spaces and uppercase op",
			input:    "GETS   k1   k2\tk3\r\n",
			wantOp:   "gets",
			wantKeys: []string{"k1", "k2", "k3"},
		},
		{
			name:      "get with noreply",
			input:     "get foo noreply\r\n",
			wantOp:    "get",
			wantKeys:  []string{"foo"},
			wantNoRep: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cmd, err := Parse(bufio.NewReader(strings.NewReader(tc.input)))
			if err != nil {
				t.Fatalf("Parse(%q) unexpected error: %v", tc.input, err)
			}
			if cmd.Op != tc.wantOp {
				t.Fatalf("Op = %q, want %q", cmd.Op, tc.wantOp)
			}
			if cmd.NoReply != tc.wantNoRep {
				t.Fatalf("NoReply = %v, want %v", cmd.NoReply, tc.wantNoRep)
			}
			if len(cmd.Keys) != len(tc.wantKeys) {
				t.Fatalf("Keys = %v, want %v", cmd.Keys, tc.wantKeys)
			}
			for i := range tc.wantKeys {
				if cmd.Keys[i] != tc.wantKeys[i] {
					t.Fatalf("Keys[%d] = %q, want %q", i, cmd.Keys[i], tc.wantKeys[i])
				}
			}
		})
	}
}

func TestParseStorageCommands(t *testing.T) {
	ops := []string{"set", "add", "replace", "append", "prepend", "SET"}
	for _, op := range ops {
		t.Run(op, func(t *testing.T) {
			input := op + " user:42 12 300 5\r\nalice\r\n"
			cmd, err := Parse(bufio.NewReader(strings.NewReader(input)))
			if err != nil {
				t.Fatalf("Parse unexpected error: %v", err)
			}
			if cmd.Op != strings.ToLower(op) {
				t.Fatalf("Op = %q, want %q", cmd.Op, strings.ToLower(op))
			}
			if cmd.Key != "user:42" || cmd.Flags != 12 || cmd.Exptime != 300 || cmd.NoReply {
				t.Fatalf("unexpected metadata: %+v", cmd)
			}
			if !bytes.Equal(cmd.Value, []byte("alice")) {
				t.Fatalf("Value = %q, want %q", cmd.Value, "alice")
			}
		})
	}

	t.Run("embedded CRLF and noreply", func(t *testing.T) {
		payload := "hello\r\nworld"
		input := "set bin:1 0 -1 12 noreply\r\n" + payload + "\r\n"
		cmd, err := Parse(bufio.NewReader(strings.NewReader(input)))
		if err != nil {
			t.Fatalf("Parse unexpected error: %v", err)
		}
		if !cmd.NoReply || cmd.Exptime != -1 || !bytes.Equal(cmd.Value, []byte(payload)) {
			t.Fatalf("unexpected command: %+v", cmd)
		}
	})

	t.Run("zero-byte value", func(t *testing.T) {
		input := "set empty 0 0 0\r\n\r\n"
		cmd, err := Parse(bufio.NewReader(strings.NewReader(input)))
		if err != nil {
			t.Fatalf("Parse unexpected error: %v", err)
		}
		if len(cmd.Value) != 0 {
			t.Fatalf("Value len = %d, want 0", len(cmd.Value))
		}
	})
}

func TestParseDeleteIncrDecrCASAndTouch(t *testing.T) {
	t.Run("delete variants", func(t *testing.T) {
		for _, tc := range []struct {
			input     string
			wantKey   string
			wantNoRep bool
		}{
			{"delete k1\r\n", "k1", false},
			{"delete k2 0\r\n", "k2", false},
			{"delete k3 noreply\r\n", "k3", true},
			{"delete k4 0 noreply\r\n", "k4", true},
		} {
			cmd, err := Parse(bufio.NewReader(strings.NewReader(tc.input)))
			if err != nil {
				t.Fatalf("Parse(%q) error: %v", tc.input, err)
			}
			if cmd.Op != "delete" || cmd.Key != tc.wantKey || cmd.NoReply != tc.wantNoRep {
				t.Fatalf("Parse(%q) = %+v", tc.input, cmd)
			}
		}
	})

	t.Run("incr and decr", func(t *testing.T) {
		cmd, err := Parse(bufio.NewReader(strings.NewReader("incr counter 5\r\n")))
		if err != nil || cmd.Op != "incr" || cmd.Key != "counter" || cmd.Delta != 5 || cmd.NoReply {
			t.Fatalf("incr got (%+v, %v)", cmd, err)
		}

		cmd, err = Parse(bufio.NewReader(strings.NewReader("DECR counter 12 noreply\r\n")))
		if err != nil || cmd.Op != "decr" || cmd.Key != "counter" || cmd.Delta != 12 || !cmd.NoReply {
			t.Fatalf("decr got (%+v, %v)", cmd, err)
		}
	})

	t.Run("cas", func(t *testing.T) {
		input := "cas k 7 60 9876543210 6 noreply\r\nab\r\ncd\r\n"
		cmd, err := Parse(bufio.NewReader(strings.NewReader(input)))
		if err != nil {
			t.Fatalf("cas error: %v", err)
		}
		if cmd.Op != "cas" || cmd.Key != "k" || cmd.Flags != 7 || cmd.Exptime != 60 || cmd.Token != 9876543210 || !cmd.NoReply {
			t.Fatalf("unexpected cas cmd: %+v", cmd)
		}
		if !bytes.Equal(cmd.Value, []byte("ab\r\ncd")) {
			t.Fatalf("cas Value = %q, want %q", cmd.Value, "ab\r\ncd")
		}
	})

	t.Run("touch", func(t *testing.T) {
		cmd, err := Parse(bufio.NewReader(strings.NewReader("touch k 120 noreply\r\n")))
		if err != nil {
			t.Fatalf("touch error: %v", err)
		}
		if cmd.Op != "touch" || cmd.Key != "k" || cmd.Exptime != 120 || !cmd.NoReply {
			t.Fatalf("unexpected touch cmd: %+v", cmd)
		}
	})
}

func TestParseErrors(t *testing.T) {
	badFormatInputs := []struct {
		name  string
		input string
	}{
		{"blank line", "\r\n"},
		{"whitespace only", "   \r\n"},
		{"get missing key", "get\r\n"},
		{"gets only noreply", "gets noreply\r\n"},
		{"set missing args", "set k 0 0\r\n"},
		{"set extra args", "set k 0 0 1 extra\r\n"},
		{"set bad flags", "set k nope 0 1\r\na\r\n"},
		{"set negative flags", "set k -1 0 1\r\na\r\n"},
		{"set bad exptime", "set k 0 nope 1\r\na\r\n"},
		{"set bad bytes", "set k 0 0 nope\r\n"},
		{"set negative bytes", "set k 0 0 -3\r\n"},
		{"set bad trailer", "set k 0 0 3\r\nabcXX"},
		{"delete missing key", "delete\r\n"},
		{"delete too many args", "delete k 0 extra\r\n"},
		{"incr missing delta", "incr k\r\n"},
		{"incr negative delta", "incr k -1\r\n"},
		{"decr non-numeric delta", "decr k abc\r\n"},
		{"cas missing arg", "cas k 0 0 1\r\n"},
		{"cas bad flags", "cas k x 0 1 1\r\na\r\n"},
		{"cas bad exptime", "cas k 0 x 1 1\r\na\r\n"},
		{"cas bad token", "cas k 0 0 x 1\r\na\r\n"},
		{"cas negative bytes", "cas k 0 0 1 -1\r\n"},
		{"cas bad trailer", "cas k 0 0 1 2\r\nab\n\n"},
		{"touch missing exptime", "touch k\r\n"},
		{"touch bad exptime", "touch k xyz\r\n"},
	}

	for _, tc := range badFormatInputs {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse(bufio.NewReader(strings.NewReader(tc.input)))
			if !errors.Is(err, ErrBadFormat) {
				t.Fatalf("Parse(%q) error = %v, want ErrBadFormat", tc.input, err)
			}
		})
	}

	t.Run("empty stream returns EOF", func(t *testing.T) {
		_, err := Parse(bufio.NewReader(strings.NewReader("")))
		if !errors.Is(err, io.EOF) {
			t.Fatalf("got %v, want io.EOF", err)
		}
	})

	t.Run("truncated set body returns UnexpectedEOF", func(t *testing.T) {
		_, err := Parse(bufio.NewReader(strings.NewReader("set k 0 0 10\r\nabc")))
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("got %v, want io.ErrUnexpectedEOF", err)
		}
	})

	t.Run("truncated cas body returns UnexpectedEOF", func(t *testing.T) {
		_, err := Parse(bufio.NewReader(strings.NewReader("cas k 0 0 1 10\r\nabc")))
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("got %v, want io.ErrUnexpectedEOF", err)
		}
	})

	t.Run("unknown command", func(t *testing.T) {
		_, err := Parse(bufio.NewReader(strings.NewReader("flush_all\r\n")))
		if err == nil || !strings.Contains(err.Error(), "unknown command: flush_all") {
			t.Fatalf("got %v, want unknown command error", err)
		}
	})
}

func TestParseTooLongAndStreamRecovery(t *testing.T) {
	// Buffer smaller than the command line triggers bufio.ErrBufferFull -> ErrTooLong,
	// and Parse must drain through '\n' so subsequent commands on the stream still parse.
	longLine := "get " + strings.Repeat("a", 120) + "\r\n"
	stream := longLine + "get ok\r\n"
	r := bufio.NewReaderSize(strings.NewReader(stream), 64)

	if _, err := Parse(r); !errors.Is(err, ErrTooLong) {
		t.Fatalf("expected ErrTooLong, got %v", err)
	}

	cmd, err := Parse(r)
	if err != nil {
		t.Fatalf("expected recovery after ErrTooLong, got %v", err)
	}
	if cmd.Op != "get" || len(cmd.Keys) != 1 || cmd.Keys[0] != "ok" {
		t.Fatalf("recovered cmd = %+v, want get ok", cmd)
	}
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

func TestParsePipelinedAndChunkedStream(t *testing.T) {
	stream := strings.Join([]string{
		"set a 1 10 4\r\nx\r\ny\r\n",
		"get a b\r\n",
		"incr c 2\r\n",
		"cas a 1 20 55 2 noreply\r\nok\r\n",
		"delete a 0\r\n",
		"touch c 99\r\n",
	}, "")

	r := bufio.NewReader(oneByteReader{r: strings.NewReader(stream)})

	expectedOps := []string{"set", "get", "incr", "cas", "delete", "touch"}
	for i, wantOp := range expectedOps {
		cmd, err := Parse(r)
		if err != nil {
			t.Fatalf("cmd[%d] (%s) error: %v", i, wantOp, err)
		}
		if cmd.Op != wantOp {
			t.Fatalf("cmd[%d] Op = %q, want %q", i, cmd.Op, wantOp)
		}
	}

	if _, err := Parse(r); !errors.Is(err, io.EOF) {
		t.Fatalf("after last command got %v, want io.EOF", err)
	}
}
