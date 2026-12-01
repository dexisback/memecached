//reads raw bytes off the network and turns them into a structured Go command (or an error)
//it does NOT execute anything, rather just translates

//so we'll be converting smth like "set user:42 0 300 5\r\nalice\r\n"  (<command><key><flags><exptime><bytes>)

// NOTE: because its TCP, the \r\n and the word alice might not arrive at the server at the exact same time. soln - we design parser to read the first line, parse the "5" from it, and then read exactly more 5 bytes from it. We cant just read until the next \r\n because the value incoming might contain "\r\n"
package text

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// Command is the parsed structure handed to the server.
type Command struct {
	Op         string   // "set", "get", "delete", "incr", etc.
	Key        string   // the key (for get, there can be multiple, handled separately)
	Keys       []string // for multi-get
	Flags      uint32
	Exptime    int64
	Value      []byte
	Delta      uint64 // for incr/decr
	Token      uint64 // for cas
	LeaseToken uint64 // optional lease token for storage commands
	NoReply    bool   // if the client sent "noreply"
}

var (
	ErrBadFormat = errors.New("bad command format")
	ErrTooLong   = errors.New("command line too long")
)

// parse reads one command from the reader:
func Parse(r *bufio.Reader) (*Command, error) {
	// FIX: Use ReadSlice to limit max line size, preventing OOM from malicious clients.
	// 4096 bytes is more than enough for any valid memcached command line.
	lineBytes, err := r.ReadSlice('\n')
	if err == bufio.ErrBufferFull {
		// If it's longer than 4096, we still need to drain it or we'll corrupt the stream.
		for err == bufio.ErrBufferFull {
			_, err = r.ReadSlice('\n')
		}
		return nil, ErrTooLong
	} else if err != nil {
		return nil, err
	}

	line := string(lineBytes)
	line = strings.TrimRight(line, "\r\n")
	if len(line) == 0 {
		return nil, ErrBadFormat
	}

	//now split into tokens
	// FIX: Use strings.Fields instead of strings.Split to handle consecutive spaces.
	// strings.Split("set  user", " ") -> ["set", "", "user"]
	// strings.Fields("set  user") -> ["set", "user"]
	parts := strings.Fields(line)
	if len(parts) == 0 {
		return nil, ErrBadFormat
	}

	// FIX: Normalize command name to lowercase so "SET" and "set" behave the same.
	cmd := &Command{Op: strings.ToLower(parts[0])}

	//server executes the set normally, but supresses it response.
	if parts[len(parts)-1] == "noreply" {
		cmd.NoReply = true
		parts = parts[:len(parts)-1] //breaking noreply token so that command parser can read the remaining stuff
	}

	//route based on command
	switch cmd.Op {
	case "get", "gets":
		if len(parts) < 2 {
			return nil, ErrBadFormat
		}
		// get can have multiple keys: get k1 k2 k3
		cmd.Keys = parts[1:]

	case "set", "add", "replace", "append", "prepend":
		if len(parts) != 5 && len(parts) != 6 {
			return nil, ErrBadFormat
		}
		cmd.Key = parts[1]
		flags, err := strconv.ParseUint(parts[2], 10, 32)
		if err != nil {
			return nil, ErrBadFormat
		}
		cmd.Flags = uint32(flags)

		exptime, err := strconv.ParseInt(parts[3], 10, 64)
		if err != nil {
			return nil, ErrBadFormat
		}
		cmd.Exptime = exptime
		if len(parts) == 6 {
			leaseToken, err := strconv.ParseUint(parts[5], 10, 64)
			if err != nil {
				return nil, ErrBadFormat
			}
			cmd.LeaseToken = leaseToken
		}

		n, err := strconv.Atoi(parts[4])
		if err != nil || n < 0 {
			return nil, ErrBadFormat
		}

		buf := make([]byte, n) //allocate a buffer of "n" size(the size given in the request, and read only them. so we dont miss out on genuine \r\n strings (if))
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		// consume \r\n
		trailer := make([]byte, 2)
		if _, err := io.ReadFull(r, trailer); err != nil {
			return nil, err
		}
		if !bytes.Equal(trailer, []byte("\r\n")) {
			return nil, ErrBadFormat
		}

		cmd.Value = buf

	case "delete":
		// FIX: Handle the legacy optional "0" argument in delete (e.g. "delete key 0")
		if len(parts) < 2 || len(parts) > 3 {
			return nil, ErrBadFormat
		}
		cmd.Key = parts[1]

	case "stats":
		if len(parts) > 2 {
			return nil, ErrBadFormat
		}
		if len(parts) == 2 {
			cmd.Key = parts[1]
		}

	case "incr", "decr":
		if len(parts) != 3 {
			return nil, ErrBadFormat
		}
		cmd.Key = parts[1]
		delta, err := strconv.ParseUint(parts[2], 10, 64)
		if err != nil {
			return nil, ErrBadFormat
		}
		cmd.Delta = delta

	case "cas":
		if len(parts) != 6 {
			return nil, ErrBadFormat
		}
		cmd.Key = parts[1]

		// FIX: Check errors on all strconv calls instead of ignoring them with "_"
		flags, err := strconv.ParseUint(parts[2], 10, 32)
		if err != nil {
			return nil, ErrBadFormat
		}
		cmd.Flags = uint32(flags)

		exptime, err := strconv.ParseInt(parts[3], 10, 64)
		if err != nil {
			return nil, ErrBadFormat
		}
		cmd.Exptime = exptime

		token, err := strconv.ParseUint(parts[4], 10, 64)
		if err != nil {
			return nil, ErrBadFormat
		}
		cmd.Token = token

		n, err := strconv.Atoi(parts[5])
		// FIX: Check for negative byte count to prevent panic on make([]byte, n)
		if err != nil || n < 0 {
			return nil, ErrBadFormat
		}

		// Read value block
		buf := make([]byte, n)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		trailer := make([]byte, 2)
		if _, err := io.ReadFull(r, trailer); err != nil {
			return nil, err
		}
		// FIX: Validate the CAS trailer is actually \r\n
		if !bytes.Equal(trailer, []byte("\r\n")) {
			return nil, ErrBadFormat
		}
		cmd.Value = buf

	case "touch":
		if len(parts) != 3 {
			return nil, ErrBadFormat
		}
		cmd.Key = parts[1]
		// FIX: Check error on ParseInt
		exptime, err := strconv.ParseInt(parts[2], 10, 64)
		if err != nil {
			return nil, ErrBadFormat
		}
		cmd.Exptime = exptime

	default:
		return nil, fmt.Errorf("unknown command: %s", cmd.Op)
	}

	return cmd, nil
}
