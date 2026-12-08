package kv

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// Op is the kind of a client command.
type Op uint8

const (
	// OpGet reads a key. Reads go through the log like writes (docs/PLAN.md
	// §5.3), so a Get is linearizable by the same argument.
	OpGet Op = iota + 1
	// OpPut sets a key to a value.
	OpPut
	// OpDelete removes a key.
	OpDelete
)

// String returns the op's name.
func (o Op) String() string {
	switch o {
	case OpGet:
		return "Get"
	case OpPut:
		return "Put"
	case OpDelete:
		return "Delete"
	default:
		return fmt.Sprintf("Op(%d)", uint8(o))
	}
}

// Command is one client operation as it is replicated in the Raft log
// (docs/PLAN.md §5.1). ClientID and Seq identify it for exactly-once
// execution (§5.2): a client numbers its operations 1, 2, 3, ... and a retry
// reuses the same Seq.
type Command struct {
	ClientID uint64
	Seq      uint64
	Op       Op
	Key      string
	// Value is the value of a Put; empty for Get and Delete.
	Value []byte
}

// ErrBadCommand is the result of applying bytes that are not a valid
// encoded Command. Applying them changes nothing.
var ErrBadCommand = errors.New("kv: bad command")

// codecVersion is the first byte of every encoded command.
const codecVersion = 1

// headerLen is version, op, clientID and seq.
const headerLen = 1 + 1 + 8 + 8

// Validate checks that c can be encoded and applied: a known op, a non-zero
// client ID and sequence number, a non-empty key, and a value only on Put.
func (c Command) Validate() error {
	switch {
	case c.Op != OpGet && c.Op != OpPut && c.Op != OpDelete:
		return fmt.Errorf("%w: unknown op %d", ErrBadCommand, uint8(c.Op))
	case c.ClientID == 0:
		return fmt.Errorf("%w: client ID 0", ErrBadCommand)
	case c.Seq == 0:
		return fmt.Errorf("%w: sequence number 0", ErrBadCommand)
	case c.Key == "":
		return fmt.Errorf("%w: empty key", ErrBadCommand)
	case c.Op != OpPut && len(c.Value) > 0:
		return fmt.Errorf("%w: %v with a value", ErrBadCommand, c.Op)
	case uint64(len(c.Key)) > 1<<32-1 || uint64(len(c.Value)) > 1<<32-1:
		return fmt.Errorf("%w: key or value longer than 2^32-1 bytes", ErrBadCommand)
	}
	return nil
}

// Encode returns the deterministic binary encoding of a valid command:
//
//	version u8 | op u8 | clientID u64 | seq u64 | len(key) u32 | key | len(value) u32 | value
//
// with integers little-endian. There are no maps and no optional fields, so
// equal commands always encode to equal bytes, and every valid encoding
// decodes back to the command it came from. Encode panics if c is invalid;
// call Validate first for untrusted input.
func (c Command) Encode() []byte {
	if err := c.Validate(); err != nil {
		panic(fmt.Sprintf("kv: invariant violated: encoding an invalid command: %v", err))
	}
	b := make([]byte, 0, headerLen+4+len(c.Key)+4+len(c.Value))
	b = append(b, codecVersion, byte(c.Op))
	b = binary.LittleEndian.AppendUint64(b, c.ClientID)
	b = binary.LittleEndian.AppendUint64(b, c.Seq)
	b = binary.LittleEndian.AppendUint32(b, uint32(len(c.Key)))
	b = append(b, c.Key...)
	b = binary.LittleEndian.AppendUint32(b, uint32(len(c.Value)))
	b = append(b, c.Value...)
	return b
}

// DecodeCommand decodes an encoded command. It is strict: it rejects an
// unknown version, any length that does not match the data, trailing bytes
// and every command Validate rejects, so for any b it accepts,
// Encode(DecodeCommand(b)) == b. Errors wrap ErrBadCommand. The returned
// Value does not alias b.
func DecodeCommand(b []byte) (Command, error) {
	var c Command
	if len(b) < headerLen+4+4 {
		return c, fmt.Errorf("%w: %d bytes is too short", ErrBadCommand, len(b))
	}
	if b[0] != codecVersion {
		return c, fmt.Errorf("%w: version %d", ErrBadCommand, b[0])
	}
	c.Op = Op(b[1])
	c.ClientID = binary.LittleEndian.Uint64(b[2:])
	c.Seq = binary.LittleEndian.Uint64(b[10:])
	rest := b[headerLen:]
	key, rest, err := lengthPrefixed(rest, "key")
	if err != nil {
		return Command{}, err
	}
	value, rest, err := lengthPrefixed(rest, "value")
	if err != nil {
		return Command{}, err
	}
	if len(rest) != 0 {
		return Command{}, fmt.Errorf("%w: %d trailing bytes", ErrBadCommand, len(rest))
	}
	c.Key = string(key)
	if len(value) > 0 {
		c.Value = append([]byte(nil), value...)
	}
	if err := c.Validate(); err != nil {
		return Command{}, err
	}
	return c, nil
}

// lengthPrefixed splits a u32-length-prefixed field off the front of b.
func lengthPrefixed(b []byte, what string) (field, rest []byte, err error) {
	if len(b) < 4 {
		return nil, nil, fmt.Errorf("%w: truncated %s length", ErrBadCommand, what)
	}
	n := uint64(binary.LittleEndian.Uint32(b))
	b = b[4:]
	if n > uint64(len(b)) {
		return nil, nil, fmt.Errorf("%w: %s length %d exceeds the %d remaining bytes", ErrBadCommand, what, n, len(b))
	}
	return b[:n], b[n:], nil
}
