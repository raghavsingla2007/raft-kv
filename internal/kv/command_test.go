package kv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"
)

func put(client, seq uint64, key, value string) Command {
	return Command{ClientID: client, Seq: seq, Op: OpPut, Key: key, Value: []byte(value)}
}

func get(client, seq uint64, key string) Command {
	return Command{ClientID: client, Seq: seq, Op: OpGet, Key: key}
}

func del(client, seq uint64, key string) Command {
	return Command{ClientID: client, Seq: seq, Op: OpDelete, Key: key}
}

func equalCommands(a, b Command) bool {
	return a.ClientID == b.ClientID && a.Seq == b.Seq && a.Op == b.Op && a.Key == b.Key && bytes.Equal(a.Value, b.Value)
}

func TestCodec_RoundTrip(t *testing.T) {
	tests := []struct {
		name string
		c    Command
	}{
		{"put", put(7, 1, "k", "v")},
		{"put empty value", put(7, 2, "k", "")},
		{"put binary value", Command{ClientID: 1<<64 - 1, Seq: 1<<64 - 1, Op: OpPut, Key: "\x00\xff", Value: []byte{0, 1, 2, 255}}},
		{"get", get(1, 9, "key/with/slashes")},
		{"delete", del(3, 4, "x")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := tt.c.Encode()
			got, err := DecodeCommand(b)
			if err != nil {
				t.Fatalf("DecodeCommand: %v", err)
			}
			if !equalCommands(got, tt.c) {
				t.Fatalf("decoded %+v, want %+v", got, tt.c)
			}
			if again := got.Encode(); !bytes.Equal(again, b) {
				t.Fatalf("re-encoded %x, want %x", again, b)
			}
		})
	}
}

// TestCodec_EncodingIsDeterministic: the encoding is a fixed layout, so it
// is pinned byte for byte.
func TestCodec_EncodingIsDeterministic(t *testing.T) {
	want := []byte{
		1, byte(OpPut),
		2, 0, 0, 0, 0, 0, 0, 0, // client 2
		3, 0, 0, 0, 0, 0, 0, 0, // seq 3
		1, 0, 0, 0, 'k',
		2, 0, 0, 0, 'v', 'w',
	}
	if got := put(2, 3, "k", "vw").Encode(); !bytes.Equal(got, want) {
		t.Fatalf("Encode = %v, want %v", got, want)
	}
}

func TestCodec_DecodeRejectsInvalidInput(t *testing.T) {
	valid := put(2, 3, "k", "v").Encode()
	mutate := func(f func(b []byte) []byte) []byte { return f(append([]byte(nil), valid...)) }
	tests := []struct {
		name string
		b    []byte
	}{
		{"empty", nil},
		{"short", valid[:10]},
		{"bad version", mutate(func(b []byte) []byte { b[0] = 2; return b })},
		{"unknown op", mutate(func(b []byte) []byte { b[1] = 9; return b })},
		{"zero op", mutate(func(b []byte) []byte { b[1] = 0; return b })},
		{"client 0", mutate(func(b []byte) []byte { clear(b[2:10]); return b })},
		{"seq 0", mutate(func(b []byte) []byte { clear(b[10:18]); return b })},
		{"key length too long", mutate(func(b []byte) []byte { binary.LittleEndian.PutUint32(b[18:], 99); return b })},
		{"value length too long", mutate(func(b []byte) []byte { binary.LittleEndian.PutUint32(b[23:], 99); return b })},
		{"value length too short", mutate(func(b []byte) []byte { binary.LittleEndian.PutUint32(b[23:], 0); return b })},
		{"trailing byte", append(append([]byte(nil), valid...), 0)},
		{"truncated value", valid[:len(valid)-1]},
		{"empty key", Command{ClientID: 1, Seq: 1, Op: OpGet, Key: "x"}.Encode()[:18:18]},
		{"get with a value", mutate(func(b []byte) []byte { b[1] = byte(OpGet); return b })},
		{"delete with a value", mutate(func(b []byte) []byte { b[1] = byte(OpDelete); return b })},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := DecodeCommand(tt.b); !errors.Is(err, ErrBadCommand) {
				t.Fatalf("DecodeCommand(%v) error = %v, want ErrBadCommand", tt.b, err)
			}
		})
	}
}

func TestCodec_DecodedValueDoesNotAliasInput(t *testing.T) {
	b := put(1, 1, "k", "abc").Encode()
	c, err := DecodeCommand(b)
	if err != nil {
		t.Fatal(err)
	}
	b[len(b)-1] = 'X'
	if string(c.Value) != "abc" {
		t.Fatalf("value changed to %q with the input bytes", c.Value)
	}
}

func TestCodec_EncodePanicsOnInvalidCommand(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("Encode of an invalid command did not panic")
		}
	}()
	Command{ClientID: 1, Seq: 1, Op: OpGet, Key: "k", Value: []byte("v")}.Encode()
}

// FuzzCommandDecode: DecodeCommand never panics, and whatever it accepts
// re-encodes to exactly the input bytes (the codec is canonical) and decodes
// again to the same command. Only the seed corpus below runs in make check;
// `go test -fuzz=FuzzCommandDecode ./internal/kv` explores further.
func FuzzCommandDecode(f *testing.F) {
	for _, c := range []Command{put(1, 1, "k", "v"), put(1<<63, 5, "key", ""), get(2, 3, "a"), del(9, 9, "zz")} {
		f.Add(c.Encode())
	}
	f.Add([]byte{})
	f.Add([]byte{1})
	f.Add([]byte{1, 2, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 255, 255, 255, 255})
	f.Fuzz(func(t *testing.T, b []byte) {
		c, err := DecodeCommand(b)
		if err != nil {
			if !errors.Is(err, ErrBadCommand) {
				t.Fatalf("error %v does not wrap ErrBadCommand", err)
			}
			return
		}
		enc := c.Encode()
		if !bytes.Equal(enc, b) {
			t.Fatalf("accepted %x but re-encoded it as %x", b, enc)
		}
		c2, err := DecodeCommand(enc)
		if err != nil || !equalCommands(c, c2) {
			t.Fatalf("second decode = %+v, %v; want %+v", c2, err, c)
		}
	})
}

// FuzzCommandRoundTrip: every command that passes Validate survives
// Encode/DecodeCommand unchanged.
func FuzzCommandRoundTrip(f *testing.F) {
	f.Add(uint64(1), uint64(1), uint8(OpPut), "k", []byte("v"))
	f.Add(uint64(7), uint64(2), uint8(OpGet), "key", []byte(nil))
	f.Add(uint64(0), uint64(2), uint8(OpDelete), "", []byte("x"))
	f.Fuzz(func(t *testing.T, client, seq uint64, op uint8, key string, value []byte) {
		c := Command{ClientID: client, Seq: seq, Op: Op(op), Key: key, Value: value}
		if c.Validate() != nil {
			return
		}
		got, err := DecodeCommand(c.Encode())
		if err != nil || !equalCommands(got, c) {
			t.Fatalf("round trip of %+v = %+v, %v", c, got, err)
		}
	})
}
