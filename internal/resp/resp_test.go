package resp

import (
	"bufio"
	"bytes"
	"strings"
	"testing"
)

func TestReadCommandRESPArray(t *testing.T) {
	wire := "*4\r\n$3\r\nSET\r\n$6\r\nuser:1\r\n$11\r\nhello world\r\n$2\r\nEX\r\n"
	r := bufio.NewReader(strings.NewReader(wire))

	args, err := ReadCommand(r)
	if err != nil {
		t.Fatalf("ReadCommand failed: %v", err)
	}
	want := []string{"SET", "user:1", "hello world", "EX"}
	if len(args) != len(want) {
		t.Fatalf("expected %d args, got %d: %v", len(want), len(args), args)
	}
	for i := range want {
		if args[i] != want[i] {
			t.Fatalf("arg[%d]: want %q, got %q", i, want[i], args[i])
		}
	}
}

func TestReadCommandInlineQuoted(t *testing.T) {
	r := bufio.NewReader(strings.NewReader("SET greeting \"hello mini redis\"\r\n"))
	args, err := ReadCommand(r)
	if err != nil {
		t.Fatalf("ReadCommand inline failed: %v", err)
	}
	want := []string{"SET", "greeting", "hello mini redis"}
	if len(args) != len(want) {
		t.Fatalf("expected %v, got %v", want, args)
	}
	for i := range want {
		if args[i] != want[i] {
			t.Fatalf("arg[%d]: want %q, got %q", i, want[i], args[i])
		}
	}
}

func TestRoundTripValues(t *testing.T) {
	cases := []Value{
		SimpleString("OK"),
		Error("wrong number of arguments"),
		Integer(42),
		BulkString("mini-redis"),
		NullBulk(),
		StringArray([]string{"a", "b"}),
	}

	var buf bytes.Buffer
	w := bufio.NewWriter(&buf)
	for _, c := range cases {
		if err := c.WriteTo(w); err != nil {
			t.Fatalf("WriteTo failed: %v", err)
		}
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush failed: %v", err)
	}

	r := bufio.NewReader(&buf)
	for i, want := range cases {
		got, err := ReadValue(r)
		if err != nil {
			t.Fatalf("case %d ReadValue failed: %v", i, err)
		}
		if got.Kind != want.Kind || got.Str != want.Str || got.Int != want.Int || len(got.Array) != len(want.Array) {
			t.Fatalf("case %d mismatch: want %+v, got %+v", i, want, got)
		}
	}
}
