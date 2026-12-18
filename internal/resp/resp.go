package resp

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

const (
	maxArrayArgs = 1024
	maxBulkBytes = 16 * 1024 * 1024 // 16 MiB guard against malformed huge payloads
)

// ValueKind identifies the RESP2 wire representation of a reply.
type ValueKind int

const (
	KindSimpleString ValueKind = iota
	KindError
	KindInteger
	KindBulkString
	KindNullBulk
	KindArray
)

// Value represents a RESP2 reply written back to a TCP client.
type Value struct {
	Kind  ValueKind
	Str   string
	Int   int64
	Array []Value
}

// SimpleString creates a RESP simple string reply (+OK).
func SimpleString(s string) Value {
	return Value{Kind: KindSimpleString, Str: s}
}

// Error creates a RESP error reply (-ERR ...).
func Error(msg string) Value {
	return Value{Kind: KindError, Str: msg}
}

// Integer creates a RESP integer reply (:42).
func Integer(n int64) Value {
	return Value{Kind: KindInteger, Int: n}
}

// BulkString creates a RESP bulk string reply ($5\r\nhello\r\n).
func BulkString(s string) Value {
	return Value{Kind: KindBulkString, Str: s}
}

// NullBulk creates a RESP nil bulk string reply ($-1\r\n).
func NullBulk() Value {
	return Value{Kind: KindNullBulk}
}

// StringArray creates a RESP array of bulk strings.
func StringArray(items []string) Value {
	vals := make([]Value, len(items))
	for i, item := range items {
		vals[i] = BulkString(item)
	}
	return Value{Kind: KindArray, Array: vals}
}

// WriteTo serializes the Value onto w in RESP2 wire format.
func (v Value) WriteTo(w *bufio.Writer) error {
	switch v.Kind {
	case KindSimpleString:
		_, err := fmt.Fprintf(w, "+%s\r\n", v.Str)
		return err
	case KindError:
		_, err := fmt.Fprintf(w, "-ERR %s\r\n", v.Str)
		return err
	case KindInteger:
		_, err := fmt.Fprintf(w, ":%d\r\n", v.Int)
		return err
	case KindBulkString:
		_, err := fmt.Fprintf(w, "$%d\r\n%s\r\n", len(v.Str), v.Str)
		return err
	case KindNullBulk:
		_, err := w.WriteString("$-1\r\n")
		return err
	case KindArray:
		if _, err := fmt.Fprintf(w, "*%d\r\n", len(v.Array)); err != nil {
			return err
		}
		for _, elem := range v.Array {
			if err := elem.WriteTo(w); err != nil {
				return err
			}
		}
		return nil
	default:
		return fmt.Errorf("unknown RESP value kind: %d", v.Kind)
	}
}

// ReadCommand reads one client command from r, supporting both RESP2 arrays and inline text.
func ReadCommand(r *bufio.Reader) ([]string, error) {
	for {
		line, err := readLine(r)
		if err != nil {
			return nil, err
		}
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "*") {
			return readRESPArray(r, line)
		}
		args, err := SplitArgs(line)
		if err != nil {
			return nil, err
		}
		if len(args) == 0 {
			continue
		}
		return args, nil
	}
}

// ReadValue reads a single RESP2 reply value (used by our CLI client and tests).
func ReadValue(r *bufio.Reader) (Value, error) {
	line, err := readLine(r)
	if err != nil {
		return Value{}, err
	}
	if len(line) == 0 {
		return Value{}, errors.New("empty RESP reply")
	}

	prefix := line[0]
	payload := line[1:]

	switch prefix {
	case '+':
		return SimpleString(payload), nil
	case '-':
		msg := strings.TrimPrefix(payload, "ERR ")
		return Error(msg), nil
	case ':':
		n, err := strconv.ParseInt(payload, 10, 64)
		if err != nil {
			return Value{}, fmt.Errorf("invalid RESP integer %q: %w", payload, err)
		}
		return Integer(n), nil
	case '$':
		size, err := strconv.Atoi(payload)
		if err != nil {
			return Value{}, fmt.Errorf("invalid bulk length %q: %w", payload, err)
		}
		if size == -1 {
			return NullBulk(), nil
		}
		s, err := readBulkBody(r, size)
		if err != nil {
			return Value{}, err
		}
		return BulkString(s), nil
	case '*':
		count, err := strconv.Atoi(payload)
		if err != nil || count < 0 || count > maxArrayArgs {
			return Value{}, fmt.Errorf("invalid array length %q", payload)
		}
		items := make([]Value, count)
		for i := 0; i < count; i++ {
			item, err := ReadValue(r)
			if err != nil {
				return Value{}, err
			}
			items[i] = item
		}
		return Value{Kind: KindArray, Array: items}, nil
	default:
		return Value{}, fmt.Errorf("unexpected RESP prefix %q", prefix)
	}
}

func readRESPArray(r *bufio.Reader, header string) ([]string, error) {
	count, err := strconv.Atoi(header[1:])
	if err != nil || count <= 0 || count > maxArrayArgs {
		return nil, fmt.Errorf("invalid RESP array count %q", header)
	}

	args := make([]string, 0, count)
	for i := 0; i < count; i++ {
		bulkHeader, err := readLine(r)
		if err != nil {
			return nil, err
		}
		if !strings.HasPrefix(bulkHeader, "$") {
			return nil, fmt.Errorf("expected bulk string header, got %q", bulkHeader)
		}
		size, err := strconv.Atoi(bulkHeader[1:])
		if err != nil {
			return nil, fmt.Errorf("invalid bulk string length %q: %w", bulkHeader, err)
		}
		arg, err := readBulkBody(r, size)
		if err != nil {
			return nil, err
		}
		args = append(args, arg)
	}
	return args, nil
}

func readBulkBody(r *bufio.Reader, size int) (string, error) {
	if size < 0 || size > maxBulkBytes {
		return "", fmt.Errorf("bulk string size out of bounds: %d", size)
	}
	buf := make([]byte, size+2)
	if _, err := io.ReadFull(r, buf); err != nil {
		return "", err
	}
	if buf[size] != '\r' || buf[size+1] != '\n' {
		return "", errors.New("bulk string missing CRLF terminator")
	}
	return string(buf[:size]), nil
}

func readLine(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	line = strings.TrimSuffix(line, "\n")
	line = strings.TrimSuffix(line, "\r")
	return line, nil
}

// SplitArgs parses a shell-like inline command line, respecting single and double quotes.
func SplitArgs(line string) ([]string, error) {
	var args []string
	var cur strings.Builder
	var quote byte
	inToken := false

	for i := 0; i < len(line); i++ {
		ch := line[i]
		if quote != 0 {
			if ch == quote {
				quote = 0
				continue
			}
			if ch == '\\' && i+1 < len(line) {
				i++
				cur.WriteByte(line[i])
				continue
			}
			cur.WriteByte(ch)
			continue
		}

		switch ch {
		case ' ', '\t':
			if inToken {
				args = append(args, cur.String())
				cur.Reset()
				inToken = false
			}
		case '"', '\'':
			quote = ch
			inToken = true
		default:
			cur.WriteByte(ch)
			inToken = true
		}
	}

	if quote != 0 {
		return nil, errors.New("unclosed quote in inline command")
	}
	if inToken {
		args = append(args, cur.String())
	}
	return args, nil
}
