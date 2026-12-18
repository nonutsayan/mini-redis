package main

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"strings"

	"mini-redis/internal/resp"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:6379", "Mini-Redis server address")
	flag.Parse()

	conn, err := net.Dial("tcp", *addr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Could not connect to %s: %v\n", *addr, err)
		os.Exit(1)
	}
	defer conn.Close()

	netReader := bufio.NewReader(conn)
	netWriter := bufio.NewWriter(conn)
	stdin := bufio.NewScanner(os.Stdin)

	fmt.Printf("Connected to Mini-Redis at %s (type 'exit' or 'QUIT' to close)\n", *addr)
	for {
		fmt.Printf("%s> ", *addr)
		if !stdin.Scan() {
			break
		}

		line := strings.TrimSpace(stdin.Text())
		if line == "" {
			continue
		}
		if strings.EqualFold(line, "exit") {
			break
		}

		args, err := resp.SplitArgs(line)
		if err != nil {
			fmt.Printf("(error) %v\n", err)
			continue
		}

		if err := resp.StringArray(args).WriteTo(netWriter); err != nil {
			fmt.Fprintf(os.Stderr, "Write failed: %v\n", err)
			break
		}
		if err := netWriter.Flush(); err != nil {
			fmt.Fprintf(os.Stderr, "Flush failed: %v\n", err)
			break
		}

		reply, err := resp.ReadValue(netReader)
		if err != nil {
			if err == io.EOF {
				fmt.Println("Connection closed by server.")
				break
			}
			fmt.Fprintf(os.Stderr, "Read failed: %v\n", err)
			break
		}

		fmt.Println(formatReply(reply, ""))
		if strings.EqualFold(args[0], "QUIT") {
			break
		}
	}
}

func formatReply(v resp.Value, indent string) string {
	switch v.Kind {
	case resp.KindSimpleString:
		return v.Str
	case resp.KindError:
		return "(error) ERR " + v.Str
	case resp.KindInteger:
		return fmt.Sprintf("(integer) %d", v.Int)
	case resp.KindBulkString:
		return fmt.Sprintf("%q", v.Str)
	case resp.KindNullBulk:
		return "(nil)"
	case resp.KindArray:
		if len(v.Array) == 0 {
			return "(empty array)"
		}
		var b strings.Builder
		for i, item := range v.Array {
			if i > 0 {
				b.WriteByte('\n')
			}
			fmt.Fprintf(&b, "%s%d) %s", indent, i+1, formatReply(item, indent+"   "))
		}
		return b.String()
	default:
		return "(unknown)"
	}
}
