// Example: standalone Go microservice client connecting to Mini-Redis over TCP
// to demonstrate Cache-Aside speedup and Fixed-Window Rate Limiting.
//
// Run the Mini-Redis server first:
//   go run ./cmd/server -max-keys 500
// Then run this example:
//   go run ./examples/ecommerce_cache
package main

import (
	"bufio"
	"flag"
	"fmt"
	"log"
	"net"
	"time"

	"mini-redis/internal/resp"
)

type client struct {
	conn net.Conn
	r    *bufio.Reader
	w    *bufio.Writer
}

func dial(addr string) (*client, error) {
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		return nil, err
	}
	return &client{
		conn: conn,
		r:    bufio.NewReader(conn),
		w:    bufio.NewWriter(conn),
	}, nil
}

func (c *client) do(args ...string) (resp.Value, error) {
	if err := resp.StringArray(args).WriteTo(c.w); err != nil {
		return resp.Value{}, err
	}
	if err := c.w.Flush(); err != nil {
		return resp.Value{}, err
	}
	return resp.ReadValue(c.r)
}

func fetchProductWithCache(c *client, sku string) (string, string, time.Duration, error) {
	start := time.Now()
	key := "product:" + sku

	val, err := c.do("GET", key)
	if err != nil {
		return "", "", 0, err
	}
	if val.Kind == resp.KindBulkString {
		return val.Str, "Mini-Redis Cache (HIT)", time.Since(start), nil
	}

	// Simulate slow primary SQL database query on cache miss.
	time.Sleep(150 * time.Millisecond)
	record := fmt.Sprintf(`{"sku":%q,"name":"Wireless Headphones","price_inr":4999}`, sku)
	if _, err := c.do("SET", key, record, "EX", "30"); err != nil {
		return "", "", 0, err
	}
	return record, "Primary SQL DB (MISS -> cached 30s)", time.Since(start), nil
}

func checkRateLimit(c *client, user string, limit int64) (bool, int64, error) {
	key := "ratelimit:" + user
	res, err := c.do("INCR", key)
	if err != nil {
		return false, 0, err
	}
	if res.Int == 1 {
		if _, err := c.do("EXPIRE", key, "10"); err != nil {
			return false, res.Int, err
		}
	}
	return res.Int <= limit, res.Int, nil
}

func main() {
	addr := flag.String("addr", "127.0.0.1:6379", "Mini-Redis TCP address")
	flag.Parse()

	c, err := dial(*addr)
	if err != nil {
		log.Fatalf("could not connect to Mini-Redis at %s: %v", *addr, err)
	}
	defer c.conn.Close()

	fmt.Println("=== 1. E-Commerce Cache-Aside Demo ===")
	for attempt := 1; attempt <= 3; attempt++ {
		_, source, elapsed, err := fetchProductWithCache(c, "SKU-101")
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("Attempt %d: %-35s in %v\n", attempt, source, elapsed.Round(time.Microsecond))
	}

	fmt.Println("\n=== 2. API Rate Limiter Demo (max 3 req / 10s) ===")
	for reqNum := 1; reqNum <= 5; reqNum++ {
		allowed, count, err := checkRateLimit(c, "anisa", 3)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("Request %d: allowed=%-5v (count=%d)\n", reqNum, allowed, count)
	}
}
