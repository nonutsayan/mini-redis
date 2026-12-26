package server

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"mini-redis/internal/resp"
	"mini-redis/internal/store"
)

func TestRouterCommandsAndHooks(t *testing.T) {
	st := store.New(store.Config{SweepInterval: time.Hour})
	defer st.Close()

	router := NewRouter(st)

	var writes []string
	var cmds []string
	router.SetWriteHook(func(args []string) {
		writes = append(writes, strings.Join(args, " "))
	})
	router.SetCommandHook(func(cmd string, _ time.Duration, _ bool) {
		cmds = append(cmds, cmd)
	})

	if res := router.Execute([]string{"PING"}); res.Reply.Str != "PONG" {
		t.Fatalf("expected PONG, got %+v", res.Reply)
	}
	if res := router.Execute([]string{"SET", "user:1", "Anisa", "EX", "30"}); res.Reply.Str != "OK" {
		t.Fatalf("expected OK, got %+v", res.Reply)
	}
	if res := router.Execute([]string{"GET", "user:1"}); res.Reply.Kind != resp.KindBulkString || res.Reply.Str != "Anisa" {
		t.Fatalf("expected Anisa, got %+v", res.Reply)
	}
	if res := router.Execute([]string{"TTL", "user:1"}); res.Reply.Int <= 0 {
		t.Fatalf("expected positive TTL, got %+v", res.Reply)
	}
	if res := router.Execute([]string{"PERSIST", "user:1"}); res.Reply.Int != 1 {
		t.Fatalf("expected PERSIST=1, got %+v", res.Reply)
	}
	if res := router.Execute([]string{"INCR", "hits"}); res.Reply.Int != 1 {
		t.Fatalf("expected INCR=1, got %+v", res.Reply)
	}
	if res := router.Execute([]string{"INCRBY", "hits", "4"}); res.Reply.Int != 5 {
		t.Fatalf("expected INCRBY=5, got %+v", res.Reply)
	}
	if res := router.Execute([]string{"KEYS", "user:*"}); len(res.Reply.Array) != 1 || res.Reply.Array[0].Str != "user:1" {
		t.Fatalf("unexpected KEYS result: %+v", res.Reply)
	}
	if res := router.Execute([]string{"DBSIZE"}); res.Reply.Int != 2 {
		t.Fatalf("expected DBSIZE=2, got %+v", res.Reply)
	}
	if res := router.Execute([]string{"DEL", "missing"}); res.Reply.Int != 0 {
		t.Fatalf("expected DEL=0 for missing key, got %+v", res.Reply)
	}
	if res := router.Execute([]string{"SET", "bad", "v", "EX", "0"}); res.Reply.Kind != resp.KindError {
		t.Fatalf("expected error for EX 0, got %+v", res.Reply)
	}
	if res := router.Execute([]string{"INFO"}); !strings.Contains(res.Reply.Str, "key_count:2") {
		t.Fatalf("unexpected INFO output: %q", res.Reply.Str)
	}

	// Only actual mutations should trigger WriteHook (SET user:1, PERSIST user:1, INCR hits, INCRBY hits 4).
	if len(writes) != 4 {
		t.Fatalf("expected 4 write hook calls, got %d: %v", len(writes), writes)
	}
	if len(cmds) != 12 {
		t.Fatalf("expected 12 command hook calls, got %d", len(cmds))
	}
}

func sendRESP(t *testing.T, r *bufio.Reader, w *bufio.Writer, args ...string) resp.Value {
	t.Helper()
	if err := resp.StringArray(args).WriteTo(w); err != nil {
		t.Fatalf("WriteTo failed: %v", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush failed: %v", err)
	}
	val, err := resp.ReadValue(r)
	if err != nil {
		t.Fatalf("ReadValue failed: %v", err)
	}
	return val
}

func TestTCPServerConcurrentClients(t *testing.T) {
	st := store.New(store.Config{SweepInterval: time.Hour})
	defer st.Close()

	srv := NewTCPServer("127.0.0.1:0", NewRouter(st))
	if err := srv.Listen(); err != nil {
		t.Fatalf("Listen failed: %v", err)
	}

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.Serve()
	}()
	defer func() {
		if err := srv.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}
		if err := <-serveErr; err != nil {
			t.Fatalf("Serve returned error: %v", err)
		}
	}()

	var wg sync.WaitGroup
	for clientID := 0; clientID < 6; clientID++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			conn, err := net.Dial("tcp", srv.Addr())
			if err != nil {
				t.Errorf("client %d dial failed: %v", id, err)
				return
			}
			defer conn.Close()

			r := bufio.NewReader(conn)
			w := bufio.NewWriter(conn)

			if v := sendRESP(t, r, w, "PING"); v.Str != "PONG" {
				t.Errorf("client %d expected PONG, got %+v", id, v)
			}

			key := fmt.Sprintf("client:%d", id)
			val := fmt.Sprintf("hello %d", id)
			if v := sendRESP(t, r, w, "SET", key, val); v.Str != "OK" {
				t.Errorf("client %d SET failed: %+v", id, v)
			}
			if v := sendRESP(t, r, w, "GET", key); v.Str != val {
				t.Errorf("client %d GET expected %q, got %+v", id, val, v)
			}
			if v := sendRESP(t, r, w, "QUIT"); v.Str != "OK" {
				t.Errorf("client %d QUIT failed: %+v", id, v)
			}
		}(clientID)
	}
	wg.Wait()
}

func TestTCPServerInlineCommand(t *testing.T) {
	st := store.New(store.Config{SweepInterval: time.Hour})
	defer st.Close()

	srv := NewTCPServer("127.0.0.1:0", NewRouter(st))
	if err := srv.Listen(); err != nil {
		t.Fatalf("Listen failed: %v", err)
	}
	go func() { _ = srv.Serve() }()
	defer func() { _ = srv.Close() }()

	conn, err := net.Dial("tcp", srv.Addr())
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer conn.Close()

	if _, err := conn.Write([]byte("SET inline:key \"mini redis\"\r\nGET inline:key\r\n")); err != nil {
		t.Fatalf("Write failed: %v", err)
	}

	r := bufio.NewReader(conn)
	v1, err := resp.ReadValue(r)
	if err != nil || v1.Str != "OK" {
		t.Fatalf("expected OK, got %+v err=%v", v1, err)
	}
	v2, err := resp.ReadValue(r)
	if err != nil || v2.Str != "mini redis" {
		t.Fatalf("expected 'mini redis', got %+v err=%v", v2, err)
	}
}

func TestRouterReadOnlyAndFlushDB(t *testing.T) {
	st := store.New(store.Config{SweepInterval: time.Hour})
	defer st.Close()
	_ = st.Set("k1", "v1", 0)

	router := NewRouter(st)
	router.SetReadOnly(true)

	if res := router.Execute([]string{"GET", "k1"}); res.Reply.Kind != resp.KindBulkString || res.Reply.Str != "v1" {
		t.Fatalf("expected GET allowed on read-only router, got %+v", res.Reply)
	}
	for _, cmd := range [][]string{{"SET", "k2", "v2"}, {"DEL", "k1"}, {"INCR", "n"}, {"FLUSHDB"}} {
		if res := router.Execute(cmd); res.Reply.Kind != resp.KindError || !strings.Contains(res.Reply.Str, "READONLY") {
			t.Fatalf("expected READONLY error for %v, got %+v", cmd, res.Reply)
		}
	}

	router.SetReadOnly(false)
	if res := router.Execute([]string{"FLUSHDB"}); res.Reply.Str != "OK" {
		t.Fatalf("expected FLUSHDB OK, got %+v", res.Reply)
	}
	if st.Stats().KeyCount != 0 {
		t.Fatalf("expected 0 keys after FLUSHDB")
	}
}
