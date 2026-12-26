package server

import (
	"fmt"
	"path"
	"strconv"
	"strings"
	"time"

	"mini-redis/internal/resp"
	"mini-redis/internal/store"
)

// WriteHook is invoked after a mutating command succeeds (used by Phase 3 AOF persistence).
type WriteHook func(args []string)

// CommandHook is invoked after each command finishes (used by Phase 4 observability metrics).
type CommandHook func(cmd string, duration time.Duration, isErr bool)

// Result holds the RESP reply and whether the server should close the client connection.
type Result struct {
	Reply     resp.Value
	CloseConn bool
}

type commandHandler func(args []string) Result

// Router validates and executes parsed commands against the underlying Store.
type Router struct {
	store     *store.Store
	readOnly  bool
	onWrite   WriteHook
	onCommand CommandHook
	handlers  map[string]commandHandler
}

// NewRouter creates a Command Router wired to s.
func NewRouter(s *store.Store) *Router {
	r := &Router{store: s}
	r.handlers = map[string]commandHandler{
		"PING":      r.handlePing,
		"QUIT":      r.handleQuit,
		"COMMAND":   r.handleCommand,
		"SET":       r.handleSet,
		"GET":       r.handleGet,
		"DEL":       r.handleDel,
		"EXISTS":    r.handleExists,
		"EXPIRE":    r.handleExpire,
		"PEXPIREAT": r.handlePExpireAt,
		"PERSIST":   r.handlePersist,
		"TTL":       r.handleTTL,
		"INCR":      r.handleIncr,
		"INCRBY":    r.handleIncrBy,
		"DBSIZE":    r.handleDBSize,
		"KEYS":      r.handleKeys,
		"INFO":      r.handleInfo,
		"FLUSHDB":   r.handleFlushDB,
	}
	return r
}

// SetReadOnly toggles read-only enforcement (used by read-replica nodes).
func (r *Router) SetReadOnly(readOnly bool) {
	r.readOnly = readOnly
}

// SetWriteHook registers a callback triggered on successful state mutations.
func (r *Router) SetWriteHook(fn WriteHook) {
	r.onWrite = fn
}

// SetCommandHook registers a callback triggered after every command execution.
func (r *Router) SetCommandHook(fn CommandHook) {
	r.onCommand = fn
}

// Execute dispatches a parsed command and returns the resulting RESP reply.
func (r *Router) Execute(args []string) Result {
	if len(args) == 0 {
		return Result{Reply: resp.Error("empty command")}
	}

	start := time.Now()
	cmd := strings.ToUpper(args[0])
	handler, ok := r.handlers[cmd]
	var res Result
	if !ok {
		res = Result{Reply: resp.Error(fmt.Sprintf("unknown command '%s'", args[0]))}
	} else if r.readOnly && isMutatingCommand(cmd) {
		res = Result{Reply: resp.Error("READONLY You can't write against a read only replica.")}
	} else {
		res = handler(args)
	}

	if r.onCommand != nil {
		r.onCommand(cmd, time.Since(start), res.Reply.Kind == resp.KindError)
	}
	return res
}

func (r *Router) emitWrite(args []string) {
	if r.onWrite != nil {
		r.onWrite(args)
	}
}

func isMutatingCommand(cmd string) bool {
	switch cmd {
	case "SET", "DEL", "EXPIRE", "PEXPIREAT", "PERSIST", "INCR", "INCRBY", "FLUSHDB":
		return true
	default:
		return false
	}
}

func wrongArgs(cmd string) Result {
	return Result{Reply: resp.Error(fmt.Sprintf("wrong number of arguments for '%s' command", strings.ToLower(cmd)))}
}

func (r *Router) handlePing(args []string) Result {
	switch len(args) {
	case 1:
		return Result{Reply: resp.SimpleString("PONG")}
	case 2:
		return Result{Reply: resp.BulkString(args[1])}
	default:
		return wrongArgs("ping")
	}
}

func (r *Router) handleQuit(_ []string) Result {
	return Result{Reply: resp.SimpleString("OK"), CloseConn: true}
}

func (r *Router) handleCommand(_ []string) Result {
	return Result{Reply: resp.Value{Kind: resp.KindArray, Array: []resp.Value{}}}
}

func (r *Router) handleSet(args []string) Result {
	if len(args) != 3 && len(args) != 5 {
		return wrongArgs("set")
	}

	if len(args) == 3 {
		if err := r.store.Set(args[1], args[2], 0); err != nil {
			return Result{Reply: resp.Error(err.Error())}
		}
		r.emitWrite(args)
		return Result{Reply: resp.SimpleString("OK")}
	}

	option := strings.ToUpper(args[3])
	val, err := strconv.ParseInt(args[4], 10, 64)
	if err != nil {
		return Result{Reply: resp.Error("invalid expire time in 'set' command")}
	}

	var expiresAt time.Time
	switch option {
	case "EX":
		if val <= 0 {
			return Result{Reply: resp.Error("invalid expire time in 'set' command")}
		}
		expiresAt = time.Now().Add(time.Duration(val) * time.Second)
	case "PXAT":
		if val <= 0 {
			return Result{Reply: resp.Error("invalid expire time in 'set' command")}
		}
		expiresAt = time.UnixMilli(val)
	default:
		return Result{Reply: resp.Error("syntax error")}
	}

	r.store.SetAt(args[1], args[2], expiresAt)
	r.emitWrite([]string{"SET", args[1], args[2], "PXAT", strconv.FormatInt(expiresAt.UnixMilli(), 10)})
	return Result{Reply: resp.SimpleString("OK")}
}

func (r *Router) handleGet(args []string) Result {
	if len(args) != 2 {
		return wrongArgs("get")
	}
	val, ok := r.store.Get(args[1])
	if !ok {
		return Result{Reply: resp.NullBulk()}
	}
	return Result{Reply: resp.BulkString(val)}
}

func (r *Router) handleDel(args []string) Result {
	if len(args) < 2 {
		return wrongArgs("del")
	}
	deleted := r.store.Del(args[1:]...)
	if deleted > 0 {
		r.emitWrite(args)
	}
	return Result{Reply: resp.Integer(int64(deleted))}
}

func (r *Router) handleExists(args []string) Result {
	if len(args) < 2 {
		return wrongArgs("exists")
	}
	return Result{Reply: resp.Integer(int64(r.store.Exists(args[1:]...)))}
}

func (r *Router) handleExpire(args []string) Result {
	if len(args) != 3 {
		return wrongArgs("expire")
	}
	sec, err := strconv.ParseInt(args[2], 10, 64)
	if err != nil {
		return Result{Reply: resp.Error("value is not an integer or out of range")}
	}
	if sec <= 0 {
		return Result{Reply: resp.Error(store.ErrInvalidTTL.Error())}
	}
	expiresAt := time.Now().Add(time.Duration(sec) * time.Second)
	if r.store.ExpireAt(args[1], expiresAt) {
		r.emitWrite([]string{"PEXPIREAT", args[1], strconv.FormatInt(expiresAt.UnixMilli(), 10)})
		return Result{Reply: resp.Integer(1)}
	}
	return Result{Reply: resp.Integer(0)}
}

func (r *Router) handlePExpireAt(args []string) Result {
	if len(args) != 3 {
		return wrongArgs("pexpireat")
	}
	ms, err := strconv.ParseInt(args[2], 10, 64)
	if err != nil {
		return Result{Reply: resp.Error("value is not an integer or out of range")}
	}
	if r.store.ExpireAt(args[1], time.UnixMilli(ms)) {
		r.emitWrite(args)
		return Result{Reply: resp.Integer(1)}
	}
	return Result{Reply: resp.Integer(0)}
}

func (r *Router) handlePersist(args []string) Result {
	if len(args) != 2 {
		return wrongArgs("persist")
	}
	if r.store.Persist(args[1]) {
		r.emitWrite(args)
		return Result{Reply: resp.Integer(1)}
	}
	return Result{Reply: resp.Integer(0)}
}

func (r *Router) handleTTL(args []string) Result {
	if len(args) != 2 {
		return wrongArgs("ttl")
	}
	return Result{Reply: resp.Integer(r.store.TTL(args[1]))}
}

func (r *Router) handleIncr(args []string) Result {
	if len(args) != 2 {
		return wrongArgs("incr")
	}
	return r.incrBy(args, 1)
}

func (r *Router) handleIncrBy(args []string) Result {
	if len(args) != 3 {
		return wrongArgs("incrby")
	}
	delta, err := strconv.ParseInt(args[2], 10, 64)
	if err != nil {
		return Result{Reply: resp.Error("value is not an integer or out of range")}
	}
	return r.incrBy(args, delta)
}

func (r *Router) incrBy(args []string, delta int64) Result {
	next, err := r.store.IncrBy(args[1], delta)
	if err != nil {
		return Result{Reply: resp.Error(err.Error())}
	}
	r.emitWrite(args)
	return Result{Reply: resp.Integer(next)}
}

func (r *Router) handleDBSize(args []string) Result {
	if len(args) != 1 {
		return wrongArgs("dbsize")
	}
	return Result{Reply: resp.Integer(int64(r.store.Stats().KeyCount))}
}

func (r *Router) handleKeys(args []string) Result {
	if len(args) > 2 {
		return wrongArgs("keys")
	}
	pattern := "*"
	if len(args) == 2 {
		pattern = args[1]
	}

	entries := r.store.Keys()
	matched := make([]string, 0, len(entries))
	for _, entry := range entries {
		ok, err := path.Match(pattern, entry.Key)
		if err != nil {
			return Result{Reply: resp.Error("invalid key pattern")}
		}
		if ok {
			matched = append(matched, entry.Key)
		}
	}
	return Result{Reply: resp.StringArray(matched)}
}

func (r *Router) handleInfo(args []string) Result {
	if len(args) != 1 {
		return wrongArgs("info")
	}
	st := r.store.Stats()
	info := fmt.Sprintf(
		"# Store\r\nkey_count:%d\r\nmax_keys:%d\r\nhits:%d\r\nmisses:%d\r\nwrites:%d\r\ndeletes:%d\r\nevictions:%d\r\nexpirations:%d\r\n",
		st.KeyCount, st.MaxKeys, st.Hits, st.Misses, st.Writes, st.Deletes, st.Evictions, st.Expirations,
	)
	return Result{Reply: resp.BulkString(info)}
}

func (r *Router) handleFlushDB(args []string) Result {
	if len(args) != 1 {
		return wrongArgs("flushdb")
	}
	r.store.Flush()
	r.emitWrite(args)
	return Result{Reply: resp.SimpleString("OK")}
}
