package replication

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"mini-redis/internal/resp"
	"mini-redis/internal/server"
	"mini-redis/internal/store"
)

const (
	maxBacklogEntries  = 4096
	subChannelCapacity = 1024
	heartbeatInterval  = 3 * time.Second
)

type backlogEntry struct {
	offset uint64
	args   []string
}

type subscriber struct {
	ch       chan backlogEntry
	overflow bool
}

// Broadcaster runs on the Primary node, buffering recent mutations and streaming them
// over TCP to connected read replicas via PSYNC full/partial resynchronization.
type Broadcaster struct {
	mu         sync.Mutex
	store      *store.Store
	offset     uint64
	baseOffset uint64
	backlog    []backlogEntry
	subs       map[*subscriber]struct{}
}

// NewBroadcaster initializes a replication broadcaster backed by primaryStore.
func NewBroadcaster(primaryStore *store.Store) *Broadcaster {
	return &Broadcaster{
		store:   primaryStore,
		backlog: make([]backlogEntry, 0, 256),
		subs:    make(map[*subscriber]struct{}),
	}
}

// Offset returns the primary's current monotonic mutation sequence offset.
func (b *Broadcaster) Offset() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.offset
}

// ConnectedReplicas returns the number of actively streaming replica connections.
func (b *Broadcaster) ConnectedReplicas() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.subs)
}

// OnWrite records a committed mutation from Primary's Router and fans it out to replicas.
func (b *Broadcaster) OnWrite(args []string) {
	if len(args) == 0 {
		return
	}
	copied := append([]string(nil), args...)

	b.mu.Lock()
	defer b.mu.Unlock()

	b.offset++
	entry := backlogEntry{offset: b.offset, args: copied}
	b.backlog = append(b.backlog, entry)
	if len(b.backlog) > maxBacklogEntries {
		drop := len(b.backlog) - maxBacklogEntries
		b.backlog = b.backlog[drop:]
		b.baseOffset = b.backlog[0].offset - 1
	}

	for sub := range b.subs {
		if sub.overflow {
			continue
		}
		select {
		case sub.ch <- entry:
		default:
			// Slow or stalled replica will reconnect and catch up via PSYNC.
			sub.overflow = true
		}
	}
}

// ServeReplica handles a TCP PSYNC <offset> handshake and streams live mutations until disconnect.
func (b *Broadcaster) ServeReplica(conn net.Conn, reader *bufio.Reader, writer *bufio.Writer, args []string) {
	var requestedOffset uint64
	if len(args) >= 2 {
		if parsed, err := strconv.ParseUint(args[1], 10, 64); err == nil {
			requestedOffset = parsed
		}
	}

	connClosed := make(chan struct{})
	go func() {
		defer close(connClosed)
		buf := make([]byte, 1)
		for {
			if _, err := reader.Read(buf); err != nil {
				return
			}
		}
	}()

	sub := &subscriber{ch: make(chan backlogEntry, subChannelCapacity)}

	b.mu.Lock()
	var (
		fullSync   bool
		snapOffset uint64
		snapKeys   []store.KeyInfo
		missed     []backlogEntry
	)

	if requestedOffset > 0 && requestedOffset >= b.baseOffset && requestedOffset <= b.offset {
		for _, entry := range b.backlog {
			if entry.offset > requestedOffset {
				missed = append(missed, entry)
			}
		}
		snapOffset = b.offset
	} else {
		fullSync = true
		snapOffset = b.offset
		snapKeys = b.store.Keys()
	}
	b.subs[sub] = struct{}{}
	b.mu.Unlock()

	defer func() {
		b.mu.Lock()
		delete(b.subs, sub)
		b.mu.Unlock()
	}()

	var lastSent uint64
	if fullSync {
		if err := resp.SimpleString(fmt.Sprintf("FULLRESYNC %d", snapOffset)).WriteTo(writer); err != nil {
			return
		}
		if err := resp.StringArray([]string{"FLUSHDB"}).WriteTo(writer); err != nil {
			return
		}
		for _, k := range snapKeys {
			cmd := []string{"SET", k.Key, k.Value}
			if k.ExpiresAtUnixMs > 0 {
				cmd = append(cmd, "PXAT", strconv.FormatInt(k.ExpiresAtUnixMs, 10))
			}
			if err := resp.StringArray(cmd).WriteTo(writer); err != nil {
				return
			}
		}
		if err := resp.StringArray([]string{"PING", "SNAPSHOT_END"}).WriteTo(writer); err != nil {
			return
		}
		if err := writer.Flush(); err != nil {
			return
		}
		lastSent = snapOffset
	} else {
		if err := resp.SimpleString(fmt.Sprintf("CONTINUE %d", snapOffset)).WriteTo(writer); err != nil {
			return
		}
		for _, entry := range missed {
			if err := resp.StringArray(entry.args).WriteTo(writer); err != nil {
				return
			}
			lastSent = entry.offset
		}
		if err := writer.Flush(); err != nil {
			return
		}
		if len(missed) == 0 {
			lastSent = requestedOffset
		}
	}

	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-connClosed:
			return
		case entry := <-sub.ch:
			if entry.offset <= lastSent {
				continue
			}
			if err := resp.StringArray(entry.args).WriteTo(writer); err != nil {
				return
			}
			// Drain already queued entries in batch before flushing socket for higher throughput.
			drained := true
			for drained {
				select {
				case nextEntry := <-sub.ch:
					if nextEntry.offset > lastSent {
						if err := resp.StringArray(nextEntry.args).WriteTo(writer); err != nil {
							return
						}
						lastSent = nextEntry.offset
					}
				default:
					drained = false
				}
			}
			lastSent = max(lastSent, entry.offset)
			if err := writer.Flush(); err != nil {
				return
			}
		case <-ticker.C:
			b.mu.Lock()
			overflowed := sub.overflow
			b.mu.Unlock()
			if overflowed {
				return
			}
			if err := resp.StringArray([]string{"PING"}).WriteTo(writer); err != nil {
				return
			}
			if err := writer.Flush(); err != nil {
				return
			}
		}
	}
}

// Status reports the live state of a Follower replica node.
type Status struct {
	State           string `json:"state"`
	PrimaryAddr     string `json:"primary_addr"`
	ReplicaAddr     string `json:"replica_addr"`
	Offset          uint64 `json:"offset"`
	CommandsApplied uint64 `json:"commands_applied"`
	ResyncCount     uint64 `json:"resync_count"`
	KeyCount        int    `json:"key_count"`
	LastSyncAgeMs   int64  `json:"last_sync_age_ms"`
	LastError       string `json:"last_error,omitempty"`
}

// Follower maintains a TCP PSYNC replication stream from a Primary node and applies
// incoming mutations to its own independent Store.
type Follower struct {
	primaryAddr string
	replicaAddr string
	store       *store.Store
	applyRouter *server.Router

	mu              sync.Mutex
	paused          bool
	state           string
	offset          uint64
	commandsApplied uint64
	resyncCount     uint64
	lastSyncAt      time.Time
	lastError       string
	activeConn      net.Conn

	wakeCh    chan struct{}
	stopCh    chan struct{}
	doneCh    chan struct{}
	closeOnce sync.Once
}

// NewFollower creates a Follower that syncs from primaryAddr into replicaStore.
func NewFollower(primaryAddr, replicaAddr string, replicaStore *store.Store) *Follower {
	return &Follower{
		primaryAddr: primaryAddr,
		replicaAddr: replicaAddr,
		store:       replicaStore,
		applyRouter: server.NewRouter(replicaStore),
		state:       "CONNECTING",
		wakeCh:      make(chan struct{}, 1),
		stopCh:      make(chan struct{}),
		doneCh:      make(chan struct{}),
	}
}

// Start begins the background replication loop.
func (f *Follower) Start() {
	go f.runLoop()
}

// Close stops replication and closes any open TCP connection to the primary.
func (f *Follower) Close() {
	f.closeOnce.Do(func() {
		close(f.stopCh)
		f.closeActiveConn()
		<-f.doneCh
	})
}

// Pause disconnects from the primary and holds replication until Resume is called.
func (f *Follower) Pause() {
	f.mu.Lock()
	f.paused = true
	f.state = "PAUSED"
	f.mu.Unlock()
	f.closeActiveConn()
}

// Resume restarts TCP PSYNC replication from the last known offset.
func (f *Follower) Resume() {
	f.mu.Lock()
	f.paused = false
	f.state = "CONNECTING"
	f.lastError = ""
	f.mu.Unlock()
	select {
	case f.wakeCh <- struct{}{}:
	default:
	}
}

// Status returns a thread-safe snapshot of replication state and counters.
func (f *Follower) Status() Status {
	keyCount := f.store.Stats().KeyCount

	f.mu.Lock()
	defer f.mu.Unlock()

	ageMs := int64(-1)
	if !f.lastSyncAt.IsZero() {
		ageMs = time.Since(f.lastSyncAt).Milliseconds()
	}
	return Status{
		State:           f.state,
		PrimaryAddr:     f.primaryAddr,
		ReplicaAddr:     f.replicaAddr,
		Offset:          f.offset,
		CommandsApplied: f.commandsApplied,
		ResyncCount:     f.resyncCount,
		KeyCount:        keyCount,
		LastSyncAgeMs:   ageMs,
		LastError:       f.lastError,
	}
}

func (f *Follower) runLoop() {
	defer close(f.doneCh)

	for {
		select {
		case <-f.stopCh:
			return
		default:
		}

		f.mu.Lock()
		paused := f.paused
		offset := f.offset
		f.mu.Unlock()

		if paused {
			select {
			case <-f.stopCh:
				return
			case <-f.wakeCh:
				continue
			}
		}

		if err := f.syncOnce(offset); err != nil {
			f.mu.Lock()
			if !f.paused {
				f.state = "DISCONNECTED"
				f.lastError = err.Error()
			}
			f.mu.Unlock()

			select {
			case <-f.stopCh:
				return
			case <-f.wakeCh:
			case <-time.After(400 * time.Millisecond):
			}
		}
	}
}

func (f *Follower) syncOnce(requestedOffset uint64) error {
	dialer := net.Dialer{Timeout: 3 * time.Second}
	conn, err := dialer.Dial("tcp", f.primaryAddr)
	if err != nil {
		return err
	}

	f.mu.Lock()
	if f.paused {
		f.mu.Unlock()
		_ = conn.Close()
		return nil
	}
	f.activeConn = conn
	f.mu.Unlock()

	defer func() {
		f.mu.Lock()
		if f.activeConn == conn {
			f.activeConn = nil
		}
		f.mu.Unlock()
		_ = conn.Close()
	}()

	reader := bufio.NewReader(conn)
	writer := bufio.NewWriter(conn)

	if err := resp.StringArray([]string{"PSYNC", strconv.FormatUint(requestedOffset, 10)}).WriteTo(writer); err != nil {
		return err
	}
	if err := writer.Flush(); err != nil {
		return err
	}

	header, err := resp.ReadValue(reader)
	if err != nil {
		return err
	}
	if header.Kind != resp.KindSimpleString {
		return fmt.Errorf("unexpected PSYNC reply: %+v", header)
	}

	parts := strings.Fields(header.Str)
	if len(parts) < 2 {
		return fmt.Errorf("malformed PSYNC header: %q", header.Str)
	}

	isFullSync := parts[0] == "FULLRESYNC"
	snapOffset, err := strconv.ParseUint(parts[1], 10, 64)
	if err != nil {
		return fmt.Errorf("invalid PSYNC offset %q: %w", parts[1], err)
	}

	f.mu.Lock()
	if isFullSync {
		f.resyncCount++
		f.offset = snapOffset
	} else if f.offset == 0 {
		f.offset = requestedOffset
	}
	f.state = "ONLINE"
	f.lastSyncAt = time.Now()
	f.lastError = ""
	f.mu.Unlock()

	inSnapshot := isFullSync
	for {
		_ = conn.SetReadDeadline(time.Now().Add(15 * time.Second))
		args, err := resp.ReadCommand(reader)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
				return err
			}
			return err
		}
		if len(args) == 0 {
			continue
		}

		cmd := strings.ToUpper(args[0])
		if cmd == "PING" {
			if len(args) >= 2 && args[1] == "SNAPSHOT_END" {
				inSnapshot = false
			}
			f.mu.Lock()
			f.lastSyncAt = time.Now()
			f.mu.Unlock()
			continue
		}

		res := f.applyRouter.Execute(args)
		if res.Reply.Kind == resp.KindError {
			return fmt.Errorf("replication apply %v failed: %s", args, res.Reply.Str)
		}

		f.mu.Lock()
		if !inSnapshot {
			f.offset++
		}
		f.commandsApplied++
		f.lastSyncAt = time.Now()
		f.mu.Unlock()
	}
}

func (f *Follower) closeActiveConn() {
	f.mu.Lock()
	conn := f.activeConn
	f.activeConn = nil
	f.mu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
}
