package aof

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"mini-redis/internal/resp"
	"mini-redis/internal/store"
)

// ErrClosed is returned when Append or Compact is called after Close.
var ErrClosed = errors.New("aof log is closed")

// SyncPolicy controls how aggressively AOF writes are flushed to physical disk.
type SyncPolicy int

const (
	SyncEverySec SyncPolicy = iota
	SyncAlways
	SyncNo
)

// ParseSyncPolicy converts a CLI/config string ("always", "everysec", "no") into SyncPolicy.
func ParseSyncPolicy(s string) (SyncPolicy, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "everysec":
		return SyncEverySec, nil
	case "always":
		return SyncAlways, nil
	case "no":
		return SyncNo, nil
	default:
		return SyncEverySec, fmt.Errorf("unknown AOF sync policy %q (expected always, everysec, or no)", s)
	}
}

// Logger persists mutating commands in RESP2 format and replays them for crash recovery.
type Logger struct {
	mu         sync.Mutex
	path       string
	policy     SyncPolicy
	file       *os.File
	writer     *bufio.Writer
	closed     bool
	stopCh     chan struct{}
	doneCh     chan struct{}
	closeOnce  sync.Once
}

// Open opens or creates an AOF file at path using the specified disk sync policy.
func Open(path string, policy SyncPolicy) (*Logger, error) {
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
	}

	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}

	l := &Logger{
		path:   path,
		policy: policy,
		file:   f,
		writer: bufio.NewWriter(f),
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}

	if policy == SyncEverySec {
		go l.syncLoop()
	} else {
		close(l.doneCh)
	}
	return l, nil
}

// Load replays all persisted RESP commands from the beginning of the AOF file.
func (l *Logger) Load(replay func(args []string) error) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		return 0, ErrClosed
	}
	if _, err := l.file.Seek(0, io.SeekStart); err != nil {
		return 0, err
	}

	reader := bufio.NewReader(l.file)
	count := 0
	for {
		args, err := resp.ReadCommand(reader)
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return count, err
		}
		if err := replay(args); err != nil {
			return count, err
		}
		count++
	}

	if _, err := l.file.Seek(0, io.SeekEnd); err != nil {
		return count, err
	}
	return count, nil
}

// Append writes a single mutating command to the AOF buffer and flushes to disk.
func (l *Logger) Append(args []string) error {
	if len(args) == 0 {
		return nil
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		return ErrClosed
	}
	if err := resp.StringArray(args).WriteTo(l.writer); err != nil {
		return err
	}
	if err := l.writer.Flush(); err != nil {
		return err
	}
	if l.policy == SyncAlways {
		return l.file.Sync()
	}
	return nil
}

// Compact rewrites the AOF file with only live keys to reclaim disk space from overwrites/deletes.
func (l *Logger) Compact(keys []store.KeyInfo) error {
	tmpPath := l.path + ".tmp"
	tmpFile, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}

	tmpWriter := bufio.NewWriter(tmpFile)
	for _, k := range keys {
		cmd := []string{"SET", k.Key, k.Value}
		if k.ExpiresAtUnixMs > 0 {
			cmd = append(cmd, "PXAT", strconv.FormatInt(k.ExpiresAtUnixMs, 10))
		}
		if err := resp.StringArray(cmd).WriteTo(tmpWriter); err != nil {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
			return err
		}
	}
	if err := tmpWriter.Flush(); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		_ = os.Remove(tmpPath)
		return ErrClosed
	}

	_ = l.writer.Flush()
	if err := l.file.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, l.path); err != nil {
		// Reopen the existing AOF file so the logger remains usable even if rename failed.
		l.file, _ = os.OpenFile(l.path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
		l.writer = bufio.NewWriter(l.file)
		return err
	}

	reopened, err := os.OpenFile(l.path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	l.file = reopened
	l.writer = bufio.NewWriter(reopened)
	return nil
}

// Close flushes pending buffered writes, fsyncs to disk, and closes the underlying file.
func (l *Logger) Close() error {
	var closeErr error
	l.closeOnce.Do(func() {
		close(l.stopCh)
		<-l.doneCh

		l.mu.Lock()
		defer l.mu.Unlock()

		l.closed = true
		if err := l.writer.Flush(); err != nil {
			closeErr = err
		}
		if err := l.file.Sync(); err != nil && closeErr == nil {
			closeErr = err
		}
		if err := l.file.Close(); err != nil && closeErr == nil {
			closeErr = err
		}
	})
	return closeErr
}

func (l *Logger) syncLoop() {
	defer close(l.doneCh)
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-l.stopCh:
			return
		case <-ticker.C:
			l.mu.Lock()
			if !l.closed {
				_ = l.writer.Flush()
				_ = l.file.Sync()
			}
			l.mu.Unlock()
		}
	}
}
