package server

import (
	"bufio"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"

	"mini-redis/internal/resp"
)

// StreamHandler takes ownership of an accepted TCP connection for streaming commands (such as PSYNC).
type StreamHandler func(conn net.Conn, reader *bufio.Reader, writer *bufio.Writer, args []string)

// TCPServer accepts concurrent TCP client connections and dispatches commands via Router.
type TCPServer struct {
	addr   string
	router *Router

	mu             sync.Mutex
	ln             net.Listener
	conns          map[net.Conn]struct{}
	streamHandlers map[string]StreamHandler
	wg             sync.WaitGroup
	closed         atomic.Bool
}

// NewTCPServer configures a TCP server bound to addr using router.
func NewTCPServer(addr string, router *Router) *TCPServer {
	return &TCPServer{
		addr:           addr,
		router:         router,
		conns:          make(map[net.Conn]struct{}),
		streamHandlers: make(map[string]StreamHandler),
	}
}

// SetStreamHandler registers a long-lived streaming command handler (for example PSYNC).
func (s *TCPServer) SetStreamHandler(cmd string, fn StreamHandler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.streamHandlers[strings.ToUpper(cmd)] = fn
}

// Listen binds the TCP socket so Addr() is ready before Serve() begins accepting clients.
func (s *TCPServer) Listen() error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.ln = ln
	s.mu.Unlock()
	return nil
}

// Serve runs the blocking accept loop until Close is called.
func (s *TCPServer) Serve() error {
	s.mu.Lock()
	ln := s.ln
	s.mu.Unlock()
	if ln == nil {
		return errors.New("server not listening")
	}

	for {
		conn, err := ln.Accept()
		if err != nil {
			if s.closed.Load() || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}

		s.trackConn(conn, true)
		s.wg.Add(1)
		go s.handleConn(conn)
	}
}

// ListenAndServe binds the socket and starts accepting client connections.
func (s *TCPServer) ListenAndServe() error {
	if err := s.Listen(); err != nil {
		return err
	}
	return s.Serve()
}

// Addr returns the bound listener address (useful when binding to :0 in tests).
func (s *TCPServer) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln == nil {
		return s.addr
	}
	return s.ln.Addr().String()
}

// Close stops accepting new clients, closes active sockets, and waits for handlers to finish.
func (s *TCPServer) Close() error {
	if !s.closed.CompareAndSwap(false, true) {
		return nil
	}

	s.mu.Lock()
	ln := s.ln
	active := make([]net.Conn, 0, len(s.conns))
	for conn := range s.conns {
		active = append(active, conn)
	}
	s.mu.Unlock()

	var closeErr error
	if ln != nil {
		closeErr = ln.Close()
	}
	for _, conn := range active {
		_ = conn.Close()
	}
	s.wg.Wait()
	return closeErr
}

func (s *TCPServer) trackConn(conn net.Conn, add bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if add {
		s.conns[conn] = struct{}{}
	} else {
		delete(s.conns, conn)
	}
}

func (s *TCPServer) handleConn(conn net.Conn) {
	defer func() {
		s.trackConn(conn, false)
		_ = conn.Close()
		s.wg.Done()
	}()

	reader := bufio.NewReader(conn)
	writer := bufio.NewWriter(conn)

	for {
		args, err := resp.ReadCommand(reader)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) || s.closed.Load() {
				return
			}
			_ = resp.Error(err.Error()).WriteTo(writer)
			_ = writer.Flush()
			return
		}

		if len(args) > 0 {
			s.mu.Lock()
			streamFn := s.streamHandlers[strings.ToUpper(args[0])]
			s.mu.Unlock()
			if streamFn != nil {
				streamFn(conn, reader, writer, args)
				return
			}
		}

		res := s.router.Execute(args)
		if err := res.Reply.WriteTo(writer); err != nil {
			return
		}
		if err := writer.Flush(); err != nil {
			return
		}
		if res.CloseConn {
			return
		}
	}
}
