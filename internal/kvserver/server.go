// Package kvserver serves a key-value store over TCP with a subset of RESP.
package kvserver

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/kefyusuf/emanet/internal/kv"
	"github.com/kefyusuf/emanet/internal/resp"
)

const (
	// maxArgs is higher than any command needs, so that a command with too many
	// arguments gets a normal error instead of a closed connection.
	maxArgs = 16

	// maxCommandSize leaves room for a key or value that is slightly too large,
	// for the same reason.
	maxCommandSize = kv.MaxKeySize + kv.MaxValueSize + 4<<10

	// refuseTimeout limits how long a refused connection can delay the next one.
	refuseTimeout = 100 * time.Millisecond

	maxAcceptDelay = time.Second
)

// Store is the part of *kv.Store that a Server uses.
type Store interface {
	Get(key string) (string, bool)
	Set(key, value string) error
	Delete(key string) (bool, error)
}

// Config holds the limits of a Server. A zero field uses its default.
type Config struct {
	// MaxConns is the largest number of open connections. The default is 128.
	MaxConns int

	// IdleTimeout is how long a connection can wait before it starts a command.
	// The default is 5 minutes.
	IdleTimeout time.Duration

	// CommandTimeout is how long a command can take to arrive after its first
	// byte. The default is 10 seconds.
	CommandTimeout time.Duration

	// WriteTimeout is how long a client can block one write of replies. The
	// default is 10 seconds.
	WriteTimeout time.Duration

	// Logger defaults to slog.Default. Keys and values are never logged.
	Logger *slog.Logger
}

// Server serves a Store. Its methods are safe for concurrent use.
type Server struct {
	store Store
	cfg   Config

	mu       sync.Mutex
	ln       net.Listener
	conns    map[*conn]struct{}
	closing  bool
	handlers sync.WaitGroup // Added to only while mu is held and closing is false.

	logStoreFailure sync.Once
}

// New returns a Server for store. The caller must close store after Shutdown.
func New(store Store, cfg Config) *Server {
	if cfg.MaxConns == 0 {
		cfg.MaxConns = 128
	}
	if cfg.IdleTimeout == 0 {
		cfg.IdleTimeout = 5 * time.Minute
	}
	if cfg.CommandTimeout == 0 {
		cfg.CommandTimeout = 10 * time.Second
	}
	if cfg.WriteTimeout == 0 {
		cfg.WriteTimeout = 10 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Server{store: store, cfg: cfg, conns: make(map[*conn]struct{})}
}

// Serve accepts connections on ln until Shutdown, and then returns nil. It
// closes ln. Call Serve only once.
func (s *Server) Serve(ln net.Listener) error {
	defer ln.Close()
	s.mu.Lock()
	s.ln = ln
	closing := s.closing
	s.mu.Unlock()
	if closing {
		return nil
	}

	var delay time.Duration
	for {
		nc, err := ln.Accept()
		if err == nil {
			delay = 0
			s.start(nc)
			continue
		}
		if s.isClosing() {
			return nil
		}
		if errors.Is(err, net.ErrClosed) {
			return err
		}
		// Other errors can pass, such as running out of file descriptors. Wait
		// a little so that this loop does not use a whole CPU.
		delay = min(max(2*delay, 5*time.Millisecond), maxAcceptDelay)
		s.cfg.Logger.Error("accept failed", "error", err, "retry_in", delay)
		time.Sleep(delay)
	}
}

// start handles nc in a new goroutine, or refuses it.
func (s *Server) start(nc net.Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		nc.Close()
		return
	}
	if len(s.conns) >= s.cfg.MaxConns {
		nc.SetWriteDeadline(time.Now().Add(refuseTimeout))
		w := resp.NewWriter(nc)
		w.Error("ERR too many connections")
		w.Flush()
		nc.Close()
		return
	}
	c := &conn{Conn: nc, writeTimeout: s.cfg.WriteTimeout}
	c.w = resp.NewWriter(writerFunc(c.write))
	s.conns[c] = struct{}{}
	s.handlers.Go(func() {
		s.handle(c)
		c.Close()
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
	})
}

// handle runs the commands of one connection until it ends or fails.
func (s *Server) handle(c *conn) {
	r := resp.NewReader(c, maxArgs, maxCommandSize)
	for {
		if !s.setReadTimeout(c, s.cfg.IdleTimeout) {
			break
		}
		if err := r.Wait(); err != nil {
			return
		}
		// One deadline covers the whole command. A new one for each read would
		// let a client stay connected by sending one byte at a time.
		if !s.setReadTimeout(c, s.cfg.CommandTimeout) {
			break
		}
		args, err := r.ReadCommand()
		if pe, ok := errors.AsType[resp.ProtocolError](err); ok {
			c.w.Error("ERR Protocol error: " + pe.Error())
			break
		}
		if err != nil {
			return
		}
		s.execute(c.w, args)
	}
	c.w.Flush()
}

// setReadTimeout limits the next reads from c. It returns false if the server is
// shutting down. The lock keeps it from replacing the deadline that Shutdown
// sets to interrupt reads.
func (s *Server) setReadTimeout(c *conn, d time.Duration) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return false
	}
	c.SetReadDeadline(time.Now().Add(d))
	return true
}

func (s *Server) isClosing() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closing
}

// Shutdown stops accepting connections and commands, waits for running commands
// to finish and send their replies, and closes all connections. If ctx ends
// first, it closes the connections at once and returns the error of ctx; a
// command may then still be running.
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	s.closing = true
	if s.ln != nil {
		s.ln.Close()
	}
	for c := range s.conns {
		c.SetReadDeadline(time.Now()) // Interrupts a read that is waiting.
	}
	s.mu.Unlock()

	done := make(chan struct{})
	go func() {
		s.handlers.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for c := range s.conns {
		c.Close()
	}
	return ctx.Err()
}

// conn is a client connection. Reading from it first sends the buffered
// replies, because the client may wait for them before it sends more.
type conn struct {
	net.Conn
	w            *resp.Writer
	writeTimeout time.Duration
}

func (c *conn) Read(p []byte) (int, error) {
	if err := c.w.Flush(); err != nil {
		return 0, err
	}
	return c.Conn.Read(p)
}

func (c *conn) write(p []byte) (int, error) {
	c.SetWriteDeadline(time.Now().Add(c.writeTimeout))
	return c.Conn.Write(p)
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }
