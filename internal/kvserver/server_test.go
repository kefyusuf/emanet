package kvserver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kefyusuf/emanet/internal/kv"
	"github.com/kefyusuf/emanet/internal/wal"
)

// testTimeout only limits how long a failing test hangs.
const testTimeout = 10 * time.Second

// fakeStore keeps values in memory. Tests can make writes fail or block.
type fakeStore struct {
	mu   sync.Mutex
	data map[string]string
	err  error

	started chan struct{} // If set, Set signals it and then waits for release.
	release chan struct{}
}

func (s *fakeStore) Get(key string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.data[key]
	return v, ok
}

func (s *fakeStore) Set(key, value string) error {
	if s.started != nil {
		s.started <- struct{}{}
		<-s.release
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	if s.data == nil {
		s.data = make(map[string]string)
	}
	s.data[key] = value
	return nil
}

func (s *fakeStore) Delete(key string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return false, s.err
	}
	_, ok := s.data[key]
	delete(s.data, key)
	return ok, nil
}

type testServer struct {
	*Server
	addr   string
	served chan error
}

func start(t *testing.T, store Store, cfg Config) *testServer {
	t.Helper()
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &testServer{Server: New(store, cfg), addr: ln.Addr().String(), served: make(chan error, 1)}
	go func() { s.served <- s.Serve(ln) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
		defer cancel()
		if err := s.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	return s
}

func (s *testServer) dial(t *testing.T) net.Conn {
	t.Helper()
	c, err := net.Dial("tcp", s.addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	c.SetDeadline(time.Now().Add(testTimeout))
	return c
}

func (s *testServer) openConns() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}

func command(args ...string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
	}
	return b.String()
}

func send(t *testing.T, c net.Conn, s string) {
	t.Helper()
	if _, err := io.WriteString(c, s); err != nil {
		t.Fatal(err)
	}
}

func expect(t *testing.T, c net.Conn, want string) {
	t.Helper()
	got := make([]byte, len(want))
	n, err := io.ReadFull(c, got)
	if string(got[:n]) != want {
		t.Fatalf("got reply %q (%v), want %q", got[:n], err, want)
	}
}

// expectClosed checks that the server closes c without sending anything else.
func expectClosed(t *testing.T, c net.Conn) {
	t.Helper()
	got, err := io.ReadAll(c)
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		t.Fatal("the server did not close the connection")
	}
	if len(got) != 0 {
		t.Fatalf("got %q before the connection closed, want nothing", got)
	}
}

func TestCommands(t *testing.T) {
	store, err := kv.Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() }) // Runs after the server has stopped.
	c := start(t, store, Config{}).dial(t)

	largeKey, largeValue := strings.Repeat("k", kv.MaxKeySize), strings.Repeat("v", kv.MaxValueSize)
	for _, tt := range []struct {
		args []string
		want string
	}{
		{[]string{"PING"}, "+PONG\r\n"},
		{[]string{"ping", "a\r\nb"}, "$4\r\na\r\nb\r\n"},
		{[]string{"GET", "k"}, "$-1\r\n"},
		{[]string{"SET", "k", "v\r\n"}, "+OK\r\n"},
		{[]string{"gEt", "k"}, "$3\r\nv\r\n\r\n"},
		{[]string{"SET", "k", ""}, "+OK\r\n"},
		{[]string{"GET", "k"}, "$0\r\n\r\n"},
		{[]string{"DEL", "k"}, ":1\r\n"},
		{[]string{"DEL", "k"}, ":0\r\n"},
		{[]string{"SET", largeKey, largeValue}, "+OK\r\n"},
		{[]string{"GET", largeKey}, fmt.Sprintf("$%d\r\n%s\r\n", len(largeValue), largeValue)},

		// These errors leave the connection usable.
		{[]string{"SET", largeKey + "k", "v"}, "-ERR key is too large\r\n"},
		{[]string{"DEL", largeKey + "k"}, "-ERR key is too large\r\n"},
		{[]string{"SET", "k", largeValue + "v"}, "-ERR value is too large\r\n"},
		{[]string{"GET"}, "-ERR wrong number of arguments\r\n"},
		{[]string{"SET", "k"}, "-ERR wrong number of arguments\r\n"},
		{[]string{"SET", "k", "v", "EX", "10"}, "-ERR wrong number of arguments\r\n"},
		{[]string{"DEL", "a", "b"}, "-ERR wrong number of arguments\r\n"},
		{[]string{"PING", "a", "b"}, "-ERR wrong number of arguments\r\n"},
		{[]string{"evil\r\n+OK"}, "-ERR unknown command\r\n"},
		{[]string{""}, "-ERR unknown command\r\n"},
		{[]string{"PING"}, "+PONG\r\n"},
	} {
		send(t, c, command(tt.args...))
		expect(t, c, tt.want)
	}
}

func TestPipelining(t *testing.T) {
	c := start(t, &fakeStore{}, Config{}).dial(t)
	next := command("GET", "a")
	send(t, c, command("SET", "a", "1")+command("GET", "a")+command("DEL", "a")+next[:len(next)-3])
	// The client may wait for these replies before it sends the rest.
	expect(t, c, "+OK\r\n$1\r\n1\r\n:1\r\n")
	send(t, c, next[len(next)-3:])
	expect(t, c, "$-1\r\n")
}

func TestProtocolError(t *testing.T) {
	store := &fakeStore{}
	s := start(t, store, Config{})

	c := s.dial(t)
	send(t, c, command("PING")+"*1\r\n$99999999\r\n")
	expect(t, c, "+PONG\r\n-ERR Protocol error: command is too large\r\n")
	expectClosed(t, c)

	// A web page can make a browser send a request to a local port, with valid
	// commands in the body.
	c = s.dial(t)
	send(t, c, "POST / HTTP/1.1\r\n\r\n"+command("SET", "k", "v"))
	io.Copy(io.Discard, c)
	if _, ok := store.Get("k"); ok {
		t.Error("a command inside an HTTP request was executed")
	}
}

func TestMaxConns(t *testing.T) {
	s := start(t, &fakeStore{}, Config{MaxConns: 2})
	first, second := s.dial(t), s.dial(t)
	for _, c := range []net.Conn{first, second} {
		send(t, c, command("PING"))
		expect(t, c, "+PONG\r\n")
	}
	refused := s.dial(t)
	expect(t, refused, "-ERR too many connections\r\n")
	expectClosed(t, refused)

	// Closing a connection makes room for another one.
	first.Close()
	waitFor(t, "the closed connection to be released", func() bool { return s.openConns() == 1 })
	c := s.dial(t)
	send(t, c, command("PING"))
	expect(t, c, "+PONG\r\n")
}

func waitFor(t *testing.T, what string, done func() bool) {
	t.Helper()
	for deadline := time.Now().Add(testTimeout); !done(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func TestIdleTimeout(t *testing.T) {
	c := start(t, &fakeStore{}, Config{IdleTimeout: 50 * time.Millisecond, CommandTimeout: time.Hour}).dial(t)
	expectClosed(t, c)
}

// A client that keeps sending a little must not keep the connection open.
func TestCommandTimeout(t *testing.T) {
	c := start(t, &fakeStore{}, Config{IdleTimeout: time.Hour, CommandTimeout: 200 * time.Millisecond}).dial(t)
	send(t, c, "*1\r\n$100000\r\n")
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(10 * time.Millisecond):
				io.WriteString(c, "x")
			}
		}
	}()
	expectClosed(t, c)
}

// The idle time between commands does not count towards the command timeout.
func TestCommandTimeoutStartsWithCommand(t *testing.T) {
	c := start(t, &fakeStore{}, Config{IdleTimeout: time.Hour, CommandTimeout: 100 * time.Millisecond}).dial(t)
	for range 2 {
		time.Sleep(200 * time.Millisecond)
		send(t, c, command("PING"))
		expect(t, c, "+PONG\r\n")
	}
}

func TestWriteTimeout(t *testing.T) {
	store := &fakeStore{data: map[string]string{"k": strings.Repeat("v", kv.MaxValueSize)}}
	s := start(t, store, Config{WriteTimeout: 100 * time.Millisecond})
	c := s.dial(t)
	// Ask for much more than the socket buffers hold, and read nothing.
	send(t, c, strings.Repeat(command("GET", "k"), 100))
	waitFor(t, "the connection to be closed", func() bool { return s.openConns() == 0 })
}

func TestStoreFailure(t *testing.T) {
	var logs syncBuffer
	store := &fakeStore{err: errors.New("write /srv/data/1.wal: disk failure")}
	c := start(t, store, Config{Logger: slog.New(slog.NewTextHandler(&logs, nil))}).dial(t)
	for range 3 {
		send(t, c, command("SET", "secret-key", "secret-value"))
		expect(t, c, "-ERR storage failure\r\n")
		send(t, c, command("DEL", "secret-key"))
		expect(t, c, "-ERR storage failure\r\n")
	}
	got := logs.String()
	if n := strings.Count(got, "disk failure"); n != 1 {
		t.Errorf("the failure was logged %d times, want 1", n)
	}
	if strings.Contains(got, "secret") {
		t.Errorf("the log contains client data: %s", got)
	}
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

func TestShutdown(t *testing.T) {
	store := &fakeStore{started: make(chan struct{}), release: make(chan struct{})}
	s := start(t, store, Config{})
	idle, partial, busy := s.dial(t), s.dial(t), s.dial(t)
	send(t, idle, command("PING"))
	expect(t, idle, "+PONG\r\n")
	send(t, partial, command("PING")+"*1\r\n$4\r\nPI")
	expect(t, partial, "+PONG\r\n")
	send(t, busy, command("SET", "k", "v")+command("SET", "k", "not executed"))
	<-store.started

	done := make(chan error, 1)
	go func() { done <- s.Shutdown(context.Background()) }()
	expectClosed(t, idle)
	expectClosed(t, partial)
	if err := <-s.served; err != nil {
		t.Errorf("Serve: got %v, want nil", err)
	}
	if c, err := net.Dial("tcp", s.addr); err == nil {
		c.Close()
		t.Error("the server still accepts connections")
	}
	select {
	case err := <-done:
		t.Errorf("Shutdown returned %v while a command was running", err)
	default:
	}

	close(store.release)
	expect(t, busy, "+OK\r\n")
	expectClosed(t, busy)
	if err := <-done; err != nil {
		t.Errorf("Shutdown: %v", err)
	}
	if v, _ := store.Get("k"); v != "v" {
		t.Errorf("k = %q, want %q", v, "v")
	}
}

func TestShutdownGivesUp(t *testing.T) {
	store := &fakeStore{started: make(chan struct{}), release: make(chan struct{})}
	s := start(t, store, Config{})
	c := s.dial(t)
	send(t, c, command("SET", "k", "v"))
	<-store.started
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := s.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("got %v, want context.DeadlineExceeded", err)
	}
	expectClosed(t, c)
	close(store.release)
}

func TestServeAfterShutdown(t *testing.T) {
	s := New(&fakeStore{}, Config{})
	if err := s.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Serve(ln); err != nil {
		t.Errorf("Serve: got %v, want nil", err)
	}
	if _, err := ln.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Errorf("the listener is still open: %v", err)
	}
}

// flakyListener fails a few times before it accepts connections.
type flakyListener struct {
	net.Listener
	failures int
}

func (l *flakyListener) Accept() (net.Conn, error) {
	if l.failures > 0 {
		l.failures--
		return nil, errors.New("too many open files")
	}
	return l.Listener.Accept()
}

func TestAcceptErrorIsNotFatal(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &testServer{Server: New(&fakeStore{}, Config{Logger: slog.New(slog.DiscardHandler)}), addr: ln.Addr().String()}
	go s.Serve(&flakyListener{Listener: ln, failures: 3})
	t.Cleanup(func() { s.Shutdown(context.Background()) })
	c := s.dial(t)
	send(t, c, command("PING"))
	expect(t, c, "+PONG\r\n")
}

func TestConcurrentClients(t *testing.T) {
	store, err := kv.Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	s := start(t, store, Config{})
	var wg sync.WaitGroup
	for i := range 8 {
		c := s.dial(t)
		wg.Go(func() {
			key := fmt.Sprint("key", i)
			// Every SET waits for a sync, and all of them run one after another.
			for n := range 5 {
				c.SetDeadline(time.Now().Add(testTimeout))
				v := fmt.Sprintf("%03d", n)
				io.WriteString(c, command("SET", key, v)+command("GET", key)+command("SET", "shared", v))
				want := "+OK\r\n$3\r\n" + v + "\r\n+OK\r\n"
				got := make([]byte, len(want))
				if _, err := io.ReadFull(c, got); err != nil || string(got) != want {
					t.Errorf("got %q, %v, want %q", got, err, want)
					return
				}
			}
		})
	}
	wg.Wait()
}
