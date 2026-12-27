package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const runMainEnv = "EMANET_TEST_RUN_MAIN"

// TestMain lets the test binary act as the program, so that tests can kill it.
func TestMain(m *testing.M) {
	if os.Getenv(runMainEnv) != "" {
		main()
		return
	}
	os.Exit(m.Run())
}

// process is the program running as a child process.
type process struct {
	cmd     *exec.Cmd
	addr    string
	removed bool          // Whether it removed an incomplete record when it started.
	logged  chan struct{} // Closed at the end of its log.
}

func programCommand(dir string) *exec.Cmd {
	cmd := exec.Command(os.Args[0], "-addr", "127.0.0.1:0", "-data", dir)
	cmd.Env = append(os.Environ(), runMainEnv+"=1")
	return cmd
}

// startProcess starts the program and waits until it accepts connections.
func startProcess(t *testing.T, dir string) *process {
	t.Helper()
	p := &process{cmd: programCommand(dir), logged: make(chan struct{})}
	stderr, err := p.cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.cmd.Process.Kill() })

	sc := bufio.NewScanner(stderr)
	for sc.Scan() {
		var entry struct{ Msg, Addr string }
		if err := json.Unmarshal(sc.Bytes(), &entry); err != nil {
			t.Fatalf("the program did not start: %s", sc.Text())
		}
		if strings.HasPrefix(entry.Msg, "removed an incomplete record") {
			p.removed = true
		}
		if entry.Msg == "listening" {
			p.addr = entry.Addr
			go func() {
				io.Copy(io.Discard, stderr)
				close(p.logged)
			}()
			return p
		}
	}
	t.Fatalf("the program stopped before listening: %v", p.cmd.Wait())
	return nil
}

// kill stops the program with SIGKILL, or TerminateProcess on Windows.
func (p *process) kill(t *testing.T) {
	t.Helper()
	if err := p.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	<-p.logged
	p.cmd.Wait() // Always fails, because of the kill.
}

// state is the value of a key, or its absence.
type state struct {
	value  string
	exists bool
}

func (s state) String() string {
	if !s.exists {
		return "missing"
	}
	return fmt.Sprintf("%.20q (%d bytes)", s.value, len(s.value))
}

// client changes keys that no other client uses. It waits for each reply, so
// at most one of its changes has an unknown result after a crash.
type client struct {
	id      int
	seq     int
	acked   map[string]state // The last acknowledged state of each key.
	unknown string           // The key of a change that got no reply, if any.
	want    state            // What that change would have done.
	acks    int
}

const (
	keysPerClient = 4

	// A large write is more likely to be interrupted halfway.
	largeValue = 256 << 10
)

func newClient(id int) *client {
	c := &client{id: id, acked: make(map[string]state)}
	for k := range keysPerClient {
		c.acked[fmt.Sprintf("client%d-key%d", id, k)] = state{}
	}
	return c
}

// load sends changes until the connection fails, and returns that error. It
// returns nil if a reply is wrong.
func (c *client) load(t *testing.T, conn net.Conn) error {
	br := bufio.NewReader(conn)
	for {
		c.seq++
		key := fmt.Sprintf("client%d-key%d", c.id, rand.IntN(keysPerClient))
		before := c.acked[key]
		var after state
		var request, wantReply string
		if rand.IntN(4) == 0 {
			request, wantReply = encode("DEL", key), ":0"
			if before.exists {
				wantReply = ":1"
			}
		} else {
			// Every value is unique, so an old value cannot pass for a new one.
			value := strconv.Itoa(c.seq) + ":"
			if rand.IntN(10) == 0 {
				value += strings.Repeat(strconv.Itoa(c.seq%10), rand.IntN(largeValue))
			}
			after = state{value: value, exists: true}
			request, wantReply = encode("SET", key, value), "+OK"
		}

		c.unknown, c.want = key, after
		if _, err := io.WriteString(conn, request); err != nil {
			return err
		}
		reply, err := br.ReadString('\n')
		if err != nil {
			return err
		}
		if reply != wantReply+"\r\n" {
			t.Errorf("client %d: got reply %q, want %q", c.id, reply, wantReply)
			return nil
		}
		c.acked[key] = after
		c.unknown = ""
		c.acks++
	}
}

// verify compares every key with its expected state. A change without a reply
// may have taken effect or not, but from now on its result must not change.
func (c *client) verify(t *testing.T, conn net.Conn) {
	t.Helper()
	br := bufio.NewReader(conn)
	for key, want := range c.acked {
		got, err := get(conn, br, key)
		if err != nil {
			t.Fatalf("GET %s: %v", key, err)
		}
		switch {
		case got == want:
		case key == c.unknown && got == c.want:
			c.acked[key] = got
		case key == c.unknown:
			t.Errorf("%s is %v, want %v or, without a reply, %v", key, got, want, c.want)
		default:
			t.Errorf("%s is %v, but the acknowledged state is %v", key, got, want)
		}
	}
	c.unknown = ""
}

func encode(args ...string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
	}
	return b.String()
}

func get(conn net.Conn, br *bufio.Reader, key string) (state, error) {
	if _, err := io.WriteString(conn, encode("GET", key)); err != nil {
		return state{}, err
	}
	line, err := br.ReadString('\n')
	if err != nil {
		return state{}, err
	}
	if line == "$-1\r\n" {
		return state{}, nil
	}
	var n int
	if _, err := fmt.Sscanf(line, "$%d\r\n", &n); err != nil {
		return state{}, fmt.Errorf("unexpected reply %q", line)
	}
	value := make([]byte, n+2)
	if _, err := io.ReadFull(br, value); err != nil {
		return state{}, err
	}
	return state{value: string(value[:n]), exists: true}, nil
}

func dial(t *testing.T, addr string) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	conn.SetDeadline(time.Now().Add(30 * time.Second))
	return conn
}

// TestKill kills the program at random moments under load and checks that no
// acknowledged change is lost.
//
// It cannot detect a missing fsync: the operating system keeps the written data
// when a process dies. The tests of package wal check the fsync calls.
//
// On a disk, nearly every kill arrives during an fsync, so incomplete records
// are rare. To get some, run the test with TMPDIR set to a memory file system
// that allows executables.
func TestKill(t *testing.T) {
	rounds := 100
	if testing.Short() {
		rounds = 10
	}
	const (
		roundsPerLog = 20 // Start a new log now and then, so that it stays small.
		numClients   = 8
		maxLoadTime  = 50 * time.Millisecond
	)
	var acks, interrupted, applied, removed int
	var clients []*client
	var dir string

	check := func(p *process) {
		for _, c := range clients {
			key, want := c.unknown, c.want
			conn := dial(t, p.addr)
			c.verify(t, conn)
			conn.Close()
			if key != "" && c.acked[key] == want {
				applied++
			}
		}
		if p.removed {
			removed++
		}
	}

	for round := range rounds {
		if round%roundsPerLog == 0 {
			dir = filepath.Join(t.TempDir(), "data")
			clients = nil
			for id := range numClients {
				clients = append(clients, newClient(id))
			}
		}

		if round%4 == 3 {
			// Kill it while it starts, which can interrupt the recovery.
			cmd := programCommand(dir)
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			time.Sleep(rand.N(50 * time.Millisecond))
			cmd.Process.Kill()
			cmd.Wait()
		}

		p := startProcess(t, dir)
		check(p)

		var killed atomic.Bool
		var wg sync.WaitGroup
		for _, c := range clients {
			conn := dial(t, p.addr)
			wg.Go(func() {
				defer conn.Close()
				if err := c.load(t, conn); err != nil && !killed.Load() {
					t.Errorf("client %d failed before the kill: %v", c.id, err)
				}
			})
		}
		time.Sleep(rand.N(maxLoadTime))
		killed.Store(true)
		p.kill(t)
		wg.Wait()

		for _, c := range clients {
			acks += c.acks
			c.acks = 0
			if c.unknown != "" {
				interrupted++
			}
		}
		if round%roundsPerLog == roundsPerLog-1 || round == rounds-1 {
			p := startProcess(t, dir)
			check(p)
			p.kill(t)
		}
		if t.Failed() {
			t.Fatalf("stopped in round %d", round+1)
		}
	}

	t.Logf("%d rounds: %d acknowledged changes; %d without a reply, of which %d took effect; %d incomplete records removed",
		rounds, acks, interrupted, applied, removed)
	if acks == 0 || interrupted == 0 {
		t.Error("the test did not interrupt any change")
	}
}
