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

// startTimeout stops a program that hangs while it starts.
const startTimeout = 30 * time.Second

// process is the program running as a child process.
type process struct {
	cmd      *exec.Cmd
	log      *bufio.Scanner
	addr     string
	removed  bool          // Whether it removed an incomplete record when it started.
	openTime time.Duration // How long it took to open the store and listen.
	logged   chan struct{} // Closed at the end of its log.
}

// launch starts the program and waits until it begins to open the store.
func launch(t *testing.T, dir string, args ...string) *process {
	t.Helper()
	p := &process{
		cmd: exec.Command(os.Args[0], append([]string{"-addr", "127.0.0.1:0", "-data", dir,
			"-segment-size", strconv.Itoa(segmentSize), "-snapshot-after", strconv.Itoa(snapshotAfter)}, args...)...),
		logged: make(chan struct{}),
	}
	p.cmd.Env = append(os.Environ(), runMainEnv+"=1")
	stderr, err := p.cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	p.log = bufio.NewScanner(stderr)
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.cmd.Process.Kill() })
	p.await(t, "opening store")
	return p
}

// await reads the log until the entry msg.
func (p *process) await(t *testing.T, msg string) {
	t.Helper()
	// The kill ends the log, and so the loop below.
	timeout := time.AfterFunc(startTimeout, func() { p.cmd.Process.Kill() })
	defer timeout.Stop()
	for p.log.Scan() {
		var entry struct{ Msg, Addr string }
		if err := json.Unmarshal(p.log.Bytes(), &entry); err != nil {
			t.Fatalf("the program did not start: %s", p.log.Text())
		}
		if strings.HasPrefix(entry.Msg, "removed incomplete records") {
			p.removed = true
		}
		if entry.Msg == msg {
			p.addr = entry.Addr
			return
		}
	}
	t.Fatalf("the program stopped or took over %v before it logged %q: %v", startTimeout, msg, p.cmd.Wait())
}

// startProcess starts the program and waits until it accepts connections.
func startProcess(t *testing.T, dir string, args ...string) *process {
	t.Helper()
	p := launch(t, dir, args...)
	opening := time.Now()
	p.await(t, "listening")
	p.openTime = time.Since(opening)
	go func() {
		for p.log.Scan() {
		}
		close(p.logged)
	}()
	return p
}

// killWhileOpening starts the program and kills it at a random moment within
// openTime. It reports whether the program was still opening the store.
func killWhileOpening(t *testing.T, dir string, openTime time.Duration, args ...string) bool {
	t.Helper()
	p := launch(t, dir, args...)
	time.Sleep(rand.N(openTime))
	if err := p.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	opened := false
	for p.log.Scan() {
		opened = opened || strings.Contains(p.log.Text(), `"msg":"listening"`)
	}
	p.cmd.Wait()
	return !opened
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
	sent    bool             // Whether that change was sent completely.
	want    state            // What that change would have done.
	acks    int
}

const (
	keysPerClient = 4

	// A large write is more likely to be interrupted halfway.
	largeValue = 256 << 10

	// A segment this small holds only a few records, so even a short run
	// splits the log.
	segmentSize = 128

	// The first snapshot starts after a few changes, and later ones whenever
	// the changes are as large as the last snapshot.
	snapshotAfter = 128

	// Segments are named after their first LSN.
	firstSegment = "00000000000000000001.wal"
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

		c.unknown, c.want, c.sent = key, after, false
		if _, err := io.WriteString(conn, request); err != nil {
			return err
		}
		c.sent = true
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
// verify reports whether such a change took effect.
func (c *client) verify(t *testing.T, conn net.Conn) (applied bool) {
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
			applied = true
		case key == c.unknown:
			t.Errorf("%s is %v, want %v or, without a reply, %v", key, got, want, c.want)
		default:
			t.Errorf("%s is %v, but the acknowledged state is %v", key, got, want)
		}
	}
	c.unknown = ""
	return applied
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

// list returns the paths of the files in dir that match pattern, in order.
func list(t *testing.T, dir, pattern string) []string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, pattern))
	if err != nil {
		t.Fatal(err)
	}
	return paths
}

// waitForSnapshot waits until the store has a snapshot and has deleted its first
// segment. If that takes too long, it returns, and the checks at the end of the
// test fail.
func waitForSnapshot(t *testing.T, dir string) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		if len(list(t, dir, "*.snapshot")) > 0 && len(list(t, dir, firstSegment)) == 0 {
			return
		}
	}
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
	t.Run("sync every change", func(t *testing.T) { testKill(t, true) })
	// Tiny segments would sync nearly every change, because the log is synced
	// before each new one.
	t.Run("sync interval", func(t *testing.T) {
		testKill(t, false, "-sync-interval", "20ms", "-segment-size", "1024", "-snapshot-after", "1024")
	})
}

// testKill runs the program with args, which override the defaults of launch.
// syncAll says that it syncs every change.
func testKill(t *testing.T, syncAll bool, args ...string) {
	rounds := 100
	if testing.Short() {
		rounds = 10
	}
	const (
		roundsPerLog = 20 // Start a new log now and then, so that it stays small.
		numClients   = 8
		maxLoadTime  = 50 * time.Millisecond
	)
	var acks, unanswered, applied, opening, removed int
	var snapshots, interrupted int // Logs with a snapshot, kills during one.
	var split, truncated int       // Logs with new segments, with deleted ones.
	var clients []*client
	var dir string
	var openTime time.Duration

	check := func(p *process) {
		for _, c := range clients {
			conn := dial(t, p.addr)
			if c.verify(t, conn) {
				applied++
			}
			conn.Close()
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

		if round%4 == 3 && killWhileOpening(t, dir, openTime, args...) {
			opening++
		}

		p := startProcess(t, dir, args...)
		check(p)
		openTime = p.openTime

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
		if round%roundsPerLog == 1 {
			// On a slow disk, the random times alone can be too short for this.
			waitForSnapshot(t, dir)
		}
		time.Sleep(rand.N(maxLoadTime))
		killed.Store(true)
		p.kill(t)
		wg.Wait()
		if len(list(t, dir, "snapshot.tmp")) > 0 {
			interrupted++
		}

		for _, c := range clients {
			acks += c.acks
			c.acks = 0
			if c.unknown != "" && c.sent {
				unanswered++
			}
		}
		if round%roundsPerLog == roundsPerLog-1 || round == rounds-1 {
			p := startProcess(t, dir, args...)
			check(p)
			p.kill(t)
			segments := list(t, dir, "*.wal")
			if filepath.Base(segments[len(segments)-1]) != firstSegment {
				split++
			}
			if filepath.Base(segments[0]) != firstSegment {
				truncated++
			}
			if len(list(t, dir, "*.snapshot")) > 0 {
				snapshots++
			}
		}
		if t.Failed() {
			t.Fatalf("stopped in round %d", round+1)
		}
	}

	t.Logf("%d rounds: %d acknowledged changes; %d sent without a reply; %d took effect without a reply; %d kills while opening the store; %d incomplete records removed; %d kills during a snapshot; of the logs, %d were split, %d have a snapshot, and %d had segments deleted",
		rounds, acks, unanswered, applied, opening, removed, interrupted, split, snapshots, truncated)
	if acks == 0 || unanswered == 0 {
		t.Error("no kill arrived while changes were running")
	}
	if split == 0 || snapshots == 0 || truncated == 0 {
		t.Error("no log was split, or no snapshot was taken, or no segment was deleted")
	}
	// These are too rare to rely on in a short run, or without a sync that
	// delays each reply.
	if syncAll && !testing.Short() && (applied == 0 || opening == 0 || interrupted == 0) {
		t.Error("no kill arrived between a write and its reply, while the store was opening, or during a snapshot")
	}
}
