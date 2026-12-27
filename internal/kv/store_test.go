package kv

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kefyusuf/emanet/internal/wal"
)

func mustOpen(t *testing.T, dir string) *Store {
	t.Helper()
	s, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func mustSet(t *testing.T, s *Store, key, value string) {
	t.Helper()
	if err := s.Set(key, value); err != nil {
		t.Fatal(err)
	}
}

func mustDelete(t *testing.T, s *Store, key string, want bool) {
	t.Helper()
	got, err := s.Delete(key)
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Errorf("Delete(%q) = %v, want %v", key, got, want)
	}
}

func checkGet(t *testing.T, s *Store, key, want string, wantOK bool) {
	t.Helper()
	got, ok := s.Get(key)
	if got != want || ok != wantOK {
		t.Errorf("Get(%q) = %q, %v, want %q, %v", key, got, ok, want, wantOK)
	}
}

func reopen(t *testing.T, s *Store, dir string) *Store {
	t.Helper()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	return mustOpen(t, dir)
}

func TestStoreReopen(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	mustSet(t, s, "kept", "1")
	mustSet(t, s, "replaced", "old")
	mustSet(t, s, "replaced", "new")
	mustSet(t, s, "deleted", "x")
	mustDelete(t, s, "deleted", true)
	mustSet(t, s, "restored", "x")
	mustDelete(t, s, "restored", true)
	mustSet(t, s, "restored", "y")
	mustSet(t, s, "empty value", "")
	mustSet(t, s, "", "empty key")

	check := func() {
		t.Helper()
		checkGet(t, s, "kept", "1", true)
		checkGet(t, s, "replaced", "new", true)
		checkGet(t, s, "deleted", "", false)
		checkGet(t, s, "restored", "y", true)
		checkGet(t, s, "empty value", "", true)
		checkGet(t, s, "", "empty key", true)
		checkGet(t, s, "never set", "", false)
	}
	check()
	s = reopen(t, s, dir)
	check()

	// The reopened store accepts writes.
	mustSet(t, s, "kept", "2")
	s = reopen(t, s, dir)
	checkGet(t, s, "kept", "2", true)
}

func TestStoreDeleteMissing(t *testing.T) {
	log := &fakeLog{}
	s := newStore(log, t.TempDir(), Options{})
	mustDelete(t, s, "missing", false)
	if log.appends != 0 {
		t.Errorf("deleting a missing key appended %d records, want 0", log.appends)
	}
}

func TestStoreLimits(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	key, value := strings.Repeat("k", MaxKeySize), strings.Repeat("v", MaxValueSize)
	mustSet(t, s, key, value)

	if err := s.Set(key+"k", "v"); !errors.Is(err, ErrKeyTooLarge) {
		t.Errorf("Set with a large key: got %v, want ErrKeyTooLarge", err)
	}
	if _, err := s.Delete(key + "k"); !errors.Is(err, ErrKeyTooLarge) {
		t.Errorf("Delete with a large key: got %v, want ErrKeyTooLarge", err)
	}
	if err := s.Set("k", value+"v"); !errors.Is(err, ErrValueTooLarge) {
		t.Errorf("Set with a large value: got %v, want ErrValueTooLarge", err)
	}

	// Rejected input does not stop later writes.
	mustSet(t, s, "after", "1")
	s = reopen(t, s, dir)
	if got, ok := s.Get(key); !ok || got != value {
		t.Error("the largest key and value were not restored")
	}
	checkGet(t, s, "k", "", false)
	checkGet(t, s, "after", "1", true)
}

func TestStoreConcurrent(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Go(func() {
			for i := range 25 {
				key := fmt.Sprint("key", i%3)
				var err error
				if i%5 == 4 {
					_, err = s.Delete(key)
				} else {
					err = s.Set(key, fmt.Sprint(w, "-", i))
				}
				if err != nil {
					t.Error(err)
				}
				s.Get(key)
			}
		})
	}
	wg.Wait()

	before := maps.Clone(s.data)
	s = reopen(t, s, dir)
	if !maps.Equal(s.data, before) {
		t.Errorf("after reopen the store has %v, want %v", s.data, before)
	}
}

func TestOpenRefusesInvalidRecord(t *testing.T) {
	for name, payload := range invalidOps {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			s := mustOpen(t, dir)
			mustSet(t, s, "k", "v")
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			l, err := wal.Open(dir, wal.Options{})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := l.Append([]byte(payload)); err != nil {
				t.Fatal(err)
			}
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}

			// The second attempt shows that the first one released the directory.
			for range 2 {
				s, err := Open(dir, Options{})
				if err == nil {
					s.Close()
					t.Fatal("Open succeeded, want an error")
				}
				if !strings.Contains(err.Error(), "LSN 2") {
					t.Errorf("error %q does not name LSN 2", err)
				}
			}
		})
	}
}

func TestStoreClosed(t *testing.T) {
	s := mustOpen(t, t.TempDir())
	mustSet(t, s, "k", "v")
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Set("k", "w"); !errors.Is(err, ErrClosed) {
		t.Errorf("Set: got %v, want ErrClosed", err)
	}
	if _, err := s.Delete("missing"); !errors.Is(err, ErrClosed) {
		t.Errorf("Delete: got %v, want ErrClosed", err)
	}
	if err := s.Close(); !errors.Is(err, ErrClosed) {
		t.Errorf("Close: got %v, want ErrClosed", err)
	}
}

// fakeLog keeps the payloads of each batch and can fail or block it.
type fakeLog struct {
	appends int // Records.
	batches [][]string
	err     error         // Returned by the next AppendBatch only.
	started chan struct{} // If set, AppendBatch signals it and then waits for release.
	release chan struct{}
}

func (l *fakeLog) AppendBatch(payloads [][]byte) (wal.LSN, error) {
	if l.started != nil {
		l.started <- struct{}{}
		<-l.release
	}
	if err := l.err; err != nil {
		l.err = nil
		return 0, err
	}
	first := wal.LSN(l.appends + 1)
	l.appends += len(payloads)
	var batch []string
	for _, p := range payloads {
		batch = append(batch, string(p))
	}
	l.batches = append(l.batches, batch)
	return first, nil
}

func (l *fakeLog) Sync() error { return nil }

func (l *fakeLog) TruncateBefore(wal.LSN) error { return nil }

func (l *fakeLog) Close() error { return nil }

func TestStoreAppendFailure(t *testing.T) {
	errDisk := errors.New("disk failure")
	for name, write := range map[string]func(*Store) error{
		"set":    func(s *Store) error { return s.Set("secret-key", "secret-value") },
		"delete": func(s *Store) error { _, err := s.Delete("k"); return err },
	} {
		t.Run(name, func(t *testing.T) {
			log := &fakeLog{}
			s := newStore(log, t.TempDir(), Options{})
			mustSet(t, s, "k", "v")

			log.err = errDisk
			err := write(s)
			if !errors.Is(err, errDisk) {
				t.Fatalf("got %v, want the append error", err)
			}
			if strings.Contains(err.Error(), "secret") {
				t.Errorf("error %q contains client data", err)
			}
			checkGet(t, s, "k", "v", true)
			checkGet(t, s, "secret-key", "", false)

			// The failed record may be on disk. No later write can be
			// acknowledged, not even deleting a key that looks missing: it could
			// come back after a restart.
			if err := s.Set("k", "w"); !errors.Is(err, errDisk) {
				t.Errorf("later Set: got %v, want the append error", err)
			}
			if _, err := s.Delete("secret-key"); !errors.Is(err, errDisk) {
				t.Errorf("later Delete: got %v, want the append error", err)
			}
			if err := s.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		})
	}
}

func TestStoreGetDuringWrite(t *testing.T) {
	log := &fakeLog{}
	s := newStore(log, t.TempDir(), Options{})
	mustSet(t, s, "k", "old")

	log.started, log.release = make(chan struct{}), make(chan struct{})
	written := make(chan error, 1)
	go func() { written <- s.Set("k", "new") }()
	<-log.started

	read := make(chan string, 1)
	go func() {
		v, _ := s.Get("k")
		read <- v
	}()
	select {
	case v := <-read:
		if v != "old" {
			t.Errorf("Get during the write = %q, want %q", v, "old")
		}
	case <-time.After(10 * time.Second):
		t.Error("Get waited for the write")
	}

	close(log.release)
	if err := <-written; err != nil {
		t.Fatal(err)
	}
	checkGet(t, s, "k", "new", true)
}

// If a second write could reach the log before the first one reaches the map,
// the map could end up in a different order than the log.
func TestStoreAppliesInLogOrder(t *testing.T) {
	log := &fakeLog{started: make(chan struct{}), release: make(chan struct{})}
	s := newStore(log, t.TempDir(), Options{})
	close(log.release) // Do not hold appends, only report them.

	s.dataMu.RLock() // Stops the first write between the log and the map.
	written := make(chan error, 2)
	go func() { written <- s.Set("k", "1") }()
	<-log.started
	go func() { written <- s.Set("k", "2") }()
	select {
	case <-log.started:
		t.Error("the second append started before the first write was applied")
		s.dataMu.RUnlock()
	case <-time.After(100 * time.Millisecond):
		s.dataMu.RUnlock()
		<-log.started
	}
	for range 2 {
		if err := <-written; err != nil {
			t.Fatal(err)
		}
	}
	checkGet(t, s, "k", "2", true)
}

func TestStoreRemovedBytes(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	mustSet(t, s, "k", "v")
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	segments, err := filepath.Glob(filepath.Join(dir, "*.wal"))
	if err != nil || len(segments) != 1 {
		t.Fatalf("segments = %v, %v, want one", segments, err)
	}
	f, err := os.OpenFile(segments[0], os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.WriteString("torn")
	if err := errors.Join(err, f.Close()); err != nil {
		t.Fatal(err)
	}

	s = mustOpen(t, dir)
	if got := s.RemovedBytes(); got != 4 {
		t.Errorf("RemovedBytes() = %d, want 4", got)
	}
	checkGet(t, s, "k", "v", true)
}

// queued starts each call while a commit is running, in this order. It returns
// after release ends that commit and all calls have returned.
func queued(t *testing.T, s *Store, log *fakeLog, release func(), calls ...func()) {
	t.Helper()
	started := make(chan struct{})
	log.started, log.release = started, make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() { s.Set("first", "") })
	<-log.started
	for i, call := range calls {
		wg.Go(call)
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
			s.queueMu.Lock()
			n := len(s.queue)
			s.queueMu.Unlock()
			if n == i+1 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%d changes are waiting, want %d", n, i+1)
			}
		}
	}
	release()
	close(log.release)
	go func() {
		for range started {
		}
	}()
	wg.Wait()
	close(started)
	log.started = nil
}

func TestGroupCommit(t *testing.T) {
	log := &fakeLog{}
	s := newStore(log, t.TempDir(), Options{})
	mustSet(t, s, "old", "")

	set := func(key, value string) func() {
		return func() {
			if err := s.Set(key, value); err != nil {
				t.Error(err)
			}
		}
	}
	del := func(key string, want bool) func() {
		return func() {
			if got, err := s.Delete(key); got != want || err != nil {
				t.Errorf("Delete(%q) = %v, %v, want %v", key, got, err, want)
			}
		}
	}
	queued(t, s, log, func() { checkGet(t, s, "a", "", false) },
		set("a", "1"), del("a", true), del("a", false), set("a", "2"),
		del("missing", false), del("old", true), set("b", "3"))

	// A delete of a missing key writes nothing.
	want := []string{
		string(encodeOp(op{kind: opSet, key: "a", value: "1"})),
		string(encodeOp(op{kind: opDelete, key: "a"})),
		string(encodeOp(op{kind: opSet, key: "a", value: "2"})),
		string(encodeOp(op{kind: opDelete, key: "old"})),
		string(encodeOp(op{kind: opSet, key: "b", value: "3"})),
	}
	if len(log.batches) != 3 || !slices.Equal(log.batches[2], want) {
		t.Errorf("batches = %q, want %q as the third and last", log.batches, want)
	}
	checkData(t, s, map[string]string{"first": "", "a": "2", "b": "3"})

	// The queue is empty again, so the next change must not wait for anyone.
	mustSet(t, s, "c", "4")
}

// A snapshot starts after the last change of a batch and counts all of them.
func TestSnapshotAfterBatch(t *testing.T) {
	log := &fakeLog{}
	size := wal.RecordSize(encodeOp(op{kind: opSet, key: "first"}))
	s := newStore(log, t.TempDir(), Options{SnapshotAfter: 4 * size})
	set := func(key string) func() {
		return func() {
			if err := s.Set(key, ""); err != nil {
				t.Error(err)
			}
		}
	}
	queued(t, s, log, func() {}, set("key 2"), set("key 3"), set("key 4"))
	s.snapshots.Wait()
	if lsns, err := listSnapshots(s.dir); err != nil || !slices.Equal(lsns, []wal.LSN{4}) {
		t.Errorf("snapshots = %v, %v, want only LSN 4", lsns, err)
	}
}

func TestGroupCommitFailure(t *testing.T) {
	errDisk := errors.New("disk failure")
	log := &fakeLog{}
	s := newStore(log, t.TempDir(), Options{})
	mustSet(t, s, "a", "old")

	fails := func(call func() error) func() {
		return func() {
			if err := call(); !errors.Is(err, errDisk) {
				t.Errorf("err = %v, want %v", err, errDisk)
			}
		}
	}
	del := func() error {
		existed, err := s.Delete("a")
		if existed {
			t.Error("a failed Delete reports that the key existed")
		}
		return err
	}
	s.log = &failSecondLog{fakeLog: log, err: errDisk}
	queued(t, s, log, func() {},
		fails(func() error { return s.Set("b", "new") }),
		fails(del),
		fails(del), // Missing only because of the change before it.
	)
	checkData(t, s, map[string]string{"first": "", "a": "old"})
	fails(func() error { return s.Set("later", "") })()
}

// failSecondLog fails every batch after the first one.
type failSecondLog struct {
	*fakeLog
	calls int
	err   error
}

func (l *failSecondLog) AppendBatch(payloads [][]byte) (wal.LSN, error) {
	if l.calls++; l.calls > 1 {
		return 0, l.err
	}
	return l.fakeLog.AppendBatch(payloads)
}

func TestCloseDuringWrites(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	const writers = 8
	acked := make([]int, writers)
	var wg, started sync.WaitGroup
	started.Add(writers)
	for w := range writers {
		wg.Go(func() {
			first := sync.OnceFunc(started.Done)
			defer first()
			for i := 1; ; i++ {
				err := s.Set(fmt.Sprint(w), fmt.Sprint(i))
				if errors.Is(err, ErrClosed) {
					return
				}
				if err != nil {
					t.Error(err)
					return
				}
				acked[w] = i
				first()
			}
		})
	}
	started.Wait() // Every writer has a successful write.
	if err := s.Close(); err != nil {
		t.Error(err)
	}
	wg.Wait()

	s = mustOpen(t, dir)
	for w, n := range acked {
		if n == 0 {
			t.Errorf("writer %d had no successful write", w)
			continue
		}
		checkGet(t, s, fmt.Sprint(w), fmt.Sprint(n), true)
	}
}
