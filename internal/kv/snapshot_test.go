package kv

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/kefyusuf/emanet/internal/wal"
)

var testData = map[string]string{"": "empty key", "empty value": "", "k": "v", "\x00\r\n": "\xff"}

func encoded(t testing.TB, lsn wal.LSN, data map[string]string) []byte {
	t.Helper()
	var b bytes.Buffer
	size, err := encodeSnapshot(context.Background(), &b, lsn, data)
	if err != nil || size != int64(b.Len()) {
		t.Fatalf("encodeSnapshot = (%d, %v), but it wrote %d bytes", size, err, b.Len())
	}
	return b.Bytes()
}

func decode(b []byte) (snapshot, error) {
	return decodeSnapshot(bytes.NewReader(b), int64(len(b)))
}

func TestSnapshotEncoding(t *testing.T) {
	for _, data := range []map[string]string{{}, testData, {"large": strings.Repeat("x", MaxValueSize)}} {
		b := encoded(t, 7, data)
		s, err := decode(b)
		if err != nil {
			t.Fatal(err)
		}
		if s.lsn != 7 || s.size != int64(len(b)) || !maps.Equal(s.data, data) {
			t.Errorf("decoded LSN %d, size %d, and %d entries, want 7, %d, and %d", s.lsn, s.size, len(s.data), len(b), len(data))
		}
	}
}

func TestDamagedSnapshotEncoding(t *testing.T) {
	b := encoded(t, 7, testData)
	for n := range b {
		if _, err := decode(b[:n]); err == nil {
			t.Errorf("accepted the first %d of %d bytes", n, len(b))
		}
		flipped := bytes.Clone(b)
		flipped[n] ^= 1
		if _, err := decode(flipped); err == nil {
			t.Errorf("accepted a change in byte %d", n)
		}
	}
	if _, err := decode(append(bytes.Clone(b), 0)); err == nil {
		t.Error("accepted an extra byte")
	}
	if _, err := decode(encoded(t, 0, testData)); err == nil {
		t.Error("accepted LSN 0")
	}

	// A file with a correct checksum can still be wrong, if a bug wrote it.
	twice := bytes.Clone(b[:len(b)-crc32.Size])
	binary.LittleEndian.PutUint64(twice[len(snapshotMagic)+8:], uint64(len(testData)+1))
	twice = binary.LittleEndian.AppendUint32(twice, crc32.Checksum(twice, castagnoli))
	if _, err := decode(twice); err == nil {
		t.Error("accepted a wrong number of entries")
	}
	one := encoded(t, 7, map[string]string{"k": "1"})
	other := encoded(t, 7, map[string]string{"k": "2"})
	repeated := slices.Concat(one[:len(one)-crc32.Size], other[snapshotHeaderSize:len(other)-crc32.Size])
	repeated = binary.LittleEndian.AppendUint32(repeated, crc32.Checksum(repeated, castagnoli))
	if _, err := decode(repeated); err == nil {
		t.Error("accepted a repeated key")
	}
}

func TestDamagedSnapshotAllocation(t *testing.T) {
	b := encoded(t, 7, map[string]string{"k": "v"})
	binary.LittleEndian.PutUint32(b[snapshotHeaderSize+2:], 1<<32-1)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	if _, err := decode(b); !errors.Is(err, errInvalidSnapshot) {
		t.Errorf("err = %v, want errInvalidSnapshot", err)
	}
	runtime.ReadMemStats(&after)
	if n := after.TotalAlloc - before.TotalAlloc; n > 1<<20 {
		t.Errorf("decoding %d bytes allocated %d", len(b), n)
	}
}

func FuzzDecodeSnapshot(f *testing.F) {
	f.Add(encoded(f, 7, testData))
	f.Add(encoded(f, 1, nil))
	f.Fuzz(func(t *testing.T, b []byte) {
		// Repair the checksum, so that it does not hide the other checks.
		if len(b) >= crc32.Size {
			body := b[:len(b)-crc32.Size]
			b = binary.LittleEndian.AppendUint32(bytes.Clone(body), crc32.Checksum(body, castagnoli))
		}
		s, err := decode(b)
		if err != nil {
			return
		}
		again, err := decode(encoded(t, s.lsn, s.data))
		if err != nil || again.lsn != s.lsn || !maps.Equal(again.data, s.data) {
			t.Errorf("a decoded snapshot changed when it was encoded again: %v", err)
		}
	})
}

// small makes a store write snapshots and segments often.
var small = Options{SegmentSize: 64, SnapshotAfter: 1}

func mustOpenOptions(t *testing.T, dir string, opts Options) *Store {
	t.Helper()
	s, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func checkData(t *testing.T, s *Store, want map[string]string) {
	t.Helper()
	if !maps.Equal(s.data, want) {
		t.Errorf("the store has %q, want %q", s.data, want)
	}
}

// files returns the contents of the files in dir, except for the lock.
func files(t *testing.T, dir string) map[string]string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	m := map[string]string{}
	for _, e := range entries {
		if e.Name() == "LOCK" {
			continue
		}
		b, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		m[e.Name()] = string(b)
	}
	return m
}

func writeFiles(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for name, data := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// change makes changes to s and want. It waits for snapshots now and then, so
// that some changes are only in the log.
func change(t *testing.T, s *Store, want map[string]string, from, to int) {
	t.Helper()
	for i := from; i < to; i++ {
		key := fmt.Sprint("key", i%7)
		if _, ok := want[key]; ok && i%3 == 0 {
			mustDelete(t, s, key, true)
			delete(want, key)
		} else {
			value := fmt.Sprint("value", i)
			mustSet(t, s, key, value)
			want[key] = value
		}
		if i%5 == 0 {
			s.snapshots.Wait()
		}
	}
}

func TestStoreSnapshot(t *testing.T) {
	dir := t.TempDir()
	want := map[string]string{}
	for round := range 5 {
		s := mustOpenOptions(t, dir, small)
		checkData(t, s, want)
		change(t, s, want, round*20, round*20+20)
		s.snapshots.Wait()
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	names := slices.Sorted(maps.Keys(files(t, dir)))
	var snapshots int
	var snapshotPath string
	for _, name := range names {
		if strings.HasSuffix(name, snapshotSuffix) {
			snapshots++
			snapshotPath = filepath.Join(dir, name)
		}
	}
	if snapshots != 1 || slices.Contains(names, "00000000000000000001.wal") {
		t.Errorf("files are %q, want one snapshot and no first segment", names)
	}
	checkData(t, mustOpenOptions(t, dir, small), want)

	if runtime.GOOS != "windows" { // It has no Unix permissions.
		info, err := os.Stat(snapshotPath)
		if err != nil {
			t.Fatal(err)
		}
		if got := info.Mode().Perm(); got != 0o600 {
			t.Errorf("mode is %o, want 600", got)
		}
	}
}

// stepFS and stepLog count the steps of snapshots. From step failAt on, every
// step fails, as if the program had stopped there. 0 means never.
type stepFS struct {
	osFS
	steps  []string
	failAt int
}

var errStopped = errors.New("stopped")

func (fs *stepFS) step(name string) error {
	fs.steps = append(fs.steps, name)
	if fs.failAt > 0 && len(fs.steps) >= fs.failAt {
		return errStopped
	}
	return nil
}

func (fs *stepFS) create(path string) (snapshotFile, error) {
	if err := fs.step("create"); err != nil {
		return nil, err
	}
	f, err := fs.osFS.create(path)
	return &stepFile{f, fs}, err
}

func (fs *stepFS) rename(from, to string) error {
	if err := fs.step("rename"); err != nil {
		return err
	}
	return fs.osFS.rename(from, to)
}

func (fs *stepFS) remove(path string) error {
	if err := fs.step("remove"); err != nil {
		return err
	}
	return fs.osFS.remove(path)
}

func (fs *stepFS) syncDir(dir string) error {
	if err := fs.step("syncdir"); err != nil {
		return err
	}
	return fs.osFS.syncDir(dir)
}

type stepFile struct {
	snapshotFile
	fs *stepFS
}

func (f *stepFile) Write(p []byte) (int, error) {
	if err := f.fs.step("write"); err != nil {
		n, _ := f.snapshotFile.Write(p[:len(p)/2])
		return n, err
	}
	return f.snapshotFile.Write(p)
}

func (f *stepFile) Sync() error {
	return errors.Join(f.fs.step("sync"), f.snapshotFile.Sync())
}

func (f *stepFile) Close() error {
	return errors.Join(f.fs.step("close"), f.snapshotFile.Close())
}

type stepLog struct {
	appendLog
	fs *stepFS
}

func (l *stepLog) Sync() error {
	return errors.Join(l.fs.step("sync log"), l.appendLog.Sync())
}

func (l *stepLog) TruncateBefore(lsn wal.LSN) error {
	if err := l.fs.step("truncate"); err != nil {
		return err
	}
	return l.appendLog.TruncateBefore(lsn)
}

// TestSnapshotStoppedAtEachStep stops the second snapshot at each of its steps
// and checks that the store still has all changes, before and after a restart.
func TestSnapshotStoppedAtEachStep(t *testing.T) {
	// The first removal is for a leftover temporary file.
	steps := []string{"sync log", "create", "write", "write", "sync", "close", "rename", "syncdir", "truncate", "remove", "remove"}
	for failAt := range len(steps) + 1 {
		name := "none"
		if failAt > 0 {
			name = fmt.Sprintf("%d %s", failAt, steps[failAt-1])
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			want := map[string]string{}
			s := mustOpenOptions(t, dir, small)
			change(t, s, want, 0, 10)
			s.snapshots.Wait()

			fs := &stepFS{failAt: failAt}
			s.fs, s.log = fs, &stepLog{s.log, fs}
			for i := 10; len(fs.steps) == 0; i++ {
				change(t, s, want, i, i+1)
				s.snapshots.Wait()
			}
			if failAt == 0 && !slices.Equal(fs.steps, steps) {
				t.Errorf("steps = %q, want %q", fs.steps, steps)
			}
			change(t, s, want, 100, 103) // The store still works.
			checkData(t, s, want)
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}

			s = mustOpenOptions(t, dir, small)
			checkData(t, s, want)
			change(t, s, want, 200, 240) // And takes snapshots again.
			s = reopen(t, s, dir)
			checkData(t, s, want)
			var snapshots int
			for name := range files(t, dir) {
				if name == snapshotTemp {
					t.Error("the temporary file is still there")
				}
				if strings.HasSuffix(name, snapshotSuffix) {
					snapshots++
				}
			}
			if snapshots != 1 {
				t.Errorf("there are %d snapshots, want 1", snapshots)
			}
		})
	}
}

// failOnceFS fails to create the first snapshot.
type failOnceFS struct {
	osFS
	failed bool
}

func (fs *failOnceFS) create(path string) (snapshotFile, error) {
	if !fs.failed {
		fs.failed = true
		return nil, errStopped
	}
	return fs.osFS.create(path)
}

func TestSnapshotFailureIsLoggedAndRetried(t *testing.T) {
	var logs bytes.Buffer
	opts := small
	opts.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	s := mustOpenOptions(t, t.TempDir(), opts)
	s.fs = &failOnceFS{}
	mustSet(t, s, "secret-key", "secret-value")
	s.snapshots.Wait()
	if !strings.Contains(logs.String(), "could not write snapshot") {
		t.Errorf("the failure was not logged: %q", logs.String())
	}
	mustSet(t, s, "k", "v")
	s.snapshots.Wait()
	if !strings.Contains(logs.String(), "wrote snapshot") {
		t.Errorf("there was no second attempt: %q", logs.String())
	}
	if strings.Contains(logs.String(), "secret") {
		t.Errorf("the log contains client data: %q", logs.String())
	}
}

type failSyncLog struct{ appendLog }

func (failSyncLog) Sync() error { return errStopped }

// If the log is not durable, a snapshot could be ahead of it after a power loss.
func TestNoSnapshotIfLogSyncFails(t *testing.T) {
	dir := t.TempDir()
	s := mustOpenOptions(t, dir, small)
	s.log = failSyncLog{s.log}
	mustSet(t, s, "k", "v")
	s.snapshots.Wait()
	if lsns, err := listSnapshots(dir); err != nil || len(lsns) != 0 {
		t.Errorf("snapshots = %v, %v, want none", lsns, err)
	}
}

// blockFS holds a snapshot when it creates its file.
type blockFS struct {
	osFS
	started, release chan struct{}
}

func (fs *blockFS) create(path string) (snapshotFile, error) {
	close(fs.started)
	<-fs.release
	return fs.osFS.create(path)
}

func TestStoreDuringSnapshot(t *testing.T) {
	dir := t.TempDir()
	s := mustOpenOptions(t, dir, small)
	fs := &blockFS{started: make(chan struct{}), release: make(chan struct{})}
	s.fs = fs
	mustSet(t, s, "k", "1")
	<-fs.started

	// Neither reads nor writes wait, and no second snapshot starts.
	done := make(chan error, 1)
	go func() {
		s.Get("k")
		_, err := s.Delete("k")
		done <- errors.Join(err, s.Set("k2", "2"))
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("a write waited for the snapshot")
	}

	// Close waits, because the directory must stay locked until the end.
	closed := make(chan error, 2)
	for range 2 {
		go func() { closed <- s.Close() }()
	}
	select {
	case <-closed:
		t.Error("Close did not wait for the snapshot")
	case <-time.After(100 * time.Millisecond):
	}
	if other, err := Open(dir, small); !errors.Is(err, wal.ErrLocked) {
		if err == nil {
			other.Close()
		}
		t.Errorf("Open during Close: err = %v, want ErrLocked", err)
	}
	close(fs.release)
	// Only one of the calls closes the store.
	if a, b := <-closed, <-closed; (a == nil) == (b == nil) || !errors.Is(errors.Join(a, b), ErrClosed) {
		t.Fatalf("Close returned %v and %v, want nil and ErrClosed", a, b)
	}

	// Close stopped the snapshot and did not finish it.
	for name := range files(t, dir) {
		if !strings.HasSuffix(name, ".wal") {
			t.Errorf("unexpected file %s", name)
		}
	}
	checkData(t, mustOpenOptions(t, dir, small), map[string]string{"k2": "2"})
}

// Changes during a snapshot must not get into it. Its LSN would be wrong then.
func TestSnapshotIsUnaffectedByLaterChanges(t *testing.T) {
	dir := t.TempDir()
	s := mustOpenOptions(t, dir, small)
	fs := &blockFS{started: make(chan struct{}), release: make(chan struct{})}
	s.fs = fs
	mustSet(t, s, "k", "1")
	<-fs.started
	mustSet(t, s, "k", "2")
	mustSet(t, s, "k2", "2")
	close(fs.release)
	s.snapshots.Wait()

	snap, err := loadSnapshot(dir)
	if err != nil {
		t.Fatal(err)
	}
	if want := map[string]string{"k": "1"}; snap.lsn != 1 || !maps.Equal(snap.data, want) {
		t.Errorf("the snapshot has %q at LSN %d, want %q at LSN 1", snap.data, snap.lsn, want)
	}
}

// The next snapshot waits until the log has grown by the size of the last one.
func TestSnapshotFrequency(t *testing.T) {
	fs := &stepFS{}
	s := mustOpenOptions(t, t.TempDir(), Options{SnapshotAfter: 1000})
	s.fs = fs
	count := func() (n int) {
		s.snapshots.Wait()
		for _, step := range fs.steps {
			if step == "create" {
				n++
			}
		}
		return n
	}
	overhead := int(wal.RecordSize(encodeOp(op{kind: opSet, key: "k"})))
	value := strings.Repeat("x", 500-overhead) // Takes 500 bytes in the log.
	for i, want := range []int{0, 1, 1, 2} {
		mustSet(t, s, "k", value)
		if got := count(); got != want {
			t.Errorf("after %d small changes: %d snapshots, want %d", i+1, got, want)
		}
	}
	mustSet(t, s, "large", strings.Repeat("x", 5000))
	for range 9 {
		mustSet(t, s, "k", value)
	}
	if got := count(); got != 3 {
		t.Errorf("before the log grew by the snapshot size: %d snapshots, want 3", got)
	}
	for range 3 {
		mustSet(t, s, "k", value)
	}
	if got := count(); got != 4 {
		t.Errorf("after the log grew by the snapshot size: %d snapshots, want 4", got)
	}
}

// The store must count what the log takes on disk, also after a restart.
func TestLogGrowth(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	mustSet(t, s, "k", "")
	mustSet(t, s, "k2", "value")
	mustDelete(t, s, "k", true)
	for range 2 {
		var want int64
		for _, data := range files(t, dir) {
			want += int64(len(data))
		}
		if s.grown != want {
			t.Errorf("grown = %d, but the log has %d bytes", s.grown, want)
		}
		s = reopen(t, s, dir)
	}
}

// Old files that cannot be deleted must not stop the store.
func TestOpenWithUndeletableFiles(t *testing.T) {
	dir := t.TempDir()
	s := mustOpenOptions(t, dir, small)
	for i := range 5 {
		mustSet(t, s, "k", fmt.Sprint(i))
		s.snapshots.Wait()
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// A directory with a file in it cannot be deleted like a file.
	stuck := []string{"00000000000000000001.wal", snapshotName(1), snapshotTemp}
	for _, name := range stuck {
		if err := os.MkdirAll(filepath.Join(dir, name, "x"), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	var logs bytes.Buffer
	s = mustOpenOptions(t, dir, Options{Logger: slog.New(slog.NewTextHandler(&logs, nil))})
	checkGet(t, s, "k", "4", true)
	mustSet(t, s, "k", "5")
	for _, name := range stuck {
		if !strings.Contains(logs.String(), name) {
			t.Errorf("the log does not mention %s: %q", name, logs.String())
		}
	}
}

func TestOpenSnapshots(t *testing.T) {
	// The log has one segment for each change.
	dir := t.TempDir()
	s := mustOpenOptions(t, dir, Options{SegmentSize: 1})
	for i := range 4 {
		mustSet(t, s, "k", fmt.Sprint(i+1))
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	log := files(t, dir)
	segment := func(i int) string { return fmt.Sprintf("%020d.wal", i) }
	snap := func(lsn wal.LSN) string {
		return string(encoded(t, lsn, map[string]string{"k": fmt.Sprint(lsn), "from": fmt.Sprint(lsn)}))
	}
	damaged := []byte(snap(3))
	damaged[len(damaged)-1] ^= 1

	tests := []struct {
		name   string
		change func(f map[string]string)
		from   string   // The snapshot that must be used.
		want   []string // The files that must be left. Nil means that Open fails.
	}{
		{"leftovers", func(f map[string]string) {
			f[snapshotName(1)] = snap(1)
			f[snapshotName(2)] = snap(2)
			f[snapshotTemp] = "incomplete"
		}, "2", []string{segment(3), segment(4), snapshotName(2)}},
		{"some segments deleted", func(f map[string]string) {
			f[snapshotName(3)] = snap(3)
			delete(f, segment(2))
		}, "3", []string{segment(4), snapshotName(3)}},
		{"older snapshot damaged", func(f map[string]string) {
			f[snapshotName(2)] = "damaged"
			f[snapshotName(3)] = snap(3)
		}, "3", []string{segment(4), snapshotName(3)}},
		{"snapshot at the end of the log", func(f map[string]string) { f[snapshotName(4)] = snap(4) },
			"4", []string{segment(4), snapshotName(4)}},
		{"newest snapshot damaged", func(f map[string]string) {
			f[snapshotName(2)] = snap(2)
			f[snapshotName(3)] = string(damaged)
		}, "", nil},
		{"wrong LSN in the name", func(f map[string]string) { f[snapshotName(3)] = snap(2) }, "", nil},
		{"unknown name", func(f map[string]string) { f["copy.snapshot"] = snap(3) }, "", nil},
		{"snapshot missing", func(f map[string]string) { delete(f, segment(1)) }, "", nil},
		{"gap after the snapshot", func(f map[string]string) {
			f[snapshotName(1)] = snap(1)
			delete(f, segment(1))
			delete(f, segment(2))
		}, "", nil},
		{"log ends before the snapshot", func(f map[string]string) { f[snapshotName(5)] = snap(5) }, "", nil},
		{"no log", func(f map[string]string) {
			clear(f)
			f[snapshotName(4)] = snap(4)
		}, "", nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			before := maps.Clone(log)
			tt.change(before)
			writeFiles(t, dir, before)
			s, err := Open(dir, Options{})
			if tt.want == nil {
				if err == nil {
					s.Close()
					t.Error("Open succeeded, want an error")
				}
				if after := files(t, dir); !maps.Equal(after, before) {
					t.Errorf("Open changed the files from %q to %q", slices.Sorted(maps.Keys(before)), slices.Sorted(maps.Keys(after)))
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			checkData(t, s, map[string]string{"k": "4", "from": tt.from})
			slices.Sort(tt.want)
			if got := slices.Sorted(maps.Keys(files(t, dir))); !slices.Equal(got, tt.want) {
				t.Errorf("files are %q, want %q", got, tt.want)
			}
		})
	}
}

func TestNegativeSnapshotAfter(t *testing.T) {
	if s, err := Open(t.TempDir(), Options{SnapshotAfter: -1}); err == nil {
		s.Close()
		t.Error("Open accepted a negative SnapshotAfter")
	}
}
