package wal

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
)

func mustOpen(t *testing.T, dir string) *Log {
	t.Helper()
	l, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { l.Close() })
	return l
}

func mustAppendLog(t *testing.T, l *Log, payloads ...string) {
	t.Helper()
	for _, p := range payloads {
		if _, err := l.Append([]byte(p)); err != nil {
			t.Fatalf("Append(%q): %v", p, err)
		}
	}
}

// replay returns the records as "LSN:payload".
func replay(t *testing.T, l *Log, from LSN) []string {
	t.Helper()
	var got []string
	err := l.Replay(from, func(lsn LSN, p []byte) error {
		got = append(got, fmt.Sprintf("%d:%s", lsn, p))
		return nil
	})
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	return got
}

func TestLogReopen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "wal")
	l := mustOpen(t, dir)
	if got := replay(t, l, 1); len(got) != 0 {
		t.Errorf("new log has records: %q", got)
	}
	mustAppendLog(t, l, "a", "", "c")
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	l = mustOpen(t, dir)
	lsn, err := l.Append([]byte("d"))
	if err != nil || lsn != 4 {
		t.Fatalf("Append after reopen = (%d, %v), want (4, nil)", lsn, err)
	}
	if got, want := replay(t, l, 1), []string{"1:a", "2:", "3:c", "4:d"}; !slices.Equal(got, want) {
		t.Errorf("records = %q, want %q", got, want)
	}
}

func TestLogReplayFrom(t *testing.T) {
	l := mustOpen(t, t.TempDir())
	mustAppendLog(t, l, "a", "b", "c")
	for from, want := range map[LSN][]string{
		0: {"1:a", "2:b", "3:c"},
		2: {"2:b", "3:c"},
		4: nil,
	} {
		if got := replay(t, l, from); !slices.Equal(got, want) {
			t.Errorf("Replay(%d) = %q, want %q", from, got, want)
		}
	}
}

func TestLogReplayStopsOnError(t *testing.T) {
	l := mustOpen(t, t.TempDir())
	mustAppendLog(t, l, "a", "b", "c")
	errStop := errors.New("stop")
	calls := 0
	err := l.Replay(1, func(LSN, []byte) error {
		calls++
		if calls == 2 {
			return errStop
		}
		return nil
	})
	if err != errStop || calls != 2 {
		t.Errorf("err = %v after %d calls, want %v after 2", err, calls, errStop)
	}
}

func TestLogConcurrent(t *testing.T) {
	t.Run("one segment", func(t *testing.T) { testLogConcurrent(t, DefaultSegmentSize) })
	t.Run("many segments", func(t *testing.T) { testLogConcurrent(t, twoRecords) })
}

func testLogConcurrent(t *testing.T, segmentSize int64) {
	const writers, perWriter = 8, 25
	l := mustOpenSize(t, t.TempDir(), segmentSize)

	acked := make([]map[LSN]string, writers)
	var wg sync.WaitGroup
	for w := range writers {
		acked[w] = map[LSN]string{}
		wg.Go(func() {
			for i := range perWriter {
				p := fmt.Sprintf("%d-%d", w, i)
				lsn, err := l.Append([]byte(p))
				if err != nil {
					t.Errorf("Append: %v", err)
					return
				}
				acked[w][lsn] = p
			}
		})
	}
	wg.Go(func() {
		for range 20 {
			if err := l.Replay(1, func(LSN, []byte) error { return nil }); err != nil {
				t.Errorf("Replay: %v", err)
			}
		}
	})
	wg.Wait()

	stored := map[LSN]string{}
	if err := l.Replay(1, func(lsn LSN, p []byte) error {
		stored[lsn] = string(p)
		return nil
	}); err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if len(stored) != writers*perWriter {
		t.Errorf("stored %d records, want %d", len(stored), writers*perWriter)
	}
	for _, m := range acked {
		for lsn, p := range m {
			if stored[lsn] != p {
				t.Errorf("LSN %d = %q, want %q", lsn, stored[lsn], p)
			}
		}
	}
}

func TestLogTooLarge(t *testing.T) {
	l := mustOpen(t, t.TempDir())
	if _, err := l.Append(make([]byte, maxPayloadSize+1)); !errors.Is(err, errTooLarge) {
		t.Fatalf("err = %v, want errTooLarge", err)
	}
	if lsn, err := l.Append([]byte("ok")); err != nil || lsn != 1 {
		t.Errorf("next Append = (%d, %v), want (1, nil)", lsn, err)
	}
}

func TestLogClosed(t *testing.T) {
	l := mustOpen(t, t.TempDir())
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := l.Append(nil); !errors.Is(err, ErrClosed) {
		t.Errorf("Append: err = %v, want ErrClosed", err)
	}
	if err := l.Replay(1, nil); !errors.Is(err, ErrClosed) {
		t.Errorf("Replay: err = %v, want ErrClosed", err)
	}
	if err := l.Close(); !errors.Is(err, ErrClosed) {
		t.Errorf("Close: err = %v, want ErrClosed", err)
	}
}

// Close must not wait for a running Replay, because fn itself may call Close.
func TestLogCloseDuringReplay(t *testing.T) {
	l := mustOpen(t, t.TempDir())
	// Use more data than Replay buffers, so it has to read again after Close.
	big := strings.Repeat("x", 100<<10)
	mustAppendLog(t, l, big, big, big)

	err := l.Replay(1, func(lsn LSN, _ []byte) error {
		if lsn == 1 {
			return l.Close()
		}
		return nil
	})
	if !errors.Is(err, ErrClosed) {
		t.Errorf("err = %v, want ErrClosed", err)
	}
}

func TestOpenRefusesDamagedLog(t *testing.T) {
	first := rawRecord(1, []byte("first"))
	second := rawRecord(2, []byte("second"))
	flipped := bytes.Clone(second)
	flipped[len(flipped)-1] ^= 1
	badLength := bytes.Clone(second)
	badLength[0] ^= 1

	tests := []struct {
		name    string
		data    []byte
		wantErr error
		offset  int
	}{
		{"damaged middle record", slices.Concat(first, flipped, rawRecord(3, nil)), errCorrupt, len(first)},
		{"damaged length before a later record", slices.Concat(first, badLength, rawRecord(3, nil)), errCorrupt, len(first)},
		{"cut record before a later record", slices.Concat(first, rawRecord(2, make([]byte, 50))[:30], rawRecord(3, nil)), errTruncated, len(first)},
		{"damaged record before a cut record", slices.Concat(first, flipped, rawRecord(3, []byte("third"))[:headerSize]), errCorrupt, len(first)},
		{"damage larger than one record", slices.Concat(first, make([]byte, maxRecordSize+1)), errCorrupt, len(first)},
		{"LSN gap", slices.Concat(first, rawRecord(3, nil)), errCorrupt, len(first)},
		{"repeated LSN", slices.Concat(first, first), errCorrupt, len(first)},
		{"wrong first LSN", second, errCorrupt, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, segmentName(1))
			if err := os.WriteFile(path, tt.data, 0o600); err != nil {
				t.Fatal(err)
			}

			l, err := Open(dir, Options{})
			if err == nil {
				l.Close()
			}
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if want := fmt.Sprintf("%s at offset %d", path, tt.offset); !strings.Contains(err.Error(), want) {
				t.Errorf("error %q does not contain %q", err, want)
			}
			if after, err := os.ReadFile(path); err != nil || !bytes.Equal(after, tt.data) {
				t.Errorf("Open modified the segment (read error: %v)", err)
			}
		})
	}
}

func TestOpenPermissions(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows does not use Unix permissions")
	}
	dir := filepath.Join(t.TempDir(), "wal")
	mustOpen(t, dir)
	for path, want := range map[string]os.FileMode{
		dir:                                0o700,
		filepath.Join(dir, segmentName(1)): 0o600,
		filepath.Join(dir, lockName):       0o600,
	} {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if got := info.Mode().Perm(); got != want {
			t.Errorf("%s: mode %o, want %o", path, got, want)
		}
	}
}

// fakeFS is an in-memory directory. It records calls and can make them fail.
type fakeFS struct {
	files map[string]*fakeFile
	mu    sync.Mutex // Guards calls and fail when a log syncs in the background.
	calls []string
	fail  map[string]error // Keyed by the first word of the call.
}

func newFakeFS() *fakeFS { return &fakeFS{files: map[string]*fakeFile{}} }

func (fs *fakeFS) call(name string) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.calls = append(fs.calls, name)
	word, _, _ := strings.Cut(name, " ")
	return fs.fail[word]
}

func (fs *fakeFS) list(string) ([]string, error) {
	return slices.Collect(maps.Keys(fs.files)), nil // In random order.
}

func (fs *fakeFS) open(path string, flag int) (segmentFile, error) {
	name := filepath.Base(path)
	verb := "open"
	if flag&os.O_CREATE != 0 {
		verb = "create"
		if flag&os.O_EXCL == 0 {
			return nil, errors.New("segment created without O_EXCL")
		}
	}
	if err := fs.call(verb + " " + strings.TrimLeft(strings.TrimSuffix(name, ".wal"), "0")); err != nil {
		return nil, err
	}
	f, ok := fs.files[name]
	switch {
	case verb == "create" && ok:
		return nil, os.ErrExist
	case verb == "open" && !ok:
		return nil, os.ErrNotExist
	case !ok:
		f = &fakeFile{fs: fs}
		fs.files[name] = f
	}
	f.closed = false
	return f, nil
}

func (fs *fakeFS) remove(path string) error {
	name := filepath.Base(path)
	if err := fs.call("remove " + strings.TrimLeft(strings.TrimSuffix(name, ".wal"), "0")); err != nil {
		return err
	}
	if !fs.files[name].closed {
		return errors.New("Windows cannot delete an open file")
	}
	delete(fs.files, name)
	return nil
}

func (fs *fakeFS) syncDir(dir string) error { return fs.call("syncdir " + dir) }

// fakeFile is an in-memory segment in a fakeFS.
type fakeFile struct {
	fs     *fakeFS
	data   []byte
	closed bool
	reads  int
}

func (f *fakeFile) Truncate(size int64) error {
	if err := f.fs.call("truncate"); err != nil {
		return err
	}
	f.data = f.data[:size]
	return nil
}

func (f *fakeFile) WriteAt(p []byte, off int64) (int, error) {
	f.data = f.data[:off]
	if err := f.fs.call("write"); err != nil {
		n := len(p) / 2
		f.data = append(f.data, p[:n]...)
		return n, err
	}
	f.data = append(f.data, p...)
	return len(p), nil
}

func (f *fakeFile) ReadAt(p []byte, off int64) (int, error) {
	f.reads++
	return bytes.NewReader(f.data).ReadAt(p, off)
}

func (f *fakeFile) Sync() error { return f.fs.call("sync") }

func (f *fakeFile) Close() error {
	f.closed = true
	return nil
}

// mustNewLog opens a log in fs. A segmentSize of 0 means the default.
func mustNewLog(t *testing.T, fs *fakeFS, segmentSize int64) *Log {
	t.Helper()
	if segmentSize == 0 {
		segmentSize = DefaultSegmentSize
	}
	l, err := newLog(fs, "fake", segmentSize, 1)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func TestAppendSyncsAfterEachWrite(t *testing.T) {
	fs := newFakeFS()
	l := mustNewLog(t, fs, 0)
	mustAppendLog(t, l, "a", "b")
	// The first sync covers records left unsynced by a previous process.
	want := []string{"create 1", "sync", "syncdir fake", "syncdir .", "write", "sync", "write", "sync"}
	if !slices.Equal(fs.calls, want) {
		t.Errorf("calls = %q, want %q", fs.calls, want)
	}
}

func TestOpenFailure(t *testing.T) {
	errDisk := errors.New("disk error")
	for _, call := range []string{"open", "sync", "syncdir"} {
		t.Run(call, func(t *testing.T) {
			fs := newFakeFS()
			l := mustNewLog(t, fs, 1)
			mustAppendLog(t, l, "a", "b")
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}
			fs.fail = map[string]error{call: errDisk}
			if _, err := newLog(fs, "fake", 1, 1); !errors.Is(err, errDisk) {
				t.Errorf("err = %v, want %v", err, errDisk)
			}
			for name, f := range fs.files {
				if !f.closed {
					t.Errorf("%s is still open", name)
				}
			}
		})
	}
}

func TestAppendFailureStopsLog(t *testing.T) {
	errDisk := errors.New("disk error")
	for _, tt := range []struct {
		call        string
		segmentSize int64
	}{
		{"write", 0},
		{"sync", 0},
		// These need the second record to start a new segment.
		{"create", 1},
		{"syncdir", 1},
	} {
		t.Run(tt.call, func(t *testing.T) {
			fs := newFakeFS()
			l := mustNewLog(t, fs, tt.segmentSize)
			mustAppendLog(t, l, "acknowledged")

			fs.fail = map[string]error{tt.call: errDisk}
			if lsn, err := l.Append([]byte("lost")); !errors.Is(err, errDisk) || lsn != 0 {
				t.Fatalf("Append = (%d, %v), want (0, %v)", lsn, err, errDisk)
			}

			// The disk works again, but the log must not touch it.
			fs.fail = nil
			calls := len(fs.calls)
			if _, err := l.Append([]byte("later")); !errors.Is(err, errDisk) {
				t.Errorf("later Append: err = %v, want %v", err, errDisk)
			}
			if len(fs.calls) != calls {
				t.Errorf("log used the disk after a failure: %q", fs.calls[calls:])
			}
			if got, want := replay(t, l, 1), []string{"1:acknowledged"}; !slices.Equal(got, want) {
				t.Errorf("records = %q, want %q", got, want)
			}

			// What the failure left behind must not stop the next Open.
			l.Close()
			l = mustNewLog(t, fs, tt.segmentSize)
			mustAppendLog(t, l, "after")
			if got := replay(t, l, 1); got[0] != "1:acknowledged" || !strings.HasSuffix(got[len(got)-1], ":after") {
				t.Errorf("records after reopening = %q", got)
			}
		})
	}
}
