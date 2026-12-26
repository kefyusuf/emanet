package wal

import (
	"bytes"
	"errors"
	"fmt"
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
	l, err := Open(dir)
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
	const writers, perWriter = 8, 25
	l := mustOpen(t, t.TempDir())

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
			path := filepath.Join(dir, segmentName)
			if err := os.WriteFile(path, tt.data, 0o600); err != nil {
				t.Fatal(err)
			}

			l, err := Open(dir)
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
		dir:                             0o700,
		filepath.Join(dir, segmentName): 0o600,
		filepath.Join(dir, lockName):    0o600,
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

// fakeFile is an in-memory segment that can fail and that records calls.
type fakeFile struct {
	data              []byte
	calls             []string
	writeErr, syncErr error
	truncateErr       error
}

func (f *fakeFile) Truncate(size int64) error {
	f.calls = append(f.calls, "truncate")
	if f.truncateErr != nil {
		return f.truncateErr
	}
	f.data = f.data[:size]
	return nil
}

func (f *fakeFile) WriteAt(p []byte, off int64) (int, error) {
	f.calls = append(f.calls, "write")
	f.data = f.data[:off]
	if f.writeErr != nil {
		n := len(p) / 2
		f.data = append(f.data, p[:n]...)
		return n, f.writeErr
	}
	f.data = append(f.data, p...)
	return len(p), nil
}

func (f *fakeFile) ReadAt(p []byte, off int64) (int, error) {
	return bytes.NewReader(f.data).ReadAt(p, off)
}

func (f *fakeFile) Sync() error {
	f.calls = append(f.calls, "sync")
	return f.syncErr
}

func (f *fakeFile) Close() error { return nil }

func TestAppendSyncsAfterEachWrite(t *testing.T) {
	f := &fakeFile{}
	l, err := newLog(f, "fake")
	if err != nil {
		t.Fatal(err)
	}
	mustAppendLog(t, l, "a", "b")
	// The first sync covers records left unsynced by a previous process.
	if want := []string{"sync", "write", "sync", "write", "sync"}; !slices.Equal(f.calls, want) {
		t.Errorf("calls = %q, want %q", f.calls, want)
	}
}

func TestOpenFailsWhenSyncFails(t *testing.T) {
	errDisk := errors.New("disk error")
	if _, err := newLog(&fakeFile{syncErr: errDisk}, "fake"); !errors.Is(err, errDisk) {
		t.Errorf("err = %v, want %v", err, errDisk)
	}
}

func TestAppendFailureStopsLog(t *testing.T) {
	errDisk := errors.New("disk error")
	for name, fail := range map[string]func(*fakeFile){
		"write": func(f *fakeFile) { f.writeErr = errDisk },
		"sync":  func(f *fakeFile) { f.syncErr = errDisk },
	} {
		t.Run(name, func(t *testing.T) {
			f := &fakeFile{}
			l, err := newLog(f, "fake")
			if err != nil {
				t.Fatal(err)
			}
			mustAppendLog(t, l, "acknowledged")

			fail(f)
			if lsn, err := l.Append([]byte("lost")); !errors.Is(err, errDisk) || lsn != 0 {
				t.Fatalf("Append = (%d, %v), want (0, %v)", lsn, err, errDisk)
			}

			// The disk works again, but the log must not touch the file.
			f.writeErr, f.syncErr = nil, nil
			calls := len(f.calls)
			if _, err := l.Append([]byte("later")); !errors.Is(err, errDisk) {
				t.Errorf("later Append: err = %v, want %v", err, errDisk)
			}
			if len(f.calls) != calls {
				t.Errorf("log used the file after a failure: %q", f.calls[calls:])
			}
			if got, want := replay(t, l, 1), []string{"1:acknowledged"}; !slices.Equal(got, want) {
				t.Errorf("records = %q, want %q", got, want)
			}
		})
	}
}
