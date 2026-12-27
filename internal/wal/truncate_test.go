package wal

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
)

func startAt(lsn LSN) func() (LSN, error) {
	return func() (LSN, error) { return lsn, nil }
}

func TestTruncateBefore(t *testing.T) {
	// Segments start at LSN 1, 3, and 5.
	for lsn, wantFirst := range map[LSN]LSN{0: 1, 1: 1, 2: 1, 3: 3, 4: 3, 5: 5, 6: 5, 100: 5} {
		t.Run(fmt.Sprint(lsn), func(t *testing.T) {
			dir := t.TempDir()
			l := mustOpenSize(t, dir, twoRecords)
			mustAppendLog(t, l, "a", "b", "c", "d", "e")
			if err := l.TruncateBefore(lsn); err != nil {
				t.Fatal(err)
			}
			var want []string
			files := map[string][]byte{}
			for first, payloads := range map[LSN][]string{1: {"a", "b"}, 3: {"c", "d"}, 5: {"e"}} {
				if first >= wantFirst {
					files[segmentName(first)] = records(first, payloads...)
				}
			}
			checkFiles(t, dir, files)
			for i, p := range []string{"a", "b", "c", "d", "e", "f"} {
				if LSN(i+1) >= wantFirst {
					want = append(want, fmt.Sprintf("%d:%s", i+1, p))
				}
			}
			mustAppendLog(t, l, "f")
			if got := replay(t, l, wantFirst); !slices.Equal(got, want) {
				t.Errorf("records = %q, want %q", got, want)
			}
			if wantFirst > 1 {
				if err := l.Replay(wantFirst-1, nil); !errors.Is(err, ErrDeleted) {
					t.Errorf("Replay of deleted records: err = %v, want ErrDeleted", err)
				}
			}
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}
			if err := l.TruncateBefore(1); !errors.Is(err, ErrClosed) {
				t.Errorf("TruncateBefore after Close: err = %v, want ErrClosed", err)
			}

			l, err := Open(dir, Options{Start: startAt(wantFirst)})
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()
			if got := replay(t, l, wantFirst); !slices.Equal(got, want) {
				t.Errorf("records after reopening = %q, want %q", got, want)
			}
		})
	}
}

func TestTruncateDuringReplay(t *testing.T) {
	l := mustOpenSize(t, t.TempDir(), 1)
	mustAppendLog(t, l, "a", "b", "c")
	err := l.Replay(1, func(LSN, []byte) error { return l.TruncateBefore(3) })
	if !errors.Is(err, ErrDeleted) {
		t.Errorf("err = %v, want ErrDeleted", err)
	}
}

func TestConcurrentTruncate(t *testing.T) {
	l := mustOpenSize(t, t.TempDir(), twoRecords)
	mustAppendLog(t, l, "a")
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 100 {
			lsn, err := l.Append([]byte("x"))
			if err == nil {
				err = l.TruncateBefore(lsn)
			}
			if err != nil {
				t.Error(err)
			}
		}
	})
	wg.Go(func() {
		for from := LSN(1); from < 100; from++ {
			want := from
			err := l.Replay(from, func(lsn LSN, _ []byte) error {
				if lsn != want {
					t.Errorf("Replay(%d) read LSN %d, want %d", from, lsn, want)
				}
				want++
				return nil
			})
			if err != nil && !errors.Is(err, ErrDeleted) {
				t.Error(err)
			}
		}
	})
	wg.Wait()
}

// A failed deletion must not affect the log. The next Open finishes it.
func TestTruncateFailure(t *testing.T) {
	errDisk := errors.New("disk error")
	fs := newFakeFS()
	l := mustNewLog(t, fs, 1)
	mustAppendLog(t, l, "a", "b", "c")
	fs.fail = map[string]error{"remove": errDisk}
	if err := l.TruncateBefore(3); !errors.Is(err, errDisk) {
		t.Fatalf("err = %v, want %v", err, errDisk)
	}
	mustAppendLog(t, l, "d")
	if got, want := replay(t, l, 3), []string{"3:c", "4:d"}; !slices.Equal(got, want) {
		t.Errorf("records = %q, want %q", got, want)
	}
	l.Close()

	// Open does not need the deletion either, but reports the error.
	l, err := newLog(fs, "fake", 1, 3)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.CleanupError(); !errors.Is(err, errDisk) {
		t.Errorf("CleanupError = %v, want %v", err, errDisk)
	}
	if got, want := replay(t, l, 3), []string{"3:c", "4:d"}; !slices.Equal(got, want) {
		t.Errorf("records after reopening = %q, want %q", got, want)
	}
	l.Close()

	fs.fail, fs.calls = nil, nil
	l, err = newLog(fs, "fake", 1, 3)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.CleanupError(); err != nil {
		t.Errorf("CleanupError = %v, want nil", err)
	}
	// Before the directory is synced, the snapshot that replaces the segments
	// may not be durable.
	want := []string{"open 3", "open 4", "sync", "syncdir fake", "syncdir .", "remove 1", "remove 2"}
	if !slices.Equal(fs.calls, want) {
		t.Errorf("calls = %q, want %q", fs.calls, want)
	}
}

func TestOpenAtStart(t *testing.T) {
	a, b, c := records(1, "a", "b"), records(3, "c", "d"), records(5, "e")
	torn := records(6, "f")[:headerSize]
	tests := []struct {
		name  string
		files map[LSN][]byte
		start LSN
		first LSN    // First segment that is left.
		want  string // Part of the error, if any.
	}{
		{"all covered", map[LSN][]byte{1: a, 3: b, 5: c}, 6, 5, ""},
		{"inside a segment", map[LSN][]byte{1: a, 3: b, 5: c}, 4, 3, ""},
		{"empty last segment", map[LSN][]byte{1: a, 3: nil}, 3, 3, ""},
		// Deletions may reach the disk in any order.
		{"gap in old segments", map[LSN][]byte{1: a, 5: c}, 5, 5, ""},
		{"damaged old segment", map[LSN][]byte{1: a[:5], 3: b, 5: c}, 3, 3, ""},
		{"needed segment missing", map[LSN][]byte{1: a, 5: c}, 4, 0, segmentName(5) + ": first LSN is 5, want 3"},
		{"log starts too late", map[LSN][]byte{3: b, 5: c}, 2, 0, segmentName(3) + ": first LSN is 3, want 2"},
		{"log ends too early", map[LSN][]byte{1: a, 3: b}, 6, 0, segmentName(3) + ": log ends before LSN 5, want at least LSN 5"},
		// Repairing this would remove a record that was already in use.
		{"covered record damaged", map[LSN][]byte{1: a, 3: b, 5: slices.Concat(c, torn)}, 7, 0, segmentName(5) + ": log ends before LSN 6"},
		{"no segments", nil, 2, 0, "no segments"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			files := map[string][]byte{}
			for first, data := range tt.files {
				files[segmentName(first)] = data
			}
			writeFiles(t, dir, files)
			l, err := Open(dir, Options{Start: startAt(tt.start)})
			if err == nil {
				defer l.Close()
			}
			if tt.want != "" {
				if err == nil || !strings.Contains(err.Error(), tt.want) {
					t.Errorf("err = %v, want one with %q", err, tt.want)
				}
				checkFiles(t, dir, files)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			for first := range tt.files {
				if first < tt.first {
					delete(files, segmentName(first))
				}
			}
			checkFiles(t, dir, files)
			if err := l.Replay(tt.start, func(LSN, []byte) error { return nil }); err != nil {
				t.Error(err)
			}
		})
	}
}

func TestStartAtZero(t *testing.T) {
	dir := t.TempDir()
	if l, err := Open(dir, Options{Start: startAt(0)}); err == nil {
		l.Close()
		t.Error("Open accepted LSN 0")
	}
	checkFiles(t, dir, nil)
}

func TestStartRunsUnderLock(t *testing.T) {
	dir := t.TempDir()
	errStart := errors.New("start failed")
	_, err := Open(dir, Options{Start: func() (LSN, error) {
		if l, err := Open(dir, Options{}); !errors.Is(err, ErrLocked) {
			if err == nil {
				l.Close()
			}
			t.Errorf("Open during Start: err = %v, want ErrLocked", err)
		}
		return 0, errStart
	}})
	if !errors.Is(err, errStart) {
		t.Errorf("err = %v, want %v", err, errStart)
	}
	mustOpen(t, dir) // The lock was released.
}
