package wal

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// twoRecords is a segment size that fits two records with a payload of 1 byte.
const twoRecords = 2 * (headerSize + 1)

func mustOpenSize(t *testing.T, dir string, segmentSize int64) *Log {
	t.Helper()
	l, err := Open(dir, Options{SegmentSize: segmentSize})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { l.Close() })
	return l
}

// records returns encoded records with consecutive LSNs starting at first.
func records(first LSN, payloads ...string) []byte {
	var b []byte
	for i, p := range payloads {
		b = append(b, rawRecord(uint64(first)+uint64(i), []byte(p))...)
	}
	return b
}

func writeFiles(t *testing.T, dir string, files map[string][]byte) {
	t.Helper()
	for name, data := range files {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// segmentFiles returns the contents of the segment files in dir.
func segmentFiles(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, "*.wal"))
	if err != nil {
		t.Fatal(err)
	}
	files := map[string][]byte{}
	for _, p := range paths {
		data, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		files[filepath.Base(p)] = data
	}
	return files
}

func checkFiles(t *testing.T, dir string, want map[string][]byte) {
	t.Helper()
	got := segmentFiles(t, dir)
	for name := range got {
		if _, ok := want[name]; !ok {
			t.Errorf("unexpected segment %s", name)
		}
	}
	for name, data := range want {
		if g, ok := got[name]; !ok || !bytes.Equal(g, data) {
			t.Errorf("%s has %d bytes (exists: %v), want %d other bytes", name, len(g), ok, len(data))
		}
	}
}

func TestSegments(t *testing.T) {
	dir := t.TempDir()
	l := mustOpenSize(t, dir, twoRecords)
	mustAppendLog(t, l, "a", "b") // Exactly fills the first segment.
	checkFiles(t, dir, map[string][]byte{segmentName(1): records(1, "a", "b")})

	mustAppendLog(t, l, "c", "too large for a segment", "e")
	files := map[string][]byte{
		segmentName(1): records(1, "a", "b"),
		segmentName(3): records(3, "c"),
		segmentName(4): records(4, "too large for a segment"),
		segmentName(5): records(5, "e"),
	}
	checkFiles(t, dir, files)
	all := []string{"1:a", "2:b", "3:c", "4:too large for a segment", "5:e"}
	if got := replay(t, l, 1); !slices.Equal(got, all) {
		t.Errorf("records = %q, want %q", got, all)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	l = mustOpenSize(t, dir, twoRecords)
	checkFiles(t, dir, files)
	mustAppendLog(t, l, "f", "g") // f still fits into the last segment.
	files[segmentName(5)] = records(5, "e", "f")
	files[segmentName(7)] = records(7, "g")
	checkFiles(t, dir, files)
	all = append(all, "6:f", "7:g")
	for from := range LSN(9) {
		want := all[min(max(from, 1)-1, 7):]
		if got := replay(t, l, from); !slices.Equal(got, want) {
			t.Errorf("Replay(%d) = %q, want %q", from, got, want)
		}
	}
}

func TestLargeFirstRecordUsesFirstSegment(t *testing.T) {
	dir := t.TempDir()
	mustAppendLog(t, mustOpenSize(t, dir, 1), "a")
	checkFiles(t, dir, map[string][]byte{segmentName(1): records(1, "a")})
}

func TestTooLargePayloadAddsNoSegment(t *testing.T) {
	dir := t.TempDir()
	l := mustOpenSize(t, dir, 1)
	mustAppendLog(t, l, "a")
	if _, err := l.Append(make([]byte, maxPayloadSize+1)); !errors.Is(err, errTooLarge) {
		t.Fatalf("err = %v, want errTooLarge", err)
	}
	checkFiles(t, dir, map[string][]byte{segmentName(1): records(1, "a")})
}

// A log from before segments were limited, or a lower limit, leaves a last
// segment that is already too large.
func TestOversizedLastSegment(t *testing.T) {
	dir := t.TempDir()
	writeFiles(t, dir, map[string][]byte{segmentName(1): records(1, "a", "b", "c", "d")})
	mustAppendLog(t, mustOpenSize(t, dir, twoRecords), "e")
	checkFiles(t, dir, map[string][]byte{
		segmentName(1): records(1, "a", "b", "c", "d"),
		segmentName(5): records(5, "e"),
	})
}

func TestNegativeSegmentSize(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "wal")
	if l, err := Open(dir, Options{SegmentSize: -1}); err == nil {
		l.Close()
		t.Error("Open accepted a negative segment size")
	}
}

// The new file must be listed durably in the directory before a record in it
// is acknowledged.
func TestNewSegmentOrder(t *testing.T) {
	fs := newFakeFS()
	l := mustNewLog(t, fs, 1)
	mustAppendLog(t, l, "a")
	fs.calls = nil
	mustAppendLog(t, l, "b")
	if want := []string{"create 2", "syncdir fake", "write", "sync"}; !slices.Equal(fs.calls, want) {
		t.Errorf("calls = %q, want %q", fs.calls, want)
	}
}

func TestReplaySkipsOlderSegments(t *testing.T) {
	fs := newFakeFS()
	l := mustNewLog(t, fs, twoRecords)
	mustAppendLog(t, l, "a", "b", "c", "d", "e")
	if got, want := replay(t, l, 4), []string{"4:d", "5:e"}; !slices.Equal(got, want) {
		t.Errorf("Replay(4) = %q, want %q", got, want)
	}
	for first, wantRead := range map[LSN]bool{1: false, 3: true, 5: true} {
		if got := fs.files[segmentName(first)].reads > 0; got != wantRead {
			t.Errorf("segment %d was read: %v, want %v", first, got, wantRead)
		}
	}
}

// Replay reads the segments that existed when it was called, while Append adds
// more.
func TestReplayDuringNewSegments(t *testing.T) {
	l := mustOpenSize(t, t.TempDir(), 1)
	mustAppendLog(t, l, "a", "b")
	var got []LSN
	err := l.Replay(1, func(lsn LSN, _ []byte) error {
		got = append(got, lsn)
		_, err := l.Append([]byte("new"))
		return err
	})
	if err != nil || !slices.Equal(got, []LSN{1, 2}) {
		t.Errorf("Replay read %v with error %v, want LSNs 1 and 2", got, err)
	}
}

func TestCloseDuringReplayOfSegments(t *testing.T) {
	l := mustOpenSize(t, t.TempDir(), 1)
	mustAppendLog(t, l, "a", "b", "c")
	calls := 0
	err := l.Replay(1, func(LSN, []byte) error {
		calls++
		return l.Close()
	})
	if !errors.Is(err, ErrClosed) || calls != 1 {
		t.Errorf("err = %v after %d calls, want ErrClosed after 1", err, calls)
	}
}

func TestCloseClosesAllSegments(t *testing.T) {
	fs := newFakeFS()
	l := mustNewLog(t, fs, 1)
	mustAppendLog(t, l, "a", "b", "c")
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	for name, f := range fs.files {
		if !f.closed {
			t.Errorf("%s is still open", name)
		}
	}
}

// A crash can stop the log at any point after it created a segment.
func TestRecoverLastSegment(t *testing.T) {
	record := records(3, "c")
	damaged := bytes.Clone(record)
	damaged[len(damaged)-1] ^= 1
	tails := map[string][]byte{"damaged": damaged, "zeros": make([]byte, 100)}
	for n := range record {
		tails[fmt.Sprintf("%d bytes", n)] = record[:n]
	}
	for name, tail := range tails {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			writeFiles(t, dir, map[string][]byte{
				segmentName(1): records(1, "a", "b"),
				segmentName(3): tail,
			})
			l := mustOpenSize(t, dir, twoRecords)
			if got := l.RemovedBytes(); got != int64(len(tail)) {
				t.Errorf("RemovedBytes = %d, want %d", got, len(tail))
			}
			mustAppendLog(t, l, "new")
			checkFiles(t, dir, map[string][]byte{
				segmentName(1): records(1, "a", "b"),
				segmentName(3): records(3, "new"),
			})
		})
	}
}

func TestOpenRefusesDamagedSegments(t *testing.T) {
	intact := func() map[string][]byte {
		return map[string][]byte{
			segmentName(1): records(1, "a", "b"),
			segmentName(3): records(3, "c", "d"),
			// An incomplete record, which Open may only remove if the rest of
			// the log is intact.
			segmentName(5): records(5, "e", "f")[:headerSize+5],
		}
	}
	const recordSize = headerSize + 1
	tests := []struct {
		name   string
		damage func(files map[string][]byte)
		want   string // Part of the error.
	}{
		{"flipped byte", func(f map[string][]byte) { f[segmentName(3)][2*recordSize-1] ^= 1 },
			fmt.Sprintf("%s at offset %d", segmentName(3), recordSize)},
		{"cut record", func(f map[string][]byte) { f[segmentName(3)] = f[segmentName(3)][:2*recordSize-1] },
			fmt.Sprintf("%s at offset %d", segmentName(3), recordSize)},
		{"extra bytes", func(f map[string][]byte) { f[segmentName(1)] = append(f[segmentName(1)], 0) },
			fmt.Sprintf("%s at offset %d", segmentName(1), 2*recordSize)},
		{"cut between records", func(f map[string][]byte) { f[segmentName(3)] = f[segmentName(3)][:recordSize] },
			segmentName(5) + ": first LSN is 5, want 4"},
		{"empty older segment", func(f map[string][]byte) { f[segmentName(3)] = nil },
			segmentName(5) + ": first LSN is 5, want 3"},
		{"missing first segment", func(f map[string][]byte) { delete(f, segmentName(1)) },
			segmentName(3) + ": first LSN is 3, want 1"},
		{"missing middle segment", func(f map[string][]byte) { delete(f, segmentName(3)) },
			segmentName(5) + ": first LSN is 5, want 3"},
		{"overlapping segment", func(f map[string][]byte) { f[segmentName(2)] = records(2, "b") },
			segmentName(2) + ": first LSN is 2, want 3"},
		{"wrong records in last segment", func(f map[string][]byte) { f[segmentName(5)] = records(6, "f") },
			segmentName(5) + " at offset 0"},
		{"short name", func(f map[string][]byte) { f["7.wal"] = nil }, "7.wal"},
		{"LSN 0", func(f map[string][]byte) { f[segmentName(0)] = nil }, segmentName(0)},
		{"unknown name", func(f map[string][]byte) { f["copy.wal"] = nil }, "copy.wal"},
		{"number too large", func(f map[string][]byte) { f["99999999999999999999.wal"] = nil }, "99999999999999999999.wal"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			files := intact()
			tt.damage(files)
			writeFiles(t, dir, files)
			l, err := Open(dir, Options{})
			if err == nil {
				l.Close()
				t.Fatal("Open succeeded, want an error")
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error %q does not contain %q", err, tt.want)
			}
			checkFiles(t, dir, files)
		})
	}

	// Without damage, the same files open, whatever else is in the directory.
	dir := t.TempDir()
	writeFiles(t, dir, intact())
	writeFiles(t, dir, map[string][]byte{"notes.txt": nil})
	if got, want := replay(t, mustOpen(t, dir), 1), []string{"1:a", "2:b", "3:c", "4:d", "5:e"}; !slices.Equal(got, want) {
		t.Errorf("records = %q, want %q", got, want)
	}
}
