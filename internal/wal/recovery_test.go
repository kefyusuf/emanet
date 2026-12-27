package wal

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// checkRecovery opens a log whose segment is one intact record followed by
// tail, and checks that exactly tail is removed.
func checkRecovery(t *testing.T, tail []byte) {
	t.Helper()
	dir := t.TempDir()
	first := rawRecord(1, []byte("first"))
	path := filepath.Join(dir, segmentName(1))
	if err := os.WriteFile(path, slices.Concat(first, tail), 0o600); err != nil {
		t.Fatal(err)
	}

	l, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if got := l.RemovedBytes(); got != int64(len(tail)) {
		t.Errorf("RemovedBytes = %d, want %d", got, len(tail))
	}
	if lsn, err := l.Append([]byte("new")); err != nil || lsn != 2 {
		t.Errorf("Append after recovery = (%d, %v), want (2, nil)", lsn, err)
	}
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	l = mustOpen(t, dir)
	if got := l.RemovedBytes(); got != 0 {
		t.Errorf("RemovedBytes after a clean close = %d, want 0", got)
	}
	if got, want := replay(t, l, 1), []string{"1:first", "2:new"}; !slices.Equal(got, want) {
		t.Errorf("records = %q, want %q", got, want)
	}
}

func TestRecoverCutRecord(t *testing.T) {
	last := rawRecord(2, []byte("last"))
	for n := 1; n < len(last); n++ {
		t.Run(fmt.Sprintf("%d bytes left", n), func(t *testing.T) {
			checkRecovery(t, last[:n])
		})
	}
}

func TestRecoverDamagedRecord(t *testing.T) {
	last := rawRecord(2, []byte("last"))
	for i := range last {
		t.Run(fmt.Sprintf("byte %d", i), func(t *testing.T) {
			b := bytes.Clone(last)
			b[i] ^= 1
			checkRecovery(t, b)
		})
	}
}

func TestRecoverOtherTails(t *testing.T) {
	large := rawRecord(2, bytes.Repeat([]byte("x"), maxPayloadSize))
	large[len(large)-1] ^= 1
	olderInPayload := rawRecord(2, append(rawRecord(1, []byte("old")), "more"...))
	sameInPayload := rawRecord(2, append(rawRecord(2, []byte("same")), "more"...))
	impossibleInPayload := rawRecord(2, append(rawRecord(1<<40, []byte("far")), "more"...))
	for name, tail := range map[string][]byte{
		"zeros":                 make([]byte, 4096),
		"payload never written": slices.Concat(rawRecord(2, []byte("last"))[:headerSize], make([]byte, 4)),
		"largest record":        large,
		// A payload may contain bytes that look like an older record.
		"older record in payload":      olderInPayload[:len(olderInPayload)-1],
		"same LSN in payload":          sameInPayload[:len(sameInPayload)-1],
		"impossible record in payload": impossibleInPayload[:len(impossibleInPayload)-1],
	} {
		t.Run(name, func(t *testing.T) { checkRecovery(t, tail) })
	}
}

// A client controls the payload, so it can fill it with valid headers. Each one
// must not cause a read or an allocation of the length it claims.
func TestRecoveryScanDoesNotReadPayloads(t *testing.T) {
	header := rawRecord(1, make([]byte, maxPayloadSize))[:headerSize]
	tail := rawRecord(2, bytes.Repeat(header, 1000))
	tail = tail[:len(tail)-1]
	l := &Log{next: 2}
	if allocs := testing.AllocsPerRun(1, func() {
		if l.durableRecordDamaged(tail) {
			t.Error("durableRecordDamaged = true, want false")
		}
	}); allocs != 0 {
		t.Errorf("scan made %v allocations, want 0", allocs)
	}
}

func TestRecoverySyncsCut(t *testing.T) {
	fs := newFakeFS()
	fs.files[segmentName(1)] = &fakeFile{fs: fs, data: rawRecord(1, nil)[:5]}
	mustNewLog(t, fs, 0)
	if want := []string{"open 1", "truncate", "sync"}; !slices.Equal(fs.calls[:3], want) {
		t.Errorf("first calls = %q, want %q", fs.calls[:3], want)
	}
}

func TestRecoveryFailure(t *testing.T) {
	errDisk := errors.New("disk error")
	for _, call := range []string{"truncate", "sync"} {
		t.Run(call, func(t *testing.T) {
			fs := newFakeFS()
			fs.files[segmentName(1)] = &fakeFile{fs: fs, data: rawRecord(1, nil)[:5]}
			fs.fail = map[string]error{call: errDisk}
			if _, err := newLog(fs, "fake", DefaultSegmentSize, 1); !errors.Is(err, errDisk) {
				t.Errorf("err = %v, want %v", err, errDisk)
			}
		})
	}
}
