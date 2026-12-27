package wal

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func mustNewIntervalLog(t *testing.T, fs *fakeFS, segmentSize int64) *Log {
	t.Helper()
	l := mustNewLog(t, fs, segmentSize)
	l.syncInterval = time.Second
	fs.calls = nil
	return l
}

func checkCalls(t *testing.T, fs *fakeFS, want ...string) {
	t.Helper()
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if !slices.Equal(fs.calls, want) {
		t.Errorf("calls = %q, want %q", fs.calls, want)
	}
	fs.calls = nil
}

func TestSyncInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fs := newFakeFS()
		l := mustNewIntervalLog(t, fs, 0)
		mustAppendLog(t, l, "a")
		time.Sleep(time.Second - time.Nanosecond)
		synctest.Wait()
		mustAppendLog(t, l, "b")
		checkCalls(t, fs, "write", "write")
		time.Sleep(time.Nanosecond) // The interval starts with the first unsynced record.
		synctest.Wait()
		checkCalls(t, fs, "sync")

		time.Sleep(time.Hour) // Without new records there is nothing to sync.
		synctest.Wait()
		checkCalls(t, fs)

		mustAppendLog(t, l, "c")
		time.Sleep(time.Second)
		synctest.Wait()
		checkCalls(t, fs, "write", "sync")

		mustAppendLog(t, l, "d")
		if err := l.Sync(); err != nil {
			t.Fatal(err)
		}
		if err := l.Sync(); err != nil {
			t.Fatal(err)
		}
		checkCalls(t, fs, "write", "sync")

		mustAppendLog(t, l, "e")
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		checkCalls(t, fs, "write", "sync")
		time.Sleep(time.Hour)
		synctest.Wait()
		checkCalls(t, fs)
		if err := l.Sync(); !errors.Is(err, ErrClosed) {
			t.Errorf("Sync after Close: err = %v, want ErrClosed", err)
		}
	})
}

func TestSyncIntervalNewSegment(t *testing.T) {
	fs := newFakeFS()
	l := mustNewIntervalLog(t, fs, twoRecords)
	mustAppendLog(t, l, "a", "b", "c")
	checkCalls(t, fs, "write", "write", "sync", "create 3", "syncdir fake", "write")
	l.Close()
}

// Recovery relies on both limits.
func TestUnsyncedLimits(t *testing.T) {
	t.Run("records", func(t *testing.T) {
		fs := newFakeFS()
		l := mustNewIntervalLog(t, fs, 0)
		for range maxUnsynced + 1 {
			mustAppendLog(t, l, "")
		}
		if slices.Contains(fs.calls, "sync") {
			t.Error("the log synced too early")
		}
		mustAppendLog(t, l, "")
		if want := []string{"sync", "write"}; !slices.Equal(fs.calls[len(fs.calls)-2:], want) {
			t.Errorf("last calls = %q, want %q", fs.calls[len(fs.calls)-2:], want)
		}
		l.Close()
	})
	t.Run("bytes", func(t *testing.T) {
		fs := newFakeFS()
		l := mustNewIntervalLog(t, fs, 0)
		half := strings.Repeat("x", maxRecordSize/2-headerSize)
		mustAppendLog(t, l, half, half)
		checkCalls(t, fs, "write", "write")
		mustAppendLog(t, l, "")
		checkCalls(t, fs, "sync", "write")
		mustAppendLog(t, l, strings.Repeat("x", maxPayloadSize))
		checkCalls(t, fs, "sync", "write")
		l.Close()
	})
}

func TestBackgroundSyncFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		errDisk := errors.New("disk error")
		fs := newFakeFS()
		l := mustNewIntervalLog(t, fs, 0)
		fs.fail = map[string]error{"sync": errDisk}
		mustAppendLog(t, l, "a") // Does not sync yet.
		time.Sleep(time.Second)
		synctest.Wait()
		fs.fail, fs.calls = nil, nil

		if _, err := l.Append(nil); !errors.Is(err, errDisk) {
			t.Errorf("Append: err = %v, want %v", err, errDisk)
		}
		if err := l.Sync(); !errors.Is(err, errDisk) {
			t.Errorf("Sync: err = %v, want %v", err, errDisk)
		}
		// Close is the last chance to report it.
		if err := l.Close(); !errors.Is(err, errDisk) {
			t.Errorf("Close: err = %v, want %v", err, errDisk)
		}
		checkCalls(t, fs) // A failed sync is not repeated.
	})
}

func TestForcedSyncFailure(t *testing.T) {
	errDisk := errors.New("disk error")
	for name, cause := range map[string]func(*Log) error{
		"sync":  func(l *Log) error { return l.Sync() },
		"close": func(l *Log) error { return l.Close() },
		"limit": func(l *Log) error {
			l.unsynced = maxUnsynced + 1
			_, err := l.Append(nil)
			return err
		},
		"new segment": func(l *Log) error { _, err := l.Append(make([]byte, 100)); return err },
	} {
		t.Run(name, func(t *testing.T) {
			fs := newFakeFS()
			l := mustNewIntervalLog(t, fs, twoRecords)
			mustAppendLog(t, l, "a")
			fs.fail = map[string]error{"sync": errDisk}
			if err := cause(l); !errors.Is(err, errDisk) {
				t.Errorf("err = %v, want %v", err, errDisk)
			}
			checkCalls(t, fs, "write", "sync")
			if _, err := l.Append(nil); err == nil {
				t.Error("Append succeeded after a failed sync")
			}
			// Record 1 was acknowledged and may be lost.
			if err := l.Close(); name != "close" && !errors.Is(err, errDisk) {
				t.Errorf("Close: err = %v, want %v", err, errDisk)
			}
		})
	}
}

// damage changes any of the records in tail in place, as a power loss can. Their
// payloads must be shorter than 256 bytes.
func damage(rng *rand.Rand, tail []byte) {
	for rest := tail; len(rest) > 0; {
		n := headerSize + int(rest[0])
		record := rest[:n]
		rest = rest[n:]
		switch rng.IntN(5) {
		case 0:
			clear(record)
		case 1:
			clear(record[rng.IntN(n):])
		case 2:
			clear(record[:rng.IntN(n)])
		case 3:
			record[rng.IntN(n)] ^= 1
		}
	}
}

// TestPowerLoss writes records, some of them synced, and then loses or damages
// any of the unsynced ones.
func TestPowerLoss(t *testing.T) {
	for seed := range uint64(2000) {
		rng := rand.New(rand.NewPCG(seed, 0))
		fs := newFakeFS()
		l := mustNewIntervalLog(t, fs, 500)
		l.syncInterval = time.Hour
		var all []string
		for i := range 1 + rng.IntN(20) {
			p := strings.Repeat(string(rune('a'+i)), rng.IntN(60))
			mustAppendLog(t, l, p)
			all = append(all, fmt.Sprintf("%d:%s", i+1, p))
			if rng.IntN(5) == 0 {
				if err := l.Sync(); err != nil {
					t.Fatal(err)
				}
			}
		}
		synced := len(all) - int(l.unsynced)
		s := l.last()
		data := fs.files[segmentName(s.first)].data
		tail := data[s.size-l.unsyncedBytes:]
		damage(rng, tail)
		if rng.IntN(3) == 0 {
			fs.files[segmentName(s.first)].data = data[:len(data)-rng.IntN(len(tail)+1)]
		}
		l.syncTimerStop()

		after, err := newLog(fs, "fake", 500, 1)
		if err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		got := replay(t, after, 1)
		if len(got) < synced || !slices.Equal(got, all[:min(len(got), len(all))]) {
			t.Fatalf("seed %d: %d records synced; got %q of %q", seed, synced, got, all)
		}
	}
}

// syncTimerStop keeps the timer of an abandoned log from running.
func (l *Log) syncTimerStop() {
	if l.syncTimer != nil {
		l.syncTimer.Stop()
	}
}

func TestDamageToSyncedRecord(t *testing.T) {
	record := func(lsn uint64, unsynced uint32) []byte {
		b, err := appendRecord(nil, lsn, unsynced, []byte("x"))
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	damaged := record(2, 0)
	damaged[headerSize] ^= 1

	// Clients choose the payloads, so these can contain a header.
	withHeader := func(lsn uint64, unsynced uint32, inner uint64) []byte {
		b, err := appendRecord(nil, lsn, unsynced, append([]byte("x"), rawHeader(0, inner)...))
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	headerLost := record(3, 1)
	clear(headerLost[:headerSize])
	for _, tt := range []struct {
		name   string
		later  []byte
		refuse bool
	}{
		{"nothing later", nil, false},
		{"header in a later payload", withHeader(3, 1, 4), false},
		{"sync after a header in a payload", slices.Concat(withHeader(3, 1, 4), record(4, 0)), true},
		{"sync after a lost header", slices.Concat(headerLost, record(4, 1)), true},
		{"next record after a sync", record(3, 0), true},
		{"next record before a sync", record(3, 1), false},
		{"later record shows a sync", slices.Concat(record(3, 1), record(4, 1)), true},
		{"later records before a sync", slices.Concat(record(3, 1), record(4, 2)), false},
		{"records of an earlier batch", record(3, 2), false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fs := newFakeFS()
			data := slices.Concat(record(1, 0), damaged, tt.later)
			f := &fakeFile{fs: fs, data: bytes.Clone(data)}
			fs.files[segmentName(1)] = f
			l, err := newLog(fs, "fake", DefaultSegmentSize, 1)
			if tt.refuse {
				if !errors.Is(err, errCorrupt) || !bytes.Equal(f.data, data) {
					t.Errorf("err = %v, want errCorrupt and no change to the file", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got, want := l.RemovedBytes(), int64(len(damaged)+len(tt.later)); got != want {
				t.Errorf("RemovedBytes = %d, want %d", got, want)
			}
		})
	}
}

func TestNegativeSyncInterval(t *testing.T) {
	if l, err := Open(t.TempDir(), Options{SyncInterval: -1}); err == nil {
		l.Close()
		t.Error("Open accepted a negative sync interval")
	}
}

// The timer may still be set when another sync fails. It must not try again.
func TestNoBackgroundSyncAfterFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		errDisk := errors.New("disk error")
		fs := newFakeFS()
		l := mustNewIntervalLog(t, fs, 0)
		fs.fail = map[string]error{"sync": errDisk}
		mustAppendLog(t, l, "a")
		if err := l.Sync(); !errors.Is(err, errDisk) {
			t.Errorf("Sync: err = %v, want %v", err, errDisk)
		}
		time.Sleep(time.Hour)
		synctest.Wait()
		checkCalls(t, fs, "write", "sync")
		l.Close()
	})
}

func TestHeaderInDamagedPayload(t *testing.T) {
	for _, tt := range []struct {
		unsynced uint32 // Of the record after the damaged one.
		refuse   bool
	}{{1, false}, {0, true}} {
		fs := newFakeFS()
		data := mustAppend(t, nil, 1, append([]byte("x"), rawHeader(0, 2)...))
		data[headerSize] ^= 1
		data, err := appendRecord(data, 2, tt.unsynced, nil)
		if err != nil {
			t.Fatal(err)
		}
		fs.files[segmentName(1)] = &fakeFile{fs: fs, data: data}
		if _, err := newLog(fs, "fake", DefaultSegmentSize, 1); errors.Is(err, errCorrupt) != tt.refuse {
			t.Errorf("%d unsynced: err = %v, want refused = %v", tt.unsynced, err, tt.refuse)
		}
	}
}

// A crash can damage unsynced records, but it does not move the next one into
// their place.
func TestGapBeforeUnsyncedRecord(t *testing.T) {
	data, err := appendRecord(mustAppend(t, nil, 1, nil), 3, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	fs := newFakeFS()
	fs.files[segmentName(1)] = &fakeFile{fs: fs, data: data}
	if _, err := newLog(fs, "fake", DefaultSegmentSize, 1); !errors.Is(err, errCorrupt) {
		t.Errorf("err = %v, want errCorrupt", err)
	}
}

func batch(payloads ...string) (b [][]byte) {
	for _, p := range payloads {
		b = append(b, []byte(p))
	}
	return b
}

func TestAppendBatch(t *testing.T) {
	fs := newFakeFS()
	l := mustNewLog(t, fs, twoRecords)
	mustAppendLog(t, l, "a")
	fs.calls = nil
	if lsn, err := l.AppendBatch(batch("b", "c", "d")); lsn != 2 || err != nil {
		t.Errorf("AppendBatch = (%d, %v), want (2, nil)", lsn, err)
	}
	// The first segment has room for one more record.
	checkCalls(t, fs, "write", "sync", "create 3", "syncdir fake", "write", "write", "sync")
	l.mu.Lock()
	if l.syncTimer != nil {
		t.Error("the log started a timer, but has nothing left to sync")
	}
	l.mu.Unlock()

	if _, err := l.AppendBatch(append(batch("e"), make([]byte, maxPayloadSize+1))); !errors.Is(err, errTooLarge) {
		t.Errorf("err = %v, want errTooLarge", err)
	}
	checkCalls(t, fs) // Not even the first record is written.
	mustAppendLog(t, l, "e")
	want := []string{"1:a", "2:b", "3:c", "4:d", "5:e"}
	if got := replay(t, l, 1); !slices.Equal(got, want) {
		t.Errorf("records = %q, want %q", got, want)
	}
	l.Close()
	if got := replay(t, mustNewLog(t, fs, twoRecords), 1); !slices.Equal(got, want) {
		t.Errorf("records after reopening = %q, want %q", got, want)
	}
}

func TestAppendBatchLimits(t *testing.T) {
	fs := newFakeFS()
	l := mustNewLog(t, fs, 0)
	fs.calls = nil
	if _, err := l.AppendBatch(make([][]byte, maxUnsynced+2)); err != nil {
		t.Fatal(err)
	}
	if i := slices.Index(fs.calls, "sync"); i != maxUnsynced+1 {
		t.Errorf("first sync after %d records, want %d", i, maxUnsynced+1)
	}
	if last := fs.calls[len(fs.calls)-2:]; !slices.Equal(last, []string{"write", "sync"}) {
		t.Errorf("last calls = %q, want a write and a sync", last)
	}
	l.Close()
}

// No record of a failed batch may be returned, even if some were synced because
// the batch needed a new segment.
func TestAppendBatchFailure(t *testing.T) {
	errDisk := errors.New("disk error")
	for _, interval := range []time.Duration{0, time.Hour} {
		for _, call := range []string{"write", "sync", "create", "syncdir"} {
			t.Run(fmt.Sprint(call, " ", interval), func(t *testing.T) {
				fs := newFakeFS()
				l := mustNewLog(t, fs, twoRecords)
				l.syncInterval = interval
				mustAppendLog(t, l, "a")
				fs.fail = map[string]error{call: errDisk}
				if _, err := l.AppendBatch(batch("b", "c", "d", "e")); !errors.Is(err, errDisk) {
					t.Fatalf("err = %v, want %v", err, errDisk)
				}
				fs.fail = nil
				if got, want := replay(t, l, 1), []string{"1:a"}; !slices.Equal(got, want) {
					t.Errorf("records = %q, want %q", got, want)
				}
				// With an interval, record 1 is lost unless the new segment
				// caused a sync before the failure.
				lost := interval > 0 && (call == "write" || call == "sync")
				if err := l.Close(); (err != nil) != lost {
					t.Errorf("Close: err = %v, want an error = %v", err, lost)
				}
				for name, f := range fs.files {
					if !f.closed {
						t.Errorf("%s is still open", name)
					}
				}
				if got := replay(t, mustNewLog(t, fs, twoRecords), 1); got[0] != "1:a" {
					t.Errorf("records after reopening = %q", got)
				}
			})
		}
	}
}

// TestPowerLossDuringBatch loses or damages any record of a batch that was not
// acknowledged.
func TestPowerLossDuringBatch(t *testing.T) {
	for seed := range uint64(2000) {
		rng := rand.New(rand.NewPCG(seed, 1))
		fs := newFakeFS()
		l := mustNewLog(t, fs, 500)
		var all []string
		next := func() (b [][]byte) {
			for range 1 + rng.IntN(8) {
				p := strings.Repeat(string(rune('a'+len(all)%26)), rng.IntN(60))
				b = append(b, []byte(p))
				all = append(all, fmt.Sprintf("%d:%s", len(all)+1, p))
			}
			return b
		}
		for range rng.IntN(4) {
			if _, err := l.AppendBatch(next()); err != nil {
				t.Fatal(err)
			}
		}
		acked := len(all)
		sizes := map[string]int{}
		for name, f := range fs.files {
			sizes[name] = len(f.data)
		}
		fs.fail = map[string]error{"sync": errors.New("power loss")}
		if _, err := l.AppendBatch(next()); err == nil {
			t.Fatal("the batch was acknowledged")
		}
		fs.fail = nil
		for name, f := range fs.files {
			tail := f.data[sizes[name]:]
			damage(rng, tail)
			if rng.IntN(3) == 0 {
				f.data = f.data[:len(f.data)-rng.IntN(len(tail)+1)]
			}
		}

		after, err := newLog(fs, "fake", 500, 1)
		if err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		got := replay(t, after, 1)
		if len(got) < acked || !slices.Equal(got, all[:min(len(got), len(all))]) {
			t.Fatalf("seed %d: %d records acknowledged; got %q of %q", seed, acked, got, all)
		}
	}
}
