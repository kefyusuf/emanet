package wal

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// LSN is a log sequence number. The first record has LSN 1, and each later
// record has the next number.
type LSN uint64

// ErrClosed is returned when a closed log is used.
var ErrClosed = errors.New("wal: log is closed")

// ErrLocked is returned by Open when another Log uses the directory.
var ErrLocked = errors.New("wal: directory is in use")

const (
	// segmentName is the segment file, named after the LSN of its first record.
	segmentName = "00000000000000000001.wal"

	// lockName is the lock file. It is never deleted: another process could
	// lock the deleted file while a third one locks its replacement.
	lockName = "LOCK"
)

// segmentFile is the part of *os.File that a Log uses. Tests replace it to
// inject errors.
type segmentFile interface {
	io.ReaderAt
	io.WriterAt
	io.Closer
	Sync() error
	Truncate(size int64) error
}

// Log is an append-only log stored in one segment file. Its methods are safe
// for concurrent use.
type Log struct {
	path string
	lock io.Closer // Keeps other logs out of the directory.

	mu   sync.Mutex
	file segmentFile
	size int64  // Bytes of acknowledged records.
	next LSN    // LSN of the next record.
	buf  []byte // Reused to encode records.
	err  error  // Set once the log can no longer accept records.

	removed int64 // Bytes removed by recovery. Set only by Open.
}

// Open opens the log in dir and verifies every record in it. It creates dir if
// needed, but the parent of dir must exist. Only one Log can use dir at a time;
// Open returns ErrLocked if it is in use.
//
// A crash can leave an incomplete record at the end of the log. Open removes it
// and RemovedBytes reports its size. For any other damage, Open returns an
// error and does not change the segment.
func Open(dir string) (_ *Log, err error) {
	if err := os.Mkdir(dir, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, fmt.Errorf("wal: create directory: %w", err)
	}

	// Take the lock before touching the segment.
	lock, err := lockFile(filepath.Join(dir, lockName))
	if err != nil {
		return nil, fmt.Errorf("wal: lock directory: %w", err)
	}
	defer func() {
		if err != nil {
			lock.Close()
		}
	}()

	path := filepath.Join(dir, segmentName)
	// O_APPEND is not used because Windows cannot truncate a file opened with it.
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("wal: open segment: %w", err)
	}
	defer func() {
		if err != nil {
			f.Close()
		}
	}()

	l, err := newLog(f, path)
	if err != nil {
		return nil, err
	}
	l.lock = lock

	// A new file or directory survives a power loss only after the directory
	// that lists it is synced. An earlier Open may have stopped before doing
	// this, so do it every time.
	for _, d := range []string{dir, filepath.Dir(filepath.Clean(dir))} {
		if err := syncDir(d); err != nil {
			return nil, fmt.Errorf("wal: sync directory: %w", err)
		}
	}
	return l, nil
}

// newLog verifies the records in f, removes an incomplete last record, and
// returns a log that appends to f.
func newLog(f segmentFile, path string) (*Log, error) {
	l := &Log{path: path, file: f, next: 1}
	r := io.NewSectionReader(f, 0, 1<<63-1)
	err := l.scan(r, func(lsn LSN, payload []byte) error {
		l.next = lsn + 1
		l.size += headerSize + int64(len(payload))
		return nil
	})
	if errors.Is(err, errTruncated) || errors.Is(err, errCorrupt) {
		err = l.recoverTail(err)
	}
	if err != nil {
		return nil, err
	}

	// A previous process may have written records and stopped before syncing
	// them. Make them durable before anyone can read them. This also makes a
	// cut by recoverTail durable before new records replace it.
	if err := f.Sync(); err != nil {
		return nil, fmt.Errorf("wal: sync segment: %w", err)
	}
	return l, nil
}

// RemovedBytes returns the size of the incomplete record that Open removed, or
// 0 if the log was intact.
func (l *Log) RemovedBytes() int64 { return l.removed }

// Append adds a record and returns its LSN. The record is durable once Append
// returns without an error.
//
// If a write or sync fails, the state of the file is unknown, so this and
// every later Append returns an error. A failed record may still be present
// after the log is reopened.
func (l *Log) Append(payload []byte) (LSN, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err != nil {
		return 0, l.err
	}

	lsn := l.next
	record, err := appendRecord(l.buf[:0], uint64(lsn), payload)
	if err != nil {
		return 0, err
	}
	l.buf = record

	if _, err := l.file.WriteAt(record, l.size); err != nil {
		l.err = fmt.Errorf("wal: write segment: %w", err)
		return 0, l.err
	}
	// Do not retry a failed sync. The kernel may have dropped the unwritten
	// data, and a second sync could then succeed without storing it.
	if err := l.file.Sync(); err != nil {
		l.err = fmt.Errorf("wal: sync segment: %w", err)
		return 0, l.err
	}

	l.size += int64(len(record))
	l.next++
	return lsn, nil
}

// Replay calls fn in order for each record with an LSN of at least from. It
// covers the records acknowledged before Replay was called. It stops at the
// first error from fn and returns that error. If the log is closed before
// Replay has read every record, Replay returns ErrClosed. fn may keep payload.
func (l *Log) Replay(from LSN, fn func(lsn LSN, payload []byte) error) error {
	l.mu.Lock()
	size, err := l.size, l.err
	l.mu.Unlock()
	if errors.Is(err, ErrClosed) {
		return err
	}

	// Read without the lock, so a slow fn does not block Append. Bytes before
	// size never change.
	return l.scan(io.NewSectionReader(l.file, 0, size), func(lsn LSN, payload []byte) error {
		if lsn < from {
			return nil
		}
		return fn(lsn, payload)
	})
}

// scan reads records from r until a clean end and calls fn for each one. It
// checks that LSNs start at 1 and have no gaps.
func (l *Log) scan(r io.Reader, fn func(LSN, []byte) error) error {
	br := bufio.NewReaderSize(r, 64<<10)
	var offset int64
	for want := LSN(1); ; want++ {
		n, payload, err := readRecord(br)
		if err == io.EOF {
			return nil
		}
		if errors.Is(err, os.ErrClosed) {
			return ErrClosed // Close was called during Replay.
		}
		if err != nil {
			return fmt.Errorf("%w: %s at offset %d", err, l.path, offset)
		}
		if LSN(n) != want {
			return fmt.Errorf("%w: %s at offset %d: LSN is %d, want %d", errCorrupt, l.path, offset, n, want)
		}
		if err := fn(want, payload); err != nil {
			return err
		}
		offset += headerSize + int64(len(payload))
	}
}

// Close closes the log. Every acknowledged record is already durable. Close
// does not wait for a running Replay.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if errors.Is(l.err, ErrClosed) {
		return ErrClosed
	}
	l.err = ErrClosed
	err := l.file.Close()
	if l.lock != nil { // Nil in tests that use a fake segment.
		err = errors.Join(err, l.lock.Close())
	}
	return err
}
