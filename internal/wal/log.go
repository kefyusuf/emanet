package wal

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"
)

// LSN is a log sequence number. The first record has LSN 1, and each later
// record has the next number.
type LSN uint64

// ErrClosed is returned when a closed log is used.
var ErrClosed = errors.New("wal: log is closed")

// ErrLocked is returned by Open when another Log uses the directory.
var ErrLocked = errors.New("wal: directory is in use")

// ErrDeleted is returned by Replay when records it needs have been deleted.
var ErrDeleted = errors.New("wal: records have been deleted")

const (
	// DefaultSegmentSize is the segment size if Options does not set one.
	DefaultSegmentSize = 64 << 20

	// lockName is the lock file. It is never deleted: another process could
	// lock the deleted file while a third one locks its replacement.
	lockName = "LOCK"
)

// Options configures a Log. The zero value uses the defaults.
type Options struct {
	// SegmentSize is the largest size of a segment file in bytes. A record that
	// is larger gets its own segment. 0 means DefaultSegmentSize.
	SegmentSize int64

	// SyncInterval is how long an acknowledged record can stay unsynced. Until
	// it is synced, a power loss can remove it. If the system keeps running, it
	// survives the end of the process. 0 means that Append syncs each record
	// before it returns.
	SyncInterval time.Duration

	// Start returns the LSN of the first record that is still needed. Open calls
	// it after it has locked the directory. Segments that only hold older
	// records are not verified, and Open deletes them. If that fails, Open still
	// succeeds and CleanupError returns the error. Nil means that all records
	// are needed.
	Start func() (LSN, error)
}

// Log is an append-only log stored in one or more segment files. Its methods
// are safe for concurrent use.
//
// A segment is complete and durable before the next one is created. Only the
// last one can therefore end in incomplete records.
type Log struct {
	fs          fileSystem
	dir         string
	segmentSize int64
	lock        io.Closer // Keeps other logs out of the directory.

	syncInterval time.Duration // Set before the first Append.

	mu sync.Mutex
	// segments is never empty, and each one continues the one before it. All
	// files stay open, so that Close also stops a running Replay.
	segments []segment
	next     LSN    // LSN of the next record.
	buf      []byte // Reused to encode records.
	err      error  // Set once the log can no longer accept records.

	// Between calls, these are zero if syncInterval is 0.
	unsynced      uint32 // Records that are not durable yet.
	unsyncedBytes int64
	syncTimer     *time.Timer // Set while a background sync is due.

	// These are set only by Open.
	removed    int64 // Bytes removed by recovery.
	cleanupErr error // Why segments that are not needed could not be deleted.
}

// Open opens the log in dir and verifies every record in it. It creates dir if
// needed, but the parent of dir must exist. Only one Log can use dir at a time;
// Open returns ErrLocked if it is in use.
//
// A crash can leave incomplete records at the end of the log. Open removes them
// and RemovedBytes reports their size. With SyncInterval, these can be
// acknowledged records. For any other damage, or if a segment is
// missing before the last one, Open returns an error and does not change the
// segments. It detects that the last segment is missing only if the log then
// ends before opts.Start.
func Open(dir string, opts Options) (_ *Log, err error) {
	if opts.SegmentSize < 0 {
		return nil, errors.New("wal: segment size is negative")
	}
	if opts.SyncInterval < 0 {
		return nil, errors.New("wal: sync interval is negative")
	}
	if opts.SegmentSize == 0 {
		opts.SegmentSize = DefaultSegmentSize
	}
	if err := os.Mkdir(dir, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, fmt.Errorf("wal: create directory: %w", err)
	}

	// Take the lock before touching the segments.
	lock, err := lockFile(filepath.Join(dir, lockName))
	if err != nil {
		return nil, fmt.Errorf("wal: lock directory: %w", err)
	}
	defer func() {
		if err != nil {
			lock.Close()
		}
	}()

	start := LSN(1)
	if opts.Start != nil {
		if start, err = opts.Start(); err != nil {
			return nil, err
		}
		if start == 0 {
			return nil, errors.New("wal: start is 0, but LSNs start at 1")
		}
	}
	l, err := newLog(osFS{}, dir, opts.SegmentSize, start)
	if err != nil {
		return nil, err
	}
	l.lock = lock
	l.syncInterval = opts.SyncInterval
	return l, nil
}

// newLog opens the segments in dir that hold records from start on, or creates
// the first one. It verifies their records and removes an incomplete last
// record.
func newLog(fs fileSystem, dir string, segmentSize int64, start LSN) (_ *Log, err error) {
	l := &Log{fs: fs, dir: dir, segmentSize: segmentSize, next: start}
	defer func() {
		if err != nil {
			l.closeSegments()
		}
	}()

	firsts, err := listSegments(fs, dir)
	if err != nil {
		return nil, err
	}
	// Older segments may be left if a process stopped while it deleted them.
	// Some may be missing in between, because deletions can reach the disk in
	// any order.
	old := 0
	for old+1 < len(firsts) && firsts[old+1] <= start {
		old++
	}
	if len(firsts) > 0 && firsts[old] < start {
		l.next = firsts[old]
	}
	for i, first := range firsts[old:] {
		if err := l.openSegment(first, old+i == len(firsts)-1, start); err != nil {
			return nil, err
		}
	}
	if len(firsts) == 0 {
		if start > 1 {
			return nil, fmt.Errorf("%w: %s has no segments, want LSN %d", errCorrupt, dir, start)
		}
		if err := l.addSegment(os.O_RDWR | os.O_CREATE | os.O_EXCL); err != nil {
			return nil, err
		}
	}

	// A previous process may have written records and stopped before syncing
	// them. Make them durable before anyone can read them. This also makes a
	// cut by recoverTail durable before new records replace it. Older segments
	// were synced before the last one was created.
	if err := l.last().file.Sync(); err != nil {
		return nil, fmt.Errorf("wal: sync segment: %w", err)
	}

	// A new file or directory survives a power loss only after the directory
	// that lists it is synced. A previous process may have stopped before doing
	// this, so do it every time.
	for _, d := range []string{dir, filepath.Dir(filepath.Clean(dir))} {
		if err := fs.syncDir(d); err != nil {
			return nil, fmt.Errorf("wal: sync directory: %w", err)
		}
	}

	// Delete only now: what makes these segments unnecessary may be a file that
	// was not durable before the directory was synced. A failure does no harm,
	// and the next Open tries again.
	var errs []error
	for _, first := range firsts[:old] {
		if err := fs.remove(filepath.Join(dir, segmentName(first))); err != nil {
			errs = append(errs, fmt.Errorf("wal: delete segment: %w", err))
		}
	}
	l.cleanupErr = errors.Join(errs...)
	return l, nil
}

// openSegment opens the existing segment that starts at first and verifies its
// records. Only the last segment may end in an incomplete record, and the log
// must not end before start.
func (l *Log) openSegment(first LSN, isLast bool, start LSN) error {
	if first != l.next {
		// A segment is missing, or the one before this lost its end.
		return fmt.Errorf("%w: %s: first LSN is %d, want %d",
			errCorrupt, filepath.Join(l.dir, segmentName(first)), first, l.next)
	}
	flag := os.O_RDONLY
	if isLast {
		// O_APPEND is not used because Windows cannot truncate a file opened
		// with it.
		flag = os.O_RDWR
	}
	if err := l.addSegment(flag); err != nil {
		return err
	}

	s := l.last()
	err := s.scan(math.MaxInt64, func(lsn LSN, payload []byte) error {
		l.next = lsn + 1
		s.size += RecordSize(payload)
		return nil
	})
	damaged := errors.Is(err, errTruncated) || errors.Is(err, errCorrupt)
	if !isLast || err != nil && !damaged {
		return err
	}
	// New records would otherwise get LSNs that the caller no longer needs.
	if l.next < start {
		return fmt.Errorf("%w: %s: log ends before LSN %d, want at least LSN %d",
			errCorrupt, s.path, l.next, start-1)
	}
	if damaged {
		return l.recoverTail(err)
	}
	return nil
}

// addSegment opens the segment that starts at l.next and makes it the last one.
func (l *Log) addSegment(flag int) error {
	path := filepath.Join(l.dir, segmentName(l.next))
	f, err := l.fs.open(path, flag)
	if err != nil {
		return fmt.Errorf("wal: open segment: %w", err)
	}
	l.segments = append(l.segments, segment{path: path, first: l.next, file: f})
	return nil
}

// last returns the segment that Append writes to.
func (l *Log) last() *segment { return &l.segments[len(l.segments)-1] }

// RemovedBytes returns the size of the incomplete records that Open removed, or
// 0 if the log was intact.
func (l *Log) RemovedBytes() int64 { return l.removed }

// CleanupError returns why Open could not delete segments that are no longer
// needed, or nil.
func (l *Log) CleanupError() error { return l.cleanupErr }

// Append adds a record and returns its LSN. It works like AppendBatch with one
// payload.
func (l *Log) Append(payload []byte) (LSN, error) {
	return l.AppendBatch([][]byte{payload})
}

// AppendBatch adds one record for each payload and returns the LSN of the first
// one. The others follow without gaps. The records are durable once AppendBatch
// returns without an error, or later if Options.SyncInterval is set. They share
// one sync if they are within the limits for unsynced records and fit in the
// segment.
//
// If a write or sync fails, the state of the file is unknown, so this and
// every later call returns an error. The same happens if a new segment cannot
// be created. Any of the failed records may still be present after the log is
// reopened.
func (l *Log) AppendBatch(payloads [][]byte) (first LSN, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err != nil {
		return 0, l.err
	}
	for _, p := range payloads {
		if len(p) > maxPayloadSize {
			return 0, errTooLarge
		}
	}

	first = l.next
	segments, size := len(l.segments), l.last().size
	for _, p := range payloads {
		if err = l.write(p); err != nil {
			break
		}
	}
	if err == nil && l.syncInterval == 0 {
		err = l.sync()
	}
	if err != nil {
		l.err = err
		// Replay must not return records that were not acknowledged, and Close
		// must not report them as lost.
		for _, s := range l.segments[segments:] {
			s.file.Close()
		}
		l.segments = l.segments[:segments]
		l.last().size = size
		l.unsynced -= min(l.unsynced, uint32(l.next-first))
		l.next = first
		return 0, err
	}
	if l.unsynced > 0 && l.syncTimer == nil {
		l.syncTimer = time.AfterFunc(l.syncInterval, l.syncInBackground)
	}
	return first, nil
}

// write adds a record without syncing it.
func (l *Log) write(payload []byte) error {
	size := RecordSize(payload)
	if s := l.last(); s.size > 0 && s.size+size > l.segmentSize {
		if err := l.startSegment(); err != nil {
			return err
		}
	} else if l.unsynced > maxUnsynced || l.unsyncedBytes+size > maxRecordSize {
		// Recovery depends on these limits.
		if err := l.sync(); err != nil {
			return err
		}
	}
	record, err := appendRecord(l.buf[:0], uint64(l.next), l.unsynced, payload)
	if err != nil {
		return err
	}
	l.buf = record

	s := l.last()
	if _, err := s.file.WriteAt(record, s.size); err != nil {
		return fmt.Errorf("wal: write segment: %w", err)
	}
	s.size += size
	l.next++
	l.unsynced++
	l.unsyncedBytes += size
	return nil
}

// Sync makes all acknowledged records durable. It does nothing if they already
// are.
func (l *Log) Sync() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err != nil {
		return l.err
	}
	return l.sync()
}

func (l *Log) syncInBackground() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.syncTimer = nil
	if l.err == nil {
		l.sync() // An error is kept in l.err.
	}
}

// sync makes all records durable. After an error, the log accepts no more
// records. Do not retry a failed sync: the kernel may have dropped the
// unwritten data, and a second sync could then succeed without storing it. The
// caller must hold mu.
func (l *Log) sync() error {
	if l.unsynced == 0 {
		return nil
	}
	if err := l.last().file.Sync(); err != nil {
		l.err = fmt.Errorf("wal: sync segment: %w", err)
		return l.err
	}
	l.unsynced, l.unsyncedBytes = 0, 0
	return nil
}

// startSegment creates the next segment.
func (l *Log) startSegment() error {
	// Recovery accepts incomplete records only in the last segment.
	if err := l.sync(); err != nil {
		return err
	}
	if err := l.addSegment(os.O_RDWR | os.O_CREATE | os.O_EXCL); err != nil {
		return err
	}
	// Without this, a power loss could remove the file and the acknowledged
	// records in it.
	if err := l.fs.syncDir(l.dir); err != nil {
		return fmt.Errorf("wal: sync directory: %w", err)
	}
	return nil
}

// Replay calls fn in order for each record with an LSN of at least from. It
// covers the records acknowledged before Replay was called. It stops at the
// first error from fn and returns that error. If the log is closed before
// Replay has read every record, Replay returns ErrClosed. If TruncateBefore has
// deleted a record that it needs, or does so while Replay runs, Replay returns
// ErrDeleted. fn may keep payload.
func (l *Log) Replay(from LSN, fn func(lsn LSN, payload []byte) error) error {
	l.mu.Lock()
	segments, err := slices.Clone(l.segments), l.err
	l.mu.Unlock()
	if errors.Is(err, ErrClosed) {
		return err
	}
	if max(from, 1) < segments[0].first {
		return ErrDeleted
	}

	// Read without the lock, so a slow fn does not block Append. The copied
	// sizes cover only acknowledged records, and those never change.
	var fnErr error
	for i, s := range segments {
		if i+1 < len(segments) && segments[i+1].first <= from {
			continue // All records in s are older than from.
		}
		err := s.scan(s.size, func(lsn LSN, payload []byte) error {
			if lsn < from {
				return nil
			}
			fnErr = fn(lsn, payload)
			return fnErr
		})
		if err != nil && fnErr == nil && errors.Is(err, ErrClosed) && !l.closed() {
			return ErrDeleted // Only TruncateBefore closed the file.
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (l *Log) closed() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return errors.Is(l.err, ErrClosed)
}

// TruncateBefore deletes the segments that only hold records before lsn. It
// always keeps the last segment. The caller must first make sure that it can
// do without those records after a crash, and pass their end as Options.Start
// from then on.
//
// After an error, some of these segments may still exist. The next Open with
// that start deletes them.
func (l *Log) TruncateBefore(lsn LSN) error {
	l.mu.Lock()
	if errors.Is(l.err, ErrClosed) {
		l.mu.Unlock()
		return ErrClosed
	}
	n := 0
	for n+1 < len(l.segments) && l.segments[n+1].first <= lsn {
		n++
	}
	old := l.segments[:n]
	l.segments = slices.Clone(l.segments[n:])
	l.mu.Unlock()

	// Delete without the lock, so that Append does not wait.
	var errs []error
	for _, s := range old {
		// Windows cannot delete an open file.
		if err := errors.Join(s.file.Close(), l.fs.remove(s.path)); err != nil {
			errs = append(errs, fmt.Errorf("wal: delete segment: %w", err))
		}
	}
	return errors.Join(errs...)
}

// Close makes all acknowledged records durable and closes the log. It returns an
// error if that fails, or if an earlier failure left acknowledged records that
// are not durable. Close does not wait for a running Replay.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if errors.Is(l.err, ErrClosed) {
		return ErrClosed
	}
	var err error
	if l.err == nil {
		err = l.sync()
	} else if l.unsynced > 0 {
		err = l.err
	}
	l.err = ErrClosed
	if l.syncTimer != nil {
		l.syncTimer.Stop()
	}
	err = errors.Join(err, l.closeSegments())
	if l.lock != nil { // Nil in tests that use a fake file system.
		err = errors.Join(err, l.lock.Close())
	}
	return err
}

func (l *Log) closeSegments() error {
	var errs []error
	for _, s := range l.segments {
		errs = append(errs, s.file.Close())
	}
	return errors.Join(errs...)
}
