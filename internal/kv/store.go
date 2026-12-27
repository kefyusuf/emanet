package kv

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"sync"
	"time"

	"github.com/kefyusuf/emanet/internal/wal"
)

const (
	// MaxKeySize is the largest key in bytes.
	MaxKeySize = 1 << 10

	// MaxValueSize is the largest value in bytes. With the largest key, it must
	// fit in one WAL record.
	MaxValueSize = 512 << 10

	// DefaultSnapshotAfter is used if Options does not set SnapshotAfter.
	DefaultSnapshotAfter = 64 << 20
)

var (
	// ErrClosed is returned when a closed store is written to or closed again.
	ErrClosed = errors.New("kv: store is closed")

	// ErrKeyTooLarge is returned for a key longer than MaxKeySize.
	ErrKeyTooLarge = errors.New("kv: key is too large")

	// ErrValueTooLarge is returned for a value longer than MaxValueSize.
	ErrValueTooLarge = errors.New("kv: value is too large")
)

// appendLog is the part of *wal.Log that a Store writes to. Tests replace it to
// inject errors.
type appendLog interface {
	AppendBatch(payloads [][]byte) (first wal.LSN, err error)
	Sync() error
	TruncateBefore(lsn wal.LSN) error
	Close() error
}

// Options configures a Store. The zero value uses the defaults.
type Options struct {
	// SegmentSize is the largest size of a log segment. See wal.Options.
	SegmentSize int64

	// SyncInterval is how long an acknowledged change can stay unsynced. 0 means
	// that every change is durable before it is acknowledged. See wal.Options.
	SyncInterval time.Duration

	// SnapshotAfter is how many bytes of changes the log must take before the
	// store writes a new snapshot. If the last snapshot is larger than this, its
	// size is used instead, so that a large store does not write snapshots all
	// the time. 0 means DefaultSnapshotAfter.
	SnapshotAfter int64

	// Logger receives the results of snapshots. Nil discards them.
	Logger *slog.Logger
}

// Store is a key-value store that keeps all data in memory and records every
// change in a write-ahead log. Its methods are safe for concurrent use.
//
// It writes a snapshot of all data in the background from time to time and then
// deletes the part of the log that the snapshot covers.
type Store struct {
	fs            fileSystem
	dir           string
	snapshotAfter int64
	logger        *slog.Logger

	// Changes that arrive during a commit wait in queue. The next commit takes
	// them all, so they share one sync.
	queueMu    sync.Mutex
	queue      []*pendingChange
	committing bool // Whether a caller is committing or has been told to.

	// writeMu is held from the append until the map is updated, so the map
	// changes in log order. A restart then rebuilds the same contents.
	// It is always taken before dataMu.
	writeMu sync.Mutex
	log     appendLog
	err     error // Set once the store can no longer accept writes.

	// These are guarded by writeMu too.
	grown        int64 // Bytes added to the log since the last snapshot started.
	snapshotSize int64 // Size of the last snapshot.
	snapshotting bool

	// Close cancels stop and waits for snapshots.
	stop      context.Context
	cancel    context.CancelFunc
	snapshots sync.WaitGroup
	closed    chan struct{} // Closed when Close is done.

	// dataMu is separate so that Get does not wait for a sync.
	dataMu sync.RWMutex
	data   map[string]string

	removed int64 // Set only by Open.
}

// Open opens the store in dir and loads its contents from the newest snapshot
// and the log after it. See wal.Open for how it treats dir and a damaged log.
// If the snapshot is damaged, or a record is not a valid operation, Open returns
// an error.
func Open(dir string, opts Options) (*Store, error) {
	if opts.SnapshotAfter < 0 {
		return nil, errors.New("kv: SnapshotAfter is negative")
	}
	var snap snapshot
	log, err := wal.Open(dir, wal.Options{
		SegmentSize:  opts.SegmentSize,
		SyncInterval: opts.SyncInterval,
		// This runs under the lock on dir, so no other store can replace the
		// snapshot in the meantime.
		Start: func() (_ wal.LSN, err error) {
			if snap, err = loadSnapshot(dir); err != nil {
				return 0, fmt.Errorf("load snapshot: %w", err)
			}
			return snap.lsn + 1, nil
		},
	})
	if err != nil {
		return nil, fmt.Errorf("kv: open log: %w", err)
	}
	s := newStore(log, dir, opts)
	s.removed = log.RemovedBytes()
	s.snapshotSize = snap.size
	if snap.data != nil {
		s.data = snap.data
	}
	err = log.Replay(snap.lsn+1, func(lsn wal.LSN, payload []byte) error {
		o, err := decodeOp(payload)
		if err != nil {
			return fmt.Errorf("LSN %d: %w", lsn, err)
		}
		s.apply(o)
		s.grown += wal.RecordSize(payload)
		return nil
	})
	if err != nil {
		log.Close()
		return nil, fmt.Errorf("kv: replay log: %w", err)
	}
	// wal.Open has synced dir, so the snapshot is durable. The store does not
	// need the old files, so it can run even if they cannot be deleted.
	if err := errors.Join(log.CleanupError(), removeOldSnapshots(s.fs, dir, snap.lsn)); err != nil {
		s.logger.Warn("could not delete files that a snapshot replaced", "error", err)
	}
	return s, nil
}

func newStore(log appendLog, dir string, opts Options) *Store {
	s := &Store{
		fs:            osFS{},
		dir:           dir,
		snapshotAfter: opts.SnapshotAfter,
		logger:        opts.Logger,
		log:           log,
		data:          make(map[string]string),
		closed:        make(chan struct{}),
	}
	if s.snapshotAfter == 0 {
		s.snapshotAfter = DefaultSnapshotAfter
	}
	if s.logger == nil {
		s.logger = slog.New(slog.DiscardHandler)
	}
	s.stop, s.cancel = context.WithCancel(context.Background())
	return s
}

// RemovedBytes returns the size of the incomplete records that Open removed from
// the log, or 0 if the log was intact.
func (s *Store) RemovedBytes() int64 { return s.removed }

// Get returns the value of key and whether key exists. It returns only
// acknowledged values. It still works after a failed write or Close.
func (s *Store) Get(key string) (string, bool) {
	s.dataMu.RLock()
	defer s.dataMu.RUnlock()
	value, ok := s.data[key]
	return value, ok
}

// Set stores value under key. The change is durable once Set returns without
// an error, or later if Options.SyncInterval is set.
//
// If the log fails, this and every later write returns an error. The failed
// change is not visible, but may be present after the store is reopened.
func (s *Store) Set(key, value string) error {
	if len(key) > MaxKeySize {
		return ErrKeyTooLarge
	}
	if len(value) > MaxValueSize {
		return ErrValueTooLarge
	}
	_, err := s.change(op{kind: opSet, key: key, value: value})
	return err
}

// Delete removes key and reports whether it existed. Durability and errors
// work as for Set. Deleting a missing key writes nothing to the log.
func (s *Store) Delete(key string) (bool, error) {
	if len(key) > MaxKeySize {
		return false, ErrKeyTooLarge
	}
	return s.change(op{kind: opDelete, key: key})
}

// pendingChange is a call of Set or Delete that waits for its commit.
type pendingChange struct {
	op op

	// wake is signaled when the change is done, or when its caller must commit
	// the queue.
	wake    chan struct{}
	done    bool
	existed bool // Whether the key existed before the change.
	err     error
}

// change commits o, together with other changes that are waiting, and reports
// whether the key existed before.
func (s *Store) change(o op) (existed bool, err error) {
	c := &pendingChange{op: o, wake: make(chan struct{}, 1)}
	s.queueMu.Lock()
	s.queue = append(s.queue, c)
	wait := s.committing
	s.committing = true
	s.queueMu.Unlock()

	if wait {
		<-c.wake
	}
	if !c.done {
		s.commitQueue()
	}
	return c.existed, c.err
}

// commitQueue commits all waiting changes. The first one is that of the caller.
func (s *Store) commitQueue() {
	s.queueMu.Lock()
	batch := s.queue
	s.queue = nil
	s.queueMu.Unlock()

	s.commit(batch)

	// Let one of the callers that arrived in the meantime go on, so that no
	// caller has to commit for others forever.
	s.queueMu.Lock()
	if len(s.queue) > 0 {
		s.queue[0].wake <- struct{}{}
	} else {
		s.committing = false
	}
	s.queueMu.Unlock()

	for _, c := range batch[1:] {
		c.done = true
		c.wake <- struct{}{}
	}
}

// commit appends the changes to the log and then applies them. It sets existed
// and err of each one. It starts a snapshot if the log has grown enough.
func (s *Store) commit(batch []*pendingChange) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	fail := func() {
		for _, c := range batch {
			c.existed, c.err = false, s.err
		}
	}
	// Check this before looking for keys. A failed Set may have reached the
	// disk, so a key that looks missing could come back after a restart.
	if s.err != nil {
		fail()
		return
	}

	var ops []op
	var payloads [][]byte
	var size int64
	exists := make(map[string]bool) // After the earlier changes in the batch.
	for _, c := range batch {
		var ok bool
		if c.existed, ok = exists[c.op.key]; !ok {
			_, c.existed = s.Get(c.op.key)
		}
		if c.op.kind == opDelete && !c.existed {
			continue
		}
		exists[c.op.key] = c.op.kind == opSet
		payload := encodeOp(c.op)
		ops = append(ops, c.op)
		payloads = append(payloads, payload)
		size += wal.RecordSize(payload)
	}
	if len(ops) == 0 {
		return
	}

	first, err := s.log.AppendBatch(payloads)
	if err != nil {
		s.err = fmt.Errorf("kv: append to log: %w", err)
		// This includes deletes of missing keys, because the key may be missing
		// only due to an earlier change in the batch.
		fail()
		return
	}
	s.apply(ops...)

	s.grown += size
	if !s.snapshotting && s.grown >= max(s.snapshotAfter, s.snapshotSize) {
		// The map now holds exactly the changes up to lsn, and writeMu keeps it
		// that way during the copy. The copy shares the strings, which never
		// change.
		lsn := first + wal.LSN(len(ops)) - 1
		data := maps.Clone(s.data)
		s.grown = 0
		s.snapshotting = true
		s.snapshots.Go(func() { s.takeSnapshot(lsn, data) })
	}
}

// takeSnapshot writes data as the snapshot at lsn and deletes what it replaces.
// A failure is only logged: the log still has every change, and the next
// snapshot starts after the log has grown again.
func (s *Store) takeSnapshot(lsn wal.LSN, data map[string]string) {
	start := time.Now()
	// The log must not end before the snapshot after a power loss. Open would
	// refuse that.
	err := s.log.Sync()
	var size int64
	if err == nil {
		size, err = writeSnapshot(s.stop, s.fs, s.dir, lsn, data)
	}
	s.writeMu.Lock()
	if err == nil {
		s.snapshotSize = size
	}
	s.writeMu.Unlock()

	switch {
	case err == nil:
		s.logger.Info("wrote snapshot", "lsn", uint64(lsn), "bytes", size, "duration", time.Since(start).String())
		// The snapshot is durable, so what it covers is no longer needed.
		err = errors.Join(s.log.TruncateBefore(lsn+1), removeOldSnapshots(s.fs, s.dir, lsn))
		if err != nil {
			s.logger.Warn("could not delete files that a snapshot replaced", "error", err)
		}
	case errors.Is(err, context.Canceled):
		s.logger.Info("stopped a snapshot because the store is closing")
	default:
		s.logger.Error("could not write snapshot", "error", err)
	}

	s.writeMu.Lock()
	s.snapshotting = false
	s.writeMu.Unlock()
}

func (s *Store) apply(ops ...op) {
	s.dataMu.Lock()
	defer s.dataMu.Unlock()
	for _, o := range ops {
		if o.kind == opDelete {
			delete(s.data, o.key)
		} else {
			s.data[o.key] = o.value
		}
	}
}

// Close closes the store after a running commit finishes. Changes that are still
// waiting return ErrClosed. Close stops a running
// snapshot and waits for it, and makes every acknowledged change durable. A
// second call waits for the first one and returns ErrClosed.
func (s *Store) Close() error {
	s.writeMu.Lock()
	if errors.Is(s.err, ErrClosed) {
		s.writeMu.Unlock()
		<-s.closed
		return ErrClosed
	}
	defer close(s.closed)
	s.err = ErrClosed // No write can start another snapshot now.
	s.writeMu.Unlock()

	// Closing the log unlocks the directory, so a snapshot must not run after it.
	s.cancel()
	s.snapshots.Wait()
	return s.log.Close()
}
