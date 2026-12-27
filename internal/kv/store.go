package kv

import (
	"errors"
	"fmt"
	"sync"

	"github.com/kefyusuf/emanet/internal/wal"
)

const (
	// MaxKeySize is the largest key in bytes.
	MaxKeySize = 1 << 10

	// MaxValueSize is the largest value in bytes. With the largest key, it must
	// fit in one WAL record.
	MaxValueSize = 512 << 10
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
	Append(payload []byte) (wal.LSN, error)
	Close() error
}

// Store is a key-value store that keeps all data in memory and records every
// change in a write-ahead log. Its methods are safe for concurrent use.
type Store struct {
	// writeMu is held from the append until the map is updated, so the map
	// changes in log order. A restart then rebuilds the same contents.
	// It is always taken before dataMu.
	writeMu sync.Mutex
	log     appendLog
	err     error // Set once the store can no longer accept writes.

	// dataMu is separate so that Get does not wait for a sync.
	dataMu sync.RWMutex
	data   map[string]string

	removed int64 // Set only by Open.
}

// Open opens the store in dir and loads its contents from the log. See wal.Open
// for how it treats dir, opts, and a damaged log. If a record is not a valid
// operation, Open returns an error.
func Open(dir string, opts wal.Options) (*Store, error) {
	log, err := wal.Open(dir, opts)
	if err != nil {
		return nil, fmt.Errorf("kv: open log: %w", err)
	}
	s := newStore(log)
	s.removed = log.RemovedBytes()
	err = log.Replay(1, func(lsn wal.LSN, payload []byte) error {
		o, err := decodeOp(payload)
		if err != nil {
			return fmt.Errorf("LSN %d: %w", lsn, err)
		}
		s.apply(o)
		return nil
	})
	if err != nil {
		log.Close()
		return nil, fmt.Errorf("kv: replay log: %w", err)
	}
	return s, nil
}

func newStore(log appendLog) *Store {
	return &Store{log: log, data: make(map[string]string)}
}

// RemovedBytes returns the size of the incomplete record that Open removed from
// the log, or 0 if the log was intact.
func (s *Store) RemovedBytes() int64 { return s.removed }

// Get returns the value of key and whether key exists. It returns only durable
// values. It still works after a failed write or Close.
func (s *Store) Get(key string) (string, bool) {
	s.dataMu.RLock()
	defer s.dataMu.RUnlock()
	value, ok := s.data[key]
	return value, ok
}

// Set stores value under key. The change is durable once Set returns without
// an error.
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
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.err != nil {
		return s.err
	}
	return s.write(op{kind: opSet, key: key, value: value})
}

// Delete removes key and reports whether it existed. Durability and errors
// work as for Set. Deleting a missing key writes nothing to the log.
func (s *Store) Delete(key string) (bool, error) {
	if len(key) > MaxKeySize {
		return false, ErrKeyTooLarge
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	// Check this before looking for the key. A failed Set may have reached the
	// disk, so a key that looks missing could come back after a restart.
	if s.err != nil {
		return false, s.err
	}
	if _, ok := s.Get(key); !ok {
		return false, nil
	}
	if err := s.write(op{kind: opDelete, key: key}); err != nil {
		return false, err
	}
	return true, nil
}

// write appends o to the log and then applies it. The caller must hold writeMu
// and have checked s.err.
func (s *Store) write(o op) error {
	if _, err := s.log.Append(encodeOp(o)); err != nil {
		s.err = fmt.Errorf("kv: append to log: %w", err)
		return s.err
	}
	s.apply(o)
	return nil
}

func (s *Store) apply(o op) {
	s.dataMu.Lock()
	defer s.dataMu.Unlock()
	if o.kind == opDelete {
		delete(s.data, o.key)
		return
	}
	s.data[o.key] = o.value
}

// Close closes the store after a running write finishes. Every acknowledged
// change is already durable.
func (s *Store) Close() error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if errors.Is(s.err, ErrClosed) {
		return ErrClosed
	}
	s.err = ErrClosed
	return s.log.Close()
}
