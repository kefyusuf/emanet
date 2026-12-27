package wal

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/kefyusuf/emanet/internal/fsutil"
)

const segmentSuffix = ".wal"

// segment is one file of the log. Only the last segment of a log changes.
type segment struct {
	path  string
	first LSN // LSN of the first record, also when there is none yet.
	file  segmentFile
	size  int64 // Bytes of acknowledged records.
}

// segmentFile is the part of *os.File that a Log uses.
type segmentFile interface {
	io.ReaderAt
	io.WriterAt
	io.Closer
	Sync() error
	Truncate(size int64) error
}

// fileSystem is what a Log uses to manage segment files. Tests replace it to
// inject errors.
type fileSystem interface {
	list(dir string) (names []string, err error)
	open(path string, flag int) (segmentFile, error)
	remove(path string) error
	syncDir(dir string) error
}

// osFS is the real file system.
type osFS struct{}

func (osFS) list(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	names := make([]string, len(entries))
	for i, e := range entries {
		names[i] = e.Name()
	}
	return names, nil
}

func (osFS) open(path string, flag int) (segmentFile, error) {
	f, err := os.OpenFile(path, flag, 0o600)
	if err != nil {
		return nil, err // Returning f would make a non-nil interface.
	}
	return f, nil
}

func (osFS) remove(path string) error { return os.Remove(path) }

func (osFS) syncDir(dir string) error { return fsutil.SyncDir(dir) }

// segmentName returns the name of the segment whose first record is first. It
// has room for every LSN, so names sort in log order.
func segmentName(first LSN) string {
	return fmt.Sprintf("%020d%s", first, segmentSuffix)
}

// listSegments returns the first LSN of each segment in dir, in order. It
// refuses other files with the segment suffix, because one could be a renamed
// segment. Files without the suffix are ignored.
func listSegments(fs fileSystem, dir string) ([]LSN, error) {
	names, err := fs.list(dir)
	if err != nil {
		return nil, fmt.Errorf("wal: list segments: %w", err)
	}
	var firsts []LSN
	for _, name := range names {
		number, ok := strings.CutSuffix(name, segmentSuffix)
		if !ok {
			continue
		}
		n, err := strconv.ParseUint(number, 10, 64)
		if err != nil || n == 0 || segmentName(LSN(n)) != name {
			return nil, fmt.Errorf("wal: %s is not a valid segment name", filepath.Join(dir, name))
		}
		firsts = append(firsts, LSN(n))
	}
	slices.Sort(firsts)
	return firsts, nil
}

// scan reads the records in the first size bytes until a clean end and calls
// fn for each one. It checks that LSNs start at s.first and have no gaps.
func (s segment) scan(size int64, fn func(LSN, []byte) error) error {
	br := bufio.NewReaderSize(io.NewSectionReader(s.file, 0, size), 64<<10)
	var offset int64
	for want := s.first; ; want++ {
		n, payload, err := readRecord(br)
		if err == io.EOF {
			return nil
		}
		if errors.Is(err, os.ErrClosed) {
			return ErrClosed // Close was called during Replay.
		}
		if err != nil {
			return fmt.Errorf("%w: %s at offset %d", err, s.path, offset)
		}
		if LSN(n) != want {
			return fmt.Errorf("%w: %s at offset %d: LSN is %d, want %d", errCorrupt, s.path, offset, n, want)
		}
		if err := fn(want, payload); err != nil {
			return err
		}
		offset += headerSize + int64(len(payload))
	}
}
