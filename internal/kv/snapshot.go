package kv

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/kefyusuf/emanet/internal/fsutil"
	"github.com/kefyusuf/emanet/internal/wal"
)

// A snapshot file holds the contents of the store after the record with the
// given LSN. Numbers are little-endian:
//
//	magic | lsn u64 | count u64
//	count times: key length u16 | value length u32 | key | value
//	crc u32, CRC-32C of everything before it
//
// The file is named after the LSN. It is written under snapshotTemp and then
// renamed, so a file with the final name is always complete.
const (
	snapshotMagic      = "EMKVSNP1"
	snapshotSuffix     = ".snapshot"
	snapshotTemp       = "snapshot.tmp"
	snapshotHeaderSize = len(snapshotMagic) + 8 + 8
	entryHeaderSize    = 2 + 4
	snapshotMinSize    = snapshotHeaderSize + crc32.Size
)

var (
	castagnoli = crc32.MakeTable(crc32.Castagnoli)

	errInvalidSnapshot = errors.New("invalid snapshot")
)

// snapshot is the loaded contents of a snapshot file. The zero value stands for
// no snapshot.
type snapshot struct {
	lsn  wal.LSN
	data map[string]string
	size int64 // Of the file.
}

func snapshotName(lsn wal.LSN) string {
	return fmt.Sprintf("%020d%s", lsn, snapshotSuffix)
}

// snapshotFile is the part of *os.File that writing a snapshot uses.
type snapshotFile interface {
	io.WriteCloser
	Sync() error
}

// fileSystem is what a Store uses to change snapshot files. Tests replace it to
// inject errors.
type fileSystem interface {
	create(path string) (snapshotFile, error)
	rename(from, to string) error
	remove(path string) error
	syncDir(dir string) error
}

// osFS is the real file system.
type osFS struct{}

func (osFS) create(path string) (snapshotFile, error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, err // Returning f would make a non-nil interface.
	}
	return f, nil
}

func (osFS) rename(from, to string) error { return os.Rename(from, to) }
func (osFS) remove(path string) error     { return os.Remove(path) }
func (osFS) syncDir(dir string) error     { return fsutil.SyncDir(dir) }

// writeSnapshot durably stores data as the snapshot at lsn and returns the size
// of the file. It stops early with the error of ctx if ctx ends.
func writeSnapshot(ctx context.Context, fs fileSystem, dir string, lsn wal.LSN, data map[string]string) (int64, error) {
	temp := filepath.Join(dir, snapshotTemp)
	f, err := fs.create(temp)
	if err != nil {
		return 0, err
	}
	size, err := encodeSnapshot(ctx, f, lsn, data)
	if err == nil {
		// The contents must be durable before the final name exists.
		err = f.Sync()
	}
	err = errors.Join(err, f.Close())
	if err == nil {
		err = fs.rename(temp, filepath.Join(dir, snapshotName(lsn)))
	}
	if err != nil {
		// Free the space. If this fails too, the next snapshot overwrites the
		// file.
		fs.remove(temp)
		return 0, err
	}
	if err := fs.syncDir(dir); err != nil {
		return 0, err
	}
	return size, nil
}

func encodeSnapshot(ctx context.Context, w io.Writer, lsn wal.LSN, data map[string]string) (int64, error) {
	crc := crc32.New(castagnoli)
	bw := bufio.NewWriterSize(io.MultiWriter(w, crc), 64<<10)

	// bufio.Writer keeps the first error, and Flush returns it.
	header := make([]byte, 0, snapshotHeaderSize)
	header = append(header, snapshotMagic...)
	header = binary.LittleEndian.AppendUint64(header, uint64(lsn))
	header = binary.LittleEndian.AppendUint64(header, uint64(len(data)))
	bw.Write(header)
	size := int64(snapshotMinSize)
	for key, value := range data {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		var entry [entryHeaderSize]byte
		binary.LittleEndian.PutUint16(entry[0:], uint16(len(key)))
		binary.LittleEndian.PutUint32(entry[2:], uint32(len(value)))
		bw.Write(entry[:])
		bw.WriteString(key)
		if _, err := bw.WriteString(value); err != nil {
			return 0, err // Do not go through the rest of a large map.
		}
		size += int64(entryHeaderSize + len(key) + len(value))
	}
	if err := bw.Flush(); err != nil {
		return 0, err
	}
	_, err := w.Write(binary.LittleEndian.AppendUint32(nil, crc.Sum32()))
	return size, err
}

// decodeSnapshot reads a snapshot of size bytes from r.
func decodeSnapshot(r io.Reader, size int64) (snapshot, error) {
	if size < int64(snapshotMinSize) {
		return snapshot{}, errInvalidSnapshot
	}
	crc := crc32.New(castagnoli)
	left := size - crc32.Size // Bytes before the checksum that are not read yet.
	br := bufio.NewReaderSize(r, 64<<10)
	body := io.TeeReader(br, crc)
	read := func(b []byte) error {
		left -= int64(len(b))
		_, err := io.ReadFull(body, b)
		return err
	}

	header := make([]byte, snapshotHeaderSize)
	if err := read(header); err != nil {
		return snapshot{}, err
	}
	numbers, ok := bytes.CutPrefix(header, []byte(snapshotMagic))
	if !ok {
		return snapshot{}, errInvalidSnapshot
	}
	s := snapshot{
		lsn:  wal.LSN(binary.LittleEndian.Uint64(numbers)),
		data: make(map[string]string), // The count is not verified yet.
		size: size,
	}
	count := binary.LittleEndian.Uint64(numbers[8:])
	for left > 0 {
		var entry [entryHeaderSize]byte
		if left < entryHeaderSize {
			return snapshot{}, errInvalidSnapshot
		}
		if err := read(entry[:]); err != nil {
			return snapshot{}, err
		}
		keyLen := int64(binary.LittleEndian.Uint16(entry[0:]))
		valueLen := int64(binary.LittleEndian.Uint32(entry[2:]))
		// The checksum comes last, so a damaged length must not decide how much
		// memory is allocated.
		if keyLen+valueLen > left {
			return snapshot{}, errInvalidSnapshot
		}
		key, value := make([]byte, keyLen), make([]byte, valueLen)
		if err := errors.Join(read(key), read(value)); err != nil {
			return snapshot{}, err
		}
		if _, ok := s.data[string(key)]; ok {
			return snapshot{}, errInvalidSnapshot
		}
		s.data[string(key)] = string(value)
	}
	var sum [crc32.Size]byte
	if _, err := io.ReadFull(br, sum[:]); err != nil {
		return snapshot{}, err
	}
	if binary.LittleEndian.Uint32(sum[:]) != crc.Sum32() || uint64(len(s.data)) != count || s.lsn == 0 {
		return snapshot{}, errInvalidSnapshot
	}
	return s, nil
}

// loadSnapshot loads the newest snapshot in dir. If it is damaged, loadSnapshot
// returns an error: the log records before it may be gone, so an older snapshot
// could not replace it.
func loadSnapshot(dir string) (snapshot, error) {
	lsns, err := listSnapshots(dir)
	if err != nil || len(lsns) == 0 {
		return snapshot{}, err
	}
	lsn := lsns[len(lsns)-1]
	path := filepath.Join(dir, snapshotName(lsn))
	f, err := os.Open(path)
	if err != nil {
		return snapshot{}, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return snapshot{}, err
	}
	s, err := decodeSnapshot(f, info.Size())
	if err == nil && s.lsn != lsn {
		err = errInvalidSnapshot
	}
	if err != nil {
		return snapshot{}, fmt.Errorf("%s: %w", path, err)
	}
	return s, nil
}

// listSnapshots returns the LSNs of the snapshots in dir in ascending order. It
// refuses other files with the snapshot suffix, because one could be a renamed
// snapshot.
func listSnapshots(dir string) ([]wal.LSN, error) {
	entries, err := os.ReadDir(dir) // Sorted by name, and so by LSN.
	if err != nil {
		return nil, err
	}
	var lsns []wal.LSN
	for _, e := range entries {
		number, ok := strings.CutSuffix(e.Name(), snapshotSuffix)
		if !ok {
			continue
		}
		n, err := strconv.ParseUint(number, 10, 64)
		if err != nil || snapshotName(wal.LSN(n)) != e.Name() {
			return nil, fmt.Errorf("%s is not a valid snapshot name", filepath.Join(dir, e.Name()))
		}
		lsns = append(lsns, wal.LSN(n))
	}
	return lsns, nil
}

// removeOldSnapshots deletes a leftover temporary file and all snapshots before
// newest.
func removeOldSnapshots(fs fileSystem, dir string, newest wal.LSN) error {
	lsns, err := listSnapshots(dir)
	if err != nil {
		return err
	}
	var errs []error
	if err := fs.remove(filepath.Join(dir, snapshotTemp)); err != nil && !errors.Is(err, os.ErrNotExist) {
		errs = append(errs, err)
	}
	for _, lsn := range lsns {
		if lsn < newest {
			if err := fs.remove(filepath.Join(dir, snapshotName(lsn))); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}
