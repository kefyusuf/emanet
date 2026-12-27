package wal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"runtime"
	"testing"
	"testing/iotest"
)

func mustAppend(t testing.TB, dst []byte, lsn uint64, payload []byte) []byte {
	t.Helper()
	b, err := appendRecord(dst, lsn, 0, payload)
	if err != nil {
		t.Fatalf("appendRecord(lsn=%d, %d-byte payload): %v", lsn, len(payload), err)
	}
	return b
}

// rawRecord builds a record independently of appendRecord.
func rawRecord(lsn uint64, payload []byte) []byte {
	b := rawHeader(uint32(len(payload)), lsn)
	crc := crc32.Update(0, crc32.MakeTable(crc32.Castagnoli), b[4:12])
	crc = crc32.Update(crc, crc32.MakeTable(crc32.Castagnoli), payload)
	b = binary.LittleEndian.AppendUint32(b, crc)
	return append(b, payload...)
}

// rawHeader builds the header up to and including a valid header_crc.
func rawHeader(length uint32, lsn uint64) []byte {
	b := binary.LittleEndian.AppendUint32(nil, length)
	b = binary.LittleEndian.AppendUint64(b, lsn)
	crc := crc32.Checksum(b, crc32.MakeTable(crc32.Castagnoli))
	return binary.LittleEndian.AppendUint32(b, crc)
}

func TestAppendRecordFormat(t *testing.T) {
	prefix := []byte("existing")
	got := mustAppend(t, bytes.Clone(prefix), 0x0102030405060708, []byte("hello"))
	want := append(bytes.Clone(prefix), rawRecord(0x0102030405060708, []byte("hello"))...)
	if !bytes.Equal(got, want) {
		t.Errorf("encoded bytes differ\n got %x\nwant %x", got, want)
	}
}

func TestRecordUnsynced(t *testing.T) {
	for _, unsynced := range []uint32{0, 1, maxUnsynced} {
		b, err := appendRecord(nil, 5000, unsynced, make([]byte, maxPayloadSize))
		if err != nil {
			t.Fatal(err)
		}
		want := rawHeader(unsynced<<21|maxPayloadSize, 5000)
		if !bytes.HasPrefix(b, want) {
			t.Errorf("header = %x, want %x", b[:len(want)], want)
		}
		length, got, lsn, ok := parseHeader((*[headerSize]byte)(b))
		if length != maxPayloadSize || got != unsynced || lsn != 5000 || !ok {
			t.Errorf("parseHeader = (%d, %d, %d, %v), want (%d, %d, 5000, true)", length, got, lsn, ok, maxPayloadSize, unsynced)
		}
		if _, payload, err := readRecord(bytes.NewReader(b)); err != nil || len(payload) != maxPayloadSize {
			t.Errorf("readRecord = (%d bytes, %v)", len(payload), err)
		}
	}
}

func TestRecordRoundTrip(t *testing.T) {
	tests := []struct {
		name    string
		lsn     uint64
		payload []byte
	}{
		{"typical", 42, []byte("hello")},
		{"empty payload", 1, nil},
		{"zero LSN and empty payload", 0, nil},
		{"maximum LSN", math.MaxUint64, []byte("x")},
		{"binary payload", 7, []byte{0x00, 0xff, '\r', '\n', 0x00}},
		{"maximum payload", 9, bytes.Repeat([]byte{0xab}, maxPayloadSize)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := mustAppend(t, nil, tt.lsn, tt.payload)
			lsn, payload, err := readRecord(bytes.NewReader(b))
			if err != nil {
				t.Fatalf("readRecord: %v", err)
			}
			if lsn != tt.lsn {
				t.Errorf("lsn = %d, want %d", lsn, tt.lsn)
			}
			if !bytes.Equal(payload, tt.payload) {
				t.Errorf("payload differs: got %d bytes, want %d", len(payload), len(tt.payload))
			}
		})
	}
}

func TestReadRecordSequence(t *testing.T) {
	payloads := []string{"first", "", "third"}
	var b []byte
	for i, p := range payloads {
		b = mustAppend(t, b, uint64(i+1), []byte(p))
	}

	readers := map[string]io.Reader{
		"full reads":     bytes.NewReader(b),
		"one-byte reads": iotest.OneByteReader(bytes.NewReader(b)),
	}
	for name, r := range readers {
		t.Run(name, func(t *testing.T) {
			for i, want := range payloads {
				lsn, payload, err := readRecord(r)
				if err != nil {
					t.Fatalf("record %d: %v", i, err)
				}
				if lsn != uint64(i+1) || string(payload) != want {
					t.Errorf("record %d = (%d, %q), want (%d, %q)", i, lsn, payload, i+1, want)
				}
			}
			if _, _, err := readRecord(r); err != io.EOF {
				t.Errorf("after the last record: err = %v, want io.EOF", err)
			}
		})
	}
}

func TestReadRecordTruncated(t *testing.T) {
	b := mustAppend(t, nil, 42, []byte("hello"))
	for n := 1; n < len(b); n++ {
		if _, _, err := readRecord(bytes.NewReader(b[:n])); !errors.Is(err, errTruncated) {
			t.Errorf("cut to %d of %d bytes: err = %v, want errTruncated", n, len(b), err)
		}
	}
}

func TestReadRecordBitFlip(t *testing.T) {
	original := mustAppend(t, nil, 42, []byte("hello"))
	for bit := range len(original) * 8 {
		b := bytes.Clone(original)
		b[bit/8] ^= 1 << (bit % 8)

		// This includes the length field: a damaged length must not look like a
		// cut record.
		if _, _, err := readRecord(bytes.NewReader(b)); !errors.Is(err, errCorrupt) {
			t.Errorf("byte %d, bit %d flipped: err = %v, want errCorrupt", bit/8, bit%8, err)
		}
	}
}

// A valid header followed by the valid payload of another record must not be
// accepted.
func TestReadRecordMixedRecords(t *testing.T) {
	first := rawRecord(1, []byte("hello"))
	second := rawRecord(2, []byte("world"))
	mixed := append(bytes.Clone(first[:16]), second[16:]...)
	if _, _, err := readRecord(bytes.NewReader(mixed)); !errors.Is(err, errCorrupt) {
		t.Errorf("err = %v, want errCorrupt", err)
	}
}

// A crash can leave zero-filled space at the end of a file. It must not decode
// as an empty record with LSN 0.
func TestReadRecordZeroFilled(t *testing.T) {
	if _, _, err := readRecord(bytes.NewReader(make([]byte, 64))); !errors.Is(err, errCorrupt) {
		t.Errorf("err = %v, want errCorrupt", err)
	}
}

func TestReadRecordRejectsLengthBeforeAllocating(t *testing.T) {
	for _, length := range []uint32{maxPayloadSize + 1, math.MaxUint32} {
		t.Run(fmt.Sprint(length), func(t *testing.T) {
			// The header checksum is valid, so only the limit can reject this.
			b := append(rawHeader(length, 1), 0, 0, 0, 0)

			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			_, _, err := readRecord(bytes.NewReader(b))
			runtime.ReadMemStats(&after)

			if !errors.Is(err, errCorrupt) {
				t.Errorf("err = %v, want errCorrupt", err)
			}
			if got := after.TotalAlloc - before.TotalAlloc; got >= maxPayloadSize {
				t.Errorf("allocated %d bytes for a rejected record", got)
			}
		})
	}
}

func TestAppendRecordTooLarge(t *testing.T) {
	if _, err := appendRecord(nil, 1, 0, make([]byte, maxPayloadSize+1)); !errors.Is(err, errTooLarge) {
		t.Errorf("err = %v, want errTooLarge", err)
	}
}

// Recovery cuts the log at a truncated record, so a temporary I/O error must
// not look like one.
func TestReadRecordPassesThroughReadErrors(t *testing.T) {
	errDisk := errors.New("disk error")
	b := rawRecord(42, []byte("hello"))
	for n := range len(b) {
		r := io.MultiReader(bytes.NewReader(b[:n]), iotest.ErrReader(errDisk))
		_, _, err := readRecord(r)
		if !errors.Is(err, errDisk) || errors.Is(err, errTruncated) || errors.Is(err, errCorrupt) {
			t.Errorf("read error after %d bytes: err = %v, want only %v", n, err, errDisk)
		}
	}
}

func FuzzReadRecord(f *testing.F) {
	valid := rawRecord(42, []byte("hello"))
	f.Add([]byte{})
	f.Add(valid)
	f.Add(valid[:len(valid)-1])
	f.Add(bytes.Repeat([]byte{0xff}, headerSize))

	f.Fuzz(func(t *testing.T, b []byte) {
		lsn, payload, err := readRecord(bytes.NewReader(b))
		if err != nil {
			if err != io.EOF && !errors.Is(err, errTruncated) && !errors.Is(err, errCorrupt) {
				t.Fatalf("unexpected error: %v", err)
			}
			return
		}
		// Every accepted record has exactly one encoding.
		_, unsynced, _, _ := parseHeader((*[headerSize]byte)(b))
		again, err := appendRecord(nil, lsn, unsynced, payload)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.HasPrefix(b, again) {
			t.Fatalf("record does not encode back to its input\n got %x\nfrom %x", again, b)
		}
	})
}
