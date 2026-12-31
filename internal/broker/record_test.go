package broker

import (
	"bytes"
	"math"
	"reflect"
	"strings"
	"testing"
)

var (
	longName     = strings.Repeat("n", maxNameSize)
	validRecords = []record{
		{kind: kindEnqueue, queue: "mail", jobType: "send", payload: []byte("hi")},
		{kind: kindEnqueue, queue: "a.b_c-0", jobType: "z", payload: []byte{}},
		{kind: kindEnqueue, queue: longName, jobType: longName, payload: bytes.Repeat([]byte{0xff}, maxPayloadSize)},
		{kind: kindReserve, id: 1, attempt: 1, at: 1},
		{kind: kindExtend, id: math.MaxUint64, attempt: math.MaxUint32, at: math.MaxInt64},
		{kind: kindAck, id: 7},
		{kind: kindFail, id: 7, at: 9},
		{kind: kindDead, id: 7},
		{kind: kindRequeue, id: 7},
		{kind: kindDelete, id: 7},
		// A clock before 1970 must not make the log unreadable.
		{kind: kindReserve, id: 7, attempt: 1, at: -1},
		{kind: kindExtend, id: 7, attempt: 1, at: math.MinInt64},
		{kind: kindFail, id: 7, at: -1},
	}
)

func TestRecordRoundTrip(t *testing.T) {
	for _, want := range validRecords {
		got, err := decodeRecord(encodeRecord(want))
		if err != nil {
			t.Fatalf("kind %d: %v", want.kind, err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("round trip changed a record of kind %d", want.kind)
		}
	}
}

const (
	id7  = "\x07\x00\x00\x00\x00\x00\x00\x00"
	num2 = "\x02\x00\x00\x00"
	num9 = "\x09\x00\x00\x00\x00\x00\x00\x00"
	zero = "\x00\x00\x00\x00\x00\x00\x00\x00"
)

// The layout is stored on disk, so it must not change by accident.
func TestRecordLayout(t *testing.T) {
	for _, tt := range []struct {
		r    record
		want string
	}{
		{record{kind: kindEnqueue, queue: "q", jobType: "ty", payload: []byte("data")}, "\x01\x01q\x02tydata"},
		{record{kind: kindReserve, id: 7, attempt: 2, at: 9}, "\x02" + id7 + num2 + num9},
		{record{kind: kindExtend, id: 7, attempt: 2, at: 9}, "\x03" + id7 + num2 + num9},
		{record{kind: kindAck, id: 7}, "\x04" + id7},
		{record{kind: kindFail, id: 7, at: 9}, "\x05" + id7 + num9},
		{record{kind: kindDead, id: 7}, "\x06" + id7},
		{record{kind: kindRequeue, id: 7}, "\x07" + id7},
		{record{kind: kindDelete, id: 7}, "\x08" + id7},
	} {
		if got := string(encodeRecord(tt.r)); got != tt.want {
			t.Errorf("kind %d: got %q, want %q", tt.r.kind, got, tt.want)
		}
	}
}

var invalidRecords = map[string]string{
	"empty":                "",
	"zero kind":            "\x00" + id7,
	"unknown kind":         "\x09" + id7,
	"enqueue without name": "\x01",
	"empty queue":          "\x01\x00\x02ty",
	"empty type":           "\x01\x01q\x00data",
	"queue cut short":      "\x01\x05q",
	"queue one byte short": "\x01\x02q",
	"type cut short":       "\x01\x01q\x05t",
	"name length 255":      "\x01\xff" + strings.Repeat("n", 255) + "\x01t",
	"missing type":         "\x01\x01q",
	"capital in queue":     "\x01\x01Q\x01t",
	"space in type":        "\x01\x01q\x01 ",
	"long name":            "\x01\x81" + strings.Repeat("n", maxNameSize+1) + "\x01t",
	"large payload":        "\x01\x01q\x01t" + strings.Repeat("p", maxPayloadSize+1),
	"short id":             "\x04\x07",
	"ack too long":         "\x04" + id7 + "x",
	"zero id":              "\x04" + zero,
	"reserve cut short":    "\x02" + id7 + num2,
	"reserve too long":     "\x02" + id7 + num2 + num9 + "x",
	"zero attempt":         "\x02" + id7 + "\x00\x00\x00\x00" + num9,
	"zero deadline":        "\x03" + id7 + num2 + zero,
	"fail cut short":       "\x05" + id7,
	"fail too long":        "\x05" + id7 + num9 + "x",
	"zero retry time":      "\x05" + id7 + zero,
}

func TestDecodeRecordInvalid(t *testing.T) {
	for name, payload := range invalidRecords {
		t.Run(name, func(t *testing.T) {
			if _, err := decodeRecord([]byte(payload)); err == nil {
				t.Error("decodeRecord succeeded, want an error")
			}
		})
	}
}

func TestDecodeRecordErrorHidesPayload(t *testing.T) {
	_, err := decodeRecord([]byte("\x01\x01Q\x01tsecret-payload"))
	if err == nil || strings.Contains(err.Error(), "secret") {
		t.Errorf("err = %v, want an error without the payload", err)
	}
}

func FuzzDecodeRecord(f *testing.F) {
	for _, payload := range invalidRecords {
		if len(payload) < 1024 {
			f.Add([]byte(payload))
		}
	}
	for _, r := range validRecords {
		if len(r.payload) < 1024 {
			f.Add(encodeRecord(r))
		}
	}
	f.Fuzz(func(t *testing.T, payload []byte) {
		r, err := decodeRecord(payload)
		if err != nil {
			return
		}
		// Each record has exactly one encoding.
		if got := encodeRecord(r); !bytes.Equal(got, payload) {
			t.Errorf("encodeRecord(decodeRecord(%q)) = %q", payload, got)
		}
	})
}
