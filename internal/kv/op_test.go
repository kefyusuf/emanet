package kv

import (
	"bytes"
	"strings"
	"testing"
)

func TestOpRoundTrip(t *testing.T) {
	for _, want := range []op{
		{kind: opSet, key: "k", value: "v"},
		{kind: opSet, key: "", value: ""},
		{kind: opSet, key: "a\x00b\r\n", value: "\xff\x00"},
		{kind: opSet, key: strings.Repeat("k", MaxKeySize), value: strings.Repeat("v", MaxValueSize)},
		{kind: opDelete, key: "k"},
	} {
		got, err := decodeOp(encodeOp(want))
		if err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Errorf("round trip of kind %d with a %d-byte key changed the operation", want.kind, len(want.key))
		}
	}
}

// The layout is stored on disk, so it must not change by accident.
func TestOpLayout(t *testing.T) {
	for _, tt := range []struct {
		op   op
		want string
	}{
		{op{kind: opSet, key: "key", value: "val"}, "\x01\x03\x00keyval"},
		{op{kind: opDelete, key: "key"}, "\x02\x03\x00key"},
	} {
		if got := string(encodeOp(tt.op)); got != tt.want {
			t.Errorf("encodeOp(%+v) = %q, want %q", tt.op, got, tt.want)
		}
	}
}

var invalidOps = map[string]string{
	"empty":                  "",
	"short header":           "\x01\x00",
	"zero kind":              "\x00\x01\x00k",
	"unknown kind":           "\x03\x01\x00k",
	"key longer than record": "\x01\x04\x00key",
	"delete with a value":    "\x02\x01\x00kv",
}

func TestDecodeOpInvalid(t *testing.T) {
	for name, payload := range invalidOps {
		t.Run(name, func(t *testing.T) {
			if _, err := decodeOp([]byte(payload)); err == nil {
				t.Error("decodeOp succeeded, want an error")
			}
		})
	}
}

func FuzzDecodeOp(f *testing.F) {
	for _, payload := range invalidOps {
		f.Add([]byte(payload))
	}
	f.Add(encodeOp(op{kind: opSet, key: "key", value: "value"}))
	f.Add(encodeOp(op{kind: opDelete, key: "key"}))
	f.Fuzz(func(t *testing.T, payload []byte) {
		o, err := decodeOp(payload)
		if err != nil {
			return
		}
		// Each operation has exactly one encoding.
		if got := encodeOp(o); !bytes.Equal(got, payload) {
			t.Errorf("encodeOp(decodeOp(%q)) = %q", payload, got)
		}
	})
}
