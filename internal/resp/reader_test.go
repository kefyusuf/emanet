package resp

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"runtime"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
)

const (
	testMaxArgs = 4
	testMaxSize = 100
)

// encode returns args as a RESP array of bulk strings.
func encode(args ...string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
	}
	return b.String()
}

func toStrings(args [][]byte) []string {
	var s []string
	for _, a := range args {
		s = append(s, string(a))
	}
	return s
}

func TestReadCommand(t *testing.T) {
	commands := [][]string{
		{"PING"},
		{"SET", "key", "value"},
		{"SET", "", ""},
		{"SET", "a\r\nb", "\x00\xff*1\r\n"},
		{"1", "2", "3", "4"},
		{strings.Repeat("x", testMaxSize)},
	}
	var input string
	for _, c := range commands {
		input += encode(c...)
	}
	// The second reader returns one byte at a time.
	for name, src := range map[string]io.Reader{
		"whole":  strings.NewReader(input),
		"pieces": iotest.OneByteReader(strings.NewReader(input)),
	} {
		t.Run(name, func(t *testing.T) {
			r := NewReader(src, testMaxArgs, testMaxSize)
			for _, want := range commands {
				got, err := r.ReadCommand()
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(toStrings(got), want) {
					t.Errorf("got %q, want %q", got, want)
				}
			}
			if _, err := r.ReadCommand(); err != io.EOF {
				t.Errorf("at the end: got %v, want io.EOF", err)
			}
		})
	}
}

var invalidCommands = map[string]string{
	"inline command":         "PING\r\n",
	"HTTP request":           "POST / HTTP/1.1\r\n\r\n",
	"no arguments":           "*0\r\n",
	"negative count":         "*-1\r\n",
	"count with a plus":      "*+1\r\n",
	"count with a zero":      "*01\r\n",
	"no count":               "*\r\n",
	"too many arguments":     "*5\r\n",
	"huge count":             "*99999999999999999999\r\n",
	"count without CR":       "*1\n$1\r\na\r\n",
	"endless count":          "*" + strings.Repeat("1", 10_000),
	"argument is a number":   "*1\r\n:1\r\n",
	"null argument":          "*1\r\n$-1\r\n",
	"argument too large":     "*1\r\n$101\r\n",
	"arguments too large":    "*2\r\n$60\r\n" + strings.Repeat("x", 60) + "\r\n$41\r\n",
	"argument too long":      "*1\r\n$1\r\nab\r\n",
	"argument without CR LF": "*1\r\n$1\r\naXY",
}

func TestReadCommandInvalid(t *testing.T) {
	for name, input := range invalidCommands {
		t.Run(name, func(t *testing.T) {
			_, err := NewReader(strings.NewReader(input), testMaxArgs, testMaxSize).ReadCommand()
			var pe ProtocolError
			if !errors.As(err, &pe) {
				t.Errorf("got %v, want a ProtocolError", err)
			}
		})
	}
}

func TestReadCommandCut(t *testing.T) {
	input := encode("SET", "key", "value")
	for n := 1; n < len(input); n++ {
		_, err := NewReader(strings.NewReader(input[:n]), testMaxArgs, testMaxSize).ReadCommand()
		if err != io.ErrUnexpectedEOF {
			t.Errorf("cut at byte %d: got %v, want io.ErrUnexpectedEOF", n, err)
		}
	}
}

// A client must not be able to reserve memory by announcing data.
func TestReadCommandAllocation(t *testing.T) {
	const size = 64 << 20
	r := NewReader(strings.NewReader(fmt.Sprintf("*1\r\n$%d\r\nabc", size)), 1, size)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := r.ReadCommand()
	runtime.ReadMemStats(&after)
	if err != io.ErrUnexpectedEOF {
		t.Errorf("got %v, want io.ErrUnexpectedEOF", err)
	}
	if got := after.TotalAlloc - before.TotalAlloc; got > 1<<20 {
		t.Errorf("allocated %d bytes for 3 bytes of data", got)
	}
}

func TestWait(t *testing.T) {
	r := NewReader(strings.NewReader(encode("PING")), testMaxArgs, testMaxSize)
	if err := r.Wait(); err != nil {
		t.Fatal(err)
	}
	if got, err := r.ReadCommand(); err != nil || len(got) != 1 {
		t.Errorf("ReadCommand after Wait = %q, %v, want PING", got, err)
	}
	if err := r.Wait(); err != io.EOF {
		t.Errorf("Wait at the end: got %v, want io.EOF", err)
	}
}

func FuzzReadCommand(f *testing.F) {
	for _, input := range invalidCommands {
		f.Add([]byte(input))
	}
	f.Add([]byte(encode("SET", "key", "value") + encode("PING")))
	f.Fuzz(func(t *testing.T, input []byte) {
		src := bytes.NewReader(input)
		r := NewReader(src, testMaxArgs, testMaxSize)
		args, err := r.ReadCommand()
		if err != nil {
			return
		}
		// Each command has exactly one encoding, so this also shows that
		// nothing after the command was consumed.
		used := len(input) - src.Len() - r.br.Buffered()
		if got := encode(toStrings(args)...); got != string(input[:used]) {
			t.Errorf("read %q from %q", args, input[:used])
		}
		if n := len(bytes.Join(args, nil)); len(args) > testMaxArgs || n > testMaxSize {
			t.Errorf("got %d arguments with %d bytes, over the limits", len(args), n)
		}
	})
}

func TestWriter(t *testing.T) {
	var b bytes.Buffer
	w := NewWriter(&b)
	w.SimpleString("OK")
	w.Error("ERR no")
	w.Integer(-12)
	w.BulkString("a\r\nb")
	w.BulkString("")
	w.Null()
	if b.Len() != 0 {
		t.Error("the writer wrote before Flush")
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	want := "+OK\r\n-ERR no\r\n:-12\r\n$4\r\na\r\nb\r\n$0\r\n\r\n$-1\r\n"
	if got := b.String(); got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
