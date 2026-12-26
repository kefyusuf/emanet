package resp

import (
	"bufio"
	"io"
	"strconv"
)

// Writer writes replies to a client. Replies are buffered until Flush, which
// also reports any earlier write error.
type Writer struct {
	bw *bufio.Writer
}

// NewWriter returns a Writer that writes to w.
func NewWriter(w io.Writer) *Writer {
	return &Writer{bw: bufio.NewWriter(w)}
}

// SimpleString writes a short status such as OK. s must not contain CR or LF:
// they would end the reply and start another one.
func (w *Writer) SimpleString(s string) { w.line('+', s) }

// Error writes an error reply. By convention, s starts with a code in capitals.
// It must not contain CR or LF, so never build it from client input.
func (w *Writer) Error(s string) { w.line('-', s) }

// Integer writes a number.
func (w *Writer) Integer(n int64) { w.line(':', strconv.FormatInt(n, 10)) }

// BulkString writes a string that can contain any bytes.
func (w *Writer) BulkString(s string) {
	w.line('$', strconv.Itoa(len(s)))
	w.bw.WriteString(s)
	w.bw.WriteString("\r\n")
}

// Null writes the reply for a value that does not exist.
func (w *Writer) Null() { w.line('$', "-1") }

// Flush sends the buffered replies.
func (w *Writer) Flush() error { return w.bw.Flush() }

func (w *Writer) line(prefix byte, s string) {
	w.bw.WriteByte(prefix)
	w.bw.WriteString(s)
	w.bw.WriteString("\r\n")
}
