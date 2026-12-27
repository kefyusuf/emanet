package resp

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"strconv"
)

// ProtocolError reports input that is not a valid command. The start of the
// next command is then unknown, so the connection cannot be used any more. The
// text never contains input.
type ProtocolError string

func (e ProtocolError) Error() string { return string(e) }

// Reader reads commands sent by a client. A command is an array of bulk
// strings:
//
//	*<count>\r\n  then for each argument:  $<length>\r\n<bytes>\r\n
type Reader struct {
	br      *bufio.Reader
	maxArgs int
	maxSize int
}

// NewReader returns a Reader that rejects commands with more than maxArgs
// arguments, or with more than maxSize bytes in all arguments together.
func NewReader(r io.Reader, maxArgs, maxSize int) *Reader {
	return &Reader{br: bufio.NewReader(r), maxArgs: maxArgs, maxSize: maxSize}
}

// Wait blocks until the first byte of the next command is available. It returns
// io.EOF if the input ends instead.
func (r *Reader) Wait() error {
	_, err := r.br.Peek(1)
	return err
}

// ReadCommand reads one command, which has at least one argument. It returns
// io.EOF if the input ends before the command starts, io.ErrUnexpectedEOF if it
// ends inside the command, and a ProtocolError if the command is not valid.
func (r *Reader) ReadCommand() ([][]byte, error) {
	if err := r.Wait(); err != nil {
		return nil, err
	}
	args, err := r.readArray()
	if err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	return args, err
}

func (r *Reader) readArray() ([][]byte, error) {
	count, err := r.readLength('*')
	if err != nil {
		return nil, err
	}
	if count == 0 {
		return nil, ProtocolError("empty command")
	}
	if count > r.maxArgs {
		return nil, ProtocolError("too many arguments")
	}
	args := make([][]byte, 0, count)
	remaining := r.maxSize
	for range count {
		n, err := r.readLength('$')
		if err != nil {
			return nil, err
		}
		if n > remaining {
			return nil, ProtocolError("command is too large")
		}
		remaining -= n
		arg, err := r.readBytes(n)
		if err != nil {
			return nil, err
		}
		args = append(args, arg)
	}
	return args, nil
}

// readLength reads a line made of prefix and a decimal number.
func (r *Reader) readLength(prefix byte) (int, error) {
	// Check the first byte before waiting for the rest of the line.
	b, err := r.br.ReadByte()
	if err != nil {
		return 0, err
	}
	if b != prefix {
		return 0, ProtocolError("expected '" + string(prefix) + "'")
	}
	line, err := r.br.ReadSlice('\n')
	if errors.Is(err, bufio.ErrBufferFull) {
		return 0, ProtocolError("invalid length")
	}
	if err != nil {
		return 0, err
	}
	digits, ok := bytes.CutSuffix(line, []byte("\r\n"))
	if !ok {
		return 0, ProtocolError("expected CR LF")
	}
	// Atoi alone would also accept a sign and leading zeros.
	n, err := strconv.Atoi(string(digits))
	if err != nil || n < 0 || strconv.Itoa(n) != string(digits) {
		return 0, ProtocolError("invalid length")
	}
	return n, nil
}

// readBytes reads n bytes and the CR LF after them.
func (r *Reader) readBytes(n int) ([]byte, error) {
	// Let the buffer grow with the data that arrives. Allocating n bytes at once
	// would let a client reserve memory without sending anything.
	var buf bytes.Buffer
	if _, err := io.CopyN(&buf, r.br, int64(n)); err != nil {
		return nil, err
	}
	var end [2]byte
	if _, err := io.ReadFull(r.br, end[:]); err != nil {
		return nil, err
	}
	if end != [2]byte{'\r', '\n'} {
		return nil, ProtocolError("expected CR LF")
	}
	return buf.Bytes(), nil
}
