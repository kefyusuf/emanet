package kvserver

import (
	"errors"
	"strings"

	"github.com/kefyusuf/emanet/internal/kv"
	"github.com/kefyusuf/emanet/internal/resp"
)

// execute runs one command and writes its reply. args is not empty. Error
// replies are fixed texts: client input could contain a line break and add a
// false reply, and store errors contain file paths.
func (s *Server) execute(w *resp.Writer, args [][]byte) {
	name, args := strings.ToUpper(string(args[0])), args[1:]
	switch name {
	case "PING":
		if len(args) > 1 {
			wrongArgs(w)
		} else if len(args) == 1 {
			w.BulkString(string(args[0]))
		} else {
			w.SimpleString("PONG")
		}

	case "GET":
		if len(args) != 1 {
			wrongArgs(w)
		} else if value, ok := s.store.Get(string(args[0])); ok {
			w.BulkString(value)
		} else {
			w.Null()
		}

	case "SET":
		if len(args) != 2 {
			wrongArgs(w)
		} else if err := s.store.Set(string(args[0]), string(args[1])); err != nil {
			s.storeError(w, err)
		} else {
			w.SimpleString("OK")
		}

	case "DEL":
		if len(args) != 1 {
			wrongArgs(w)
		} else if existed, err := s.store.Delete(string(args[0])); err != nil {
			s.storeError(w, err)
		} else if existed {
			w.Integer(1)
		} else {
			w.Integer(0)
		}

	default:
		w.Error("ERR unknown command")
	}
}

func wrongArgs(w *resp.Writer) { w.Error("ERR wrong number of arguments") }

func (s *Server) storeError(w *resp.Writer, err error) {
	switch {
	case errors.Is(err, kv.ErrKeyTooLarge):
		w.Error("ERR key is too large")
	case errors.Is(err, kv.ErrValueTooLarge):
		w.Error("ERR value is too large")
	default:
		// The store refuses every write after its first failure. Log only that
		// one, or clients could fill the disk with log lines.
		s.logStoreFailure.Do(func() {
			s.cfg.Logger.Error("store failed, writes are refused until restart", "error", err)
		})
		w.Error("ERR storage failure")
	}
}
