package leveldb_handle

import (
	"sync"

	"github.com/syndtr/goleveldb/leveldb/storage"
)

// failStopStorage makes the first failed write or sync of a file final for
// that file. The kernel may drop the dirty pages a failed fsync could not
// write and report success for the next fsync, so appending to the same
// journal or manifest would acknowledge records behind a hole that a crash
// exposes: recovery discards the rest of the journal block after it. Refusing
// further appends leaves only unacknowledged records at or past the failure,
// and forces a reopen, which rewrites the surviving ones into new files.
type failStopStorage struct {
	storage.Storage
}

func (s failStopStorage) Create(fd storage.FileDesc) (storage.Writer, error) {
	w, err := s.Storage.Create(fd)
	if err != nil {
		return nil, err
	}
	return &failStopWriter{Writer: w}, nil
}

type failStopWriter struct {
	storage.Writer
	mu  sync.Mutex
	err error
}

func (w *failStopWriter) Write(p []byte) (n int, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err != nil {
		return 0, w.err
	}
	n, w.err = w.Writer.Write(p)
	return n, w.err
}

func (w *failStopWriter) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err == nil {
		w.err = w.Writer.Sync()
	}
	return w.err
}
