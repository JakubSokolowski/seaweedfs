package leveldb_handle

import (
	"sync/atomic"

	"github.com/syndtr/goleveldb/leveldb/storage"
)

// journalLatch fails every journal write after the first one that failed,
// for as long as one leveldb.DB is open on it. goleveldb itself keeps writing
// after a failed journal sync: the record of the failed write is already in
// the journal, but its sequence number is given to the next write too. A
// replay applies the failed record and skips the next one as out of sequence,
// losing a write that was acknowledged. The latch covers later journals as
// well, since a replay carries the sequence from one journal to the next.
type journalLatch struct {
	storage.Storage
	err atomic.Pointer[error]
}

func (l *journalLatch) Create(fd storage.FileDesc) (storage.Writer, error) {
	if fd.Type != storage.TypeJournal {
		return l.Storage.Create(fd)
	}
	if err := l.failure(); err != nil {
		return nil, err
	}
	w, err := l.Storage.Create(fd)
	if err != nil {
		return nil, err
	}
	return &latchedWriter{Writer: w, latch: l}, nil
}

func (l *journalLatch) failure() error {
	if err := l.err.Load(); err != nil {
		return *err
	}
	return nil
}

func (l *journalLatch) record(err error) error {
	if err != nil {
		l.err.CompareAndSwap(nil, &err)
	}
	return err
}

type latchedWriter struct {
	storage.Writer
	latch *journalLatch
}

func (w *latchedWriter) Write(p []byte) (int, error) {
	if err := w.latch.failure(); err != nil {
		return 0, err
	}
	n, err := w.Writer.Write(p)
	return n, w.latch.record(err)
}

func (w *latchedWriter) Sync() error {
	if err := w.latch.failure(); err != nil {
		return err
	}
	return w.latch.record(w.Writer.Sync())
}
