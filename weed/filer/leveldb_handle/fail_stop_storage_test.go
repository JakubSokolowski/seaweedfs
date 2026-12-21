package leveldb_handle

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/syndtr/goleveldb/leveldb/opt"
	"github.com/syndtr/goleveldb/leveldb/storage"
)

type byteRange struct{ from, to int64 }

// lossyStorage fails syncs the way Linux does: the unwritten range is
// forgotten, the next sync reports success, and only a crash shows the hole.
type lossyStorage struct {
	storage.Storage
	failSync atomic.Bool
	journals map[string]*lossyWriter
}

func (s *lossyStorage) Create(fd storage.FileDesc) (storage.Writer, error) {
	w, err := s.Storage.Create(fd)
	if err != nil {
		return nil, err
	}
	lw := &lossyWriter{Writer: w, s: s}
	if fd.Type == storage.TypeJournal {
		s.journals[fmt.Sprintf("%06d.log", fd.Num)] = lw
	}
	return lw, nil
}

type lossyWriter struct {
	storage.Writer
	s               *lossyStorage
	written, synced int64
	holes           []byteRange
}

func (w *lossyWriter) Write(p []byte) (int, error) {
	n, err := w.Writer.Write(p)
	w.written += int64(n)
	return n, err
}

func (w *lossyWriter) Sync() error {
	from := w.synced
	w.synced = w.written
	if w.s.failSync.Load() {
		w.holes = append(w.holes, byteRange{from, w.written})
		return syscall.EIO
	}
	return w.Writer.Sync()
}

// crash copies dir as a power loss would leave it.
func (s *lossyStorage) crash(t *testing.T, dir string) string {
	t.Helper()
	after := t.TempDir()
	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		data, err := os.ReadFile(filepath.Join(dir, f.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if w := s.journals[f.Name()]; w != nil {
			for _, hole := range w.holes {
				clear(data[hole.from:hole.to])
			}
			data = data[:w.synced]
		}
		if err := os.WriteFile(filepath.Join(after, f.Name()), data, 0644); err != nil {
			t.Fatal(err)
		}
	}
	return after
}

func TestSyncedWritesSurviveCrashAfterFailedSync(t *testing.T) {
	interval := reopenInterval
	reopenInterval = 0
	t.Cleanup(func() { reopenInterval = interval })

	dir := t.TempDir()
	files, err := storage.OpenFile(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	st := &lossyStorage{Storage: files, journals: map[string]*lossyWriter{}}
	db, err := Open(st, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	synced := &opt.WriteOptions{Sync: true}
	var acked []string
	put := func(key string) error {
		err := db.Put([]byte(key), []byte(key), synced)
		if err == nil {
			acked = append(acked, key)
		}
		return err
	}
	if err := put("before"); err != nil {
		t.Fatal(err)
	}
	st.failSync.Store(true)
	if err := put("during"); !errors.Is(err, syscall.EIO) {
		t.Fatalf("put while syncs fail: %v", err)
	}
	st.failSync.Store(false)
	for i := 0; i < 10; i++ {
		if err := put(fmt.Sprintf("after%d", i)); err != nil {
			t.Fatalf("put after storage recovered: %v", err)
		}
	}

	recovered, err := OpenFile(st.crash(t, dir), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	for _, key := range acked {
		expectValue(t, recovered, key, key)
	}
}

func TestFailedSyncRefusesWritesUntilReopen(t *testing.T) {
	db, st := openFailing(t)
	reopenInterval = time.Hour
	synced := &opt.WriteOptions{Sync: true}
	st.failSync.Store(true)
	if err := db.Put([]byte("a"), []byte("1"), synced); !errors.Is(err, syscall.EIO) {
		t.Fatalf("put while syncs fail: %v", err)
	}
	st.failSync.Store(false)
	for _, wo := range []*opt.WriteOptions{synced, nil} {
		if err := db.Put([]byte("b"), []byte("2"), wo); !errors.Is(err, syscall.EIO) {
			t.Fatalf("put before the reopen: %v", err)
		}
	}
	db.nextReopen.Store(0)
	if err := db.Put([]byte("c"), []byte("3"), synced); err != nil {
		t.Fatalf("put once a reopen is allowed: %v", err)
	}
	expectValue(t, db, "c", "3")
}
