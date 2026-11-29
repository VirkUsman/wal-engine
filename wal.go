// Package wal is a segmented write-ahead log with CRC32 framed records,
// torn-write detection on open, segment rotation and front compaction.
package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// SyncPolicy controls when appended data is flushed to stable storage.
type SyncPolicy int

const (
	// SyncAlways fsyncs after every Append. Slowest, nothing acknowledged is lost.
	SyncAlways SyncPolicy = iota
	// SyncInterval fsyncs from a background ticker. A crash can lose up to one interval.
	SyncInterval
	// SyncNever leaves flushing to the OS. Call Sync yourself.
	SyncNever
)

const (
	headerSize  = 8 // 4 bytes length, 4 bytes crc
	segmentExt  = ".wal"
	DefaultSize = 64 << 20
	// MaxRecord bounds a single payload so a corrupt length field is rejected early.
	MaxRecord = 16 << 20
)

var (
	ErrClosed   = errors.New("wal: closed")
	ErrCorrupt  = errors.New("wal: corrupt record in sealed segment")
	ErrTooLarge = errors.New("wal: record too large")
	ErrNotFound = errors.New("wal: index not in log")
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Options configure a Log.
type Options struct {
	SegmentSize  int64         // rotate when a segment would exceed this many bytes
	Sync         SyncPolicy    // default SyncAlways
	SyncInterval time.Duration // used by SyncInterval, default 50ms
}

type segment struct {
	first uint64 // index of first record
	path  string
}

// Log is safe for concurrent use.
type Log struct {
	mu       sync.Mutex
	dir      string
	opts     Options
	segs     []segment // ordered, last is active
	f        *os.File
	w        *bufio.Writer
	size     int64
	next     uint64 // index the next Append gets
	dirty    bool
	closed   bool
	stop     chan struct{}
	done     chan struct{}
	repaired int64 // bytes truncated from the tail on open
}

func segName(first uint64) string { return fmt.Sprintf("%020d%s", first, segmentExt) }

// Open opens or creates a log in dir. A torn or corrupt tail in the last
// segment is truncated away; the number of bytes dropped is available from Repaired.
func Open(dir string, opts Options) (*Log, error) {
	if opts.SegmentSize <= 0 {
		opts.SegmentSize = DefaultSize
	}
	if opts.SyncInterval <= 0 {
		opts.SyncInterval = 50 * time.Millisecond
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	l := &Log{dir: dir, opts: opts}
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, e := range ents {
		n := e.Name()
		if e.IsDir() || !strings.HasSuffix(n, segmentExt) {
			continue
		}
		var first uint64
		if _, err := fmt.Sscanf(strings.TrimSuffix(n, segmentExt), "%d", &first); err != nil {
			continue
		}
		l.segs = append(l.segs, segment{first: first, path: filepath.Join(dir, n)})
	}
	sort.Slice(l.segs, func(i, j int) bool { return l.segs[i].first < l.segs[j].first })
	if len(l.segs) == 0 {
		l.segs = []segment{{first: 0, path: filepath.Join(dir, segName(0))}}
		l.next = 0
	} else {
		last := l.segs[len(l.segs)-1]
		count, validEnd, total, err := scan(last.path, nil)
		if err != nil {
			return nil, err
		}
		l.next = last.first + count
		l.repaired = total - validEnd
		if l.repaired > 0 {
			if err := os.Truncate(last.path, validEnd); err != nil {
				return nil, err
			}
		}
	}
	last := l.segs[len(l.segs)-1]
	f, err := os.OpenFile(last.path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	if _, err := f.Seek(st.Size(), io.SeekStart); err != nil {
		f.Close()
		return nil, err
	}
	l.f, l.size = f, st.Size()
	l.w = bufio.NewWriterSize(f, 64<<10)
	if opts.Sync == SyncInterval {
		l.stop, l.done = make(chan struct{}), make(chan struct{})
		go l.syncLoop()
	}
	return l, nil
}

// Repaired reports how many tail bytes were discarded when the log was opened.
func (l *Log) Repaired() int64 { return l.repaired }

// scan walks a segment file. It returns the count of valid records, the byte
// offset just past the last valid record, and the file size. fn may be nil.
func scan(path string, fn func(payload []byte) error) (count uint64, validEnd, total int64, err error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, 0, 0, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return 0, 0, 0, err
	}
	total = st.Size()
	r := bufio.NewReaderSize(f, 64<<10)
	var hdr [headerSize]byte
	var buf []byte
	for {
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			return count, validEnd, total, nil // EOF or torn header
		}
		n := binary.LittleEndian.Uint32(hdr[0:4])
		sum := binary.LittleEndian.Uint32(hdr[4:8])
		if n > MaxRecord {
			return count, validEnd, total, nil
		}
		if cap(buf) < int(n) {
			buf = make([]byte, n)
		}
		buf = buf[:n]
		if _, err := io.ReadFull(r, buf); err != nil {
			return count, validEnd, total, nil // torn payload
		}
		if checksum(hdr[0:4], buf) != sum {
			return count, validEnd, total, nil
		}
		if fn != nil {
			if err := fn(buf); err != nil {
				return count, validEnd, total, err
			}
		}
		count++
		validEnd += headerSize + int64(n)
	}
}

func checksum(lenBytes, payload []byte) uint32 {
	c := crc32.Update(0, crcTable, lenBytes)
	return crc32.Update(c, crcTable, payload)
}

// Append writes one record and returns its index.
func (l *Log) Append(p []byte) (uint64, error) {
	if len(p) > MaxRecord {
		return 0, ErrTooLarge
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0, ErrClosed
	}
	frame := int64(headerSize + len(p))
	if l.size > 0 && l.size+frame > l.opts.SegmentSize {
		if err := l.rotate(); err != nil {
			return 0, err
		}
	}
	var hdr [headerSize]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(p)))
	binary.LittleEndian.PutUint32(hdr[4:8], checksum(hdr[0:4], p))
	if _, err := l.w.Write(hdr[:]); err != nil {
		return 0, err
	}
	if _, err := l.w.Write(p); err != nil {
		return 0, err
	}
	l.size += frame
	idx := l.next
	l.next++
	l.dirty = true
	if l.opts.Sync == SyncAlways {
		if err := l.syncLocked(); err != nil {
			return 0, err
		}
	}
	return idx, nil
}

func (l *Log) syncLocked() error {
	if err := l.w.Flush(); err != nil {
		return err
	}
	if l.dirty {
		if err := l.f.Sync(); err != nil {
			return err
		}
		l.dirty = false
	}
	return nil
}

// Sync flushes buffered data and fsyncs the active segment.
func (l *Log) Sync() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	return l.syncLocked()
}

func (l *Log) syncLoop() {
	defer close(l.done)
	t := time.NewTicker(l.opts.SyncInterval)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			l.mu.Lock()
			if !l.closed {
				_ = l.syncLocked()
			}
			l.mu.Unlock()
		case <-l.stop:
			return
		}
	}
}

func (l *Log) rotate() error {
	if err := l.syncLocked(); err != nil {
		return err
	}
	if err := l.f.Close(); err != nil {
		return err
	}
	s := segment{first: l.next, path: filepath.Join(l.dir, segName(l.next))}
	f, err := os.OpenFile(s.path, os.O_CREATE|os.O_RDWR|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	l.segs = append(l.segs, s)
	l.f, l.size = f, 0
	l.w = bufio.NewWriterSize(f, 64<<10)
	return syncDir(l.dir)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// FirstIndex is the index of the oldest retained record.
func (l *Log) FirstIndex() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.segs[0].first
}

// NextIndex is the index the next Append will receive.
func (l *Log) NextIndex() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.next
}

// Segments returns the number of segment files.
func (l *Log) Segments() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.segs)
}

// Replay calls fn for every record with index >= from, in order. Corruption
// inside a sealed segment returns ErrCorrupt, because only the tail may be torn.
func (l *Log) Replay(from uint64, fn func(index uint64, payload []byte) error) error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return ErrClosed
	}
	if err := l.syncLocked(); err != nil {
		l.mu.Unlock()
		return err
	}
	segs := append([]segment(nil), l.segs...)
	next := l.next
	l.mu.Unlock()

	for i, s := range segs {
		end := next
		if i+1 < len(segs) {
			end = segs[i+1].first
		}
		if end <= from {
			continue
		}
		idx := s.first
		count, _, _, err := scan(s.path, func(p []byte) error {
			var e error
			if idx >= from {
				e = fn(idx, p)
			}
			idx++
			return e
		})
		if err != nil {
			return err
		}
		if s.first+count != end {
			return fmt.Errorf("%w: %s holds %d records, expected %d", ErrCorrupt, filepath.Base(s.path), count, end-s.first)
		}
	}
	return nil
}

// Compact deletes whole segments that contain only records below index.
// The active segment is never removed. It returns the number of files deleted.
func (l *Log) Compact(index uint64) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0, ErrClosed
	}
	removed := 0
	for len(l.segs) > 1 && l.segs[1].first <= index {
		if err := os.Remove(l.segs[0].path); err != nil {
			return removed, err
		}
		l.segs = l.segs[1:]
		removed++
	}
	if removed > 0 {
		if err := syncDir(l.dir); err != nil {
			return removed, err
		}
	}
	return removed, nil
}

// Close flushes, fsyncs and closes the log.
func (l *Log) Close() error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.closed = true
	err := l.syncLocked()
	if cerr := l.f.Close(); err == nil {
		err = cerr
	}
	stop, done := l.stop, l.done
	l.mu.Unlock()
	if stop != nil {
		close(stop)
		<-done
	}
	return err
}
