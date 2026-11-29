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
	// ErrMidCorrupt is returned by Open when the last segment has a bad
	// record with valid records after it. A crash tears only the end of a
	// file, so this is damage, and truncating there would throw away
	// records that were already acknowledged. Set Options.TruncateCorrupt to
	// cut the segment at the bad record instead.
	ErrMidCorrupt = errors.New("wal: corrupt record followed by valid records in last segment")
)

// Hooks a test can replace to inject failures or watch the order of steps.
var (
	syncFile = func(f *os.File) error { return f.Sync() }
	syncDir  = func(dir string) error {
		d, err := os.Open(dir)
		if err != nil {
			return err
		}
		defer d.Close()
		return d.Sync()
	}
	removeFile = os.Remove
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Options configure a Log.
type Options struct {
	SegmentSize  int64         // rotate when a segment would exceed this many bytes
	Sync         SyncPolicy    // default SyncAlways
	SyncInterval time.Duration // used by SyncInterval, default 50ms
	// TruncateCorrupt makes Open cut the last segment at a bad record even
	// when valid records follow it. Off by default: Open returns ErrMidCorrupt.
	TruncateCorrupt bool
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
	err      error     // first write or sync failure; every later call returns it
	replays  int       // Replay calls in progress
	doomed   []segment // compacted while a replay ran; unlinked when the last one ends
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
	created := false
	if len(l.segs) == 0 {
		l.segs = []segment{{first: 0, path: filepath.Join(dir, segName(0))}}
		l.next = 0
		created = true
	} else {
		last := l.segs[len(l.segs)-1]
		f, err := os.Open(last.path)
		if err != nil {
			return nil, err
		}
		res, err := scan(f, -1, nil)
		f.Close()
		if err != nil {
			return nil, err
		}
		if res.validAfterBad && !opts.TruncateCorrupt {
			return nil, fmt.Errorf("%w: %s at offset %d", ErrMidCorrupt, filepath.Base(last.path), res.validEnd)
		}
		l.next = last.first + res.count
		l.repaired = res.total - res.validEnd
		if l.repaired > 0 {
			if err := os.Truncate(last.path, res.validEnd); err != nil {
				return nil, err
			}
		}
	}
	last := l.segs[len(l.segs)-1]
	f, err := os.OpenFile(last.path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if created {
		// The new file's directory entry must be durable before any
		// record in it is acknowledged.
		if err := syncDir(dir); err != nil {
			f.Close()
			return nil, err
		}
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

type scanResult struct {
	count         uint64 // valid records read
	validEnd      int64  // offset just past the last valid record
	total         int64  // file size
	validAfterBad bool   // a bad frame was followed by at least one valid one
}

// scan walks a segment file from its start. It stops after max records when
// max >= 0, so a concurrent Append past the end a caller cares about is never
// read. A payload length is checked against the bytes left in the file before
// any buffer is sized for it. fn may be nil.
func scan(f *os.File, max int64, fn func(payload []byte) error) (scanResult, error) {
	var res scanResult
	st, err := f.Stat()
	if err != nil {
		return res, err
	}
	res.total = st.Size()
	r := bufio.NewReaderSize(io.NewSectionReader(f, 0, res.total), 64<<10)
	var hdr [headerSize]byte
	var buf []byte
	for max < 0 || int64(res.count) < max {
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			return res, nil // EOF or torn header
		}
		n := binary.LittleEndian.Uint32(hdr[0:4])
		sum := binary.LittleEndian.Uint32(hdr[4:8])
		left := res.total - res.validEnd - headerSize
		if n > MaxRecord || int64(n) > left {
			return res, nil // length runs past the file: torn, or a bad length
		}
		if cap(buf) < int(n) {
			buf = make([]byte, n)
		}
		buf = buf[:n]
		if _, err := io.ReadFull(r, buf); err != nil {
			return res, nil // torn payload
		}
		if checksum(hdr[0:4], buf) != sum {
			res.validAfterBad = validFrameAt(f, res.validEnd+headerSize+int64(n), res.total)
			return res, nil
		}
		if fn != nil {
			if err := fn(buf); err != nil {
				return res, err
			}
		}
		res.count++
		res.validEnd += headerSize + int64(n)
	}
	return res, nil
}

// validFrameAt reports whether a complete frame with a good checksum starts
// at off. It is only asked after a checksum failure whose length field still
// fit in the file, to tell damage in the middle from a torn end.
func validFrameAt(f *os.File, off, total int64) bool {
	var hdr [headerSize]byte
	if total-off < headerSize {
		return false
	}
	if _, err := f.ReadAt(hdr[:], off); err != nil {
		return false
	}
	n := binary.LittleEndian.Uint32(hdr[0:4])
	if n == 0 || n > MaxRecord || int64(n) > total-off-headerSize {
		return false
	}
	p := make([]byte, n)
	if _, err := f.ReadAt(p, off+headerSize); err != nil {
		return false
	}
	return checksum(hdr[0:4], p) == binary.LittleEndian.Uint32(hdr[4:8])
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
	if l.err != nil {
		return 0, l.err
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
		return 0, l.fail(err)
	}
	if _, err := l.w.Write(p); err != nil {
		return 0, l.fail(err)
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

// fail records the first I/O error. After a failed write or fsync the state
// of the file is unknown (a failed fsync may have dropped dirty pages that a
// later fsync then reports as clean), so the log refuses further work rather
// than acknowledge records that may sit after a hole.
func (l *Log) fail(err error) error {
	if l.err == nil {
		l.err = fmt.Errorf("wal: log failed, reopen to recover: %w", err)
	}
	return l.err
}

func (l *Log) syncLocked() error {
	if l.err != nil {
		return l.err
	}
	if err := l.w.Flush(); err != nil {
		return l.fail(err)
	}
	if l.dirty {
		if err := syncFile(l.f); err != nil {
			return l.fail(err)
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
	s := segment{first: l.next, path: filepath.Join(l.dir, segName(l.next))}
	f, err := os.OpenFile(s.path, os.O_CREATE|os.O_RDWR|os.O_EXCL, 0o644)
	if err != nil {
		return l.fail(err)
	}
	if err := syncDir(l.dir); err != nil {
		f.Close()
		return l.fail(err)
	}
	// Only now is the old segment sealed and replaced as the active one.
	if err := l.f.Close(); err != nil {
		f.Close()
		return l.fail(err)
	}
	l.segs = append(l.segs, s)
	l.f, l.size = f, 0
	l.w = bufio.NewWriterSize(f, 64<<10)
	return nil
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
// The segment files are opened under the lock, so a Compact that runs during
// the replay can unlink them without breaking it, and each segment is read
// only up to the record count it had when Replay started, so concurrent
// Appends are neither seen nor mistaken for corruption.
func (l *Log) Replay(from uint64, fn func(index uint64, payload []byte) error) error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return ErrClosed
	}
	// Reading needs the buffered bytes in the file, not on stable storage.
	if l.err == nil {
		if err := l.w.Flush(); err != nil {
			l.fail(err)
		}
	}
	if l.err != nil {
		l.mu.Unlock()
		return l.err
	}
	type part struct {
		seg segment
		end uint64
	}
	var parts []part
	for i, s := range l.segs {
		end := l.next
		if i+1 < len(l.segs) {
			end = l.segs[i+1].first
		}
		if end > from {
			parts = append(parts, part{s, end})
		}
	}
	// While replays > 0, Compact drops segments from the log but leaves the
	// files for the last replay to unlink, so a file is never removed under
	// a reader. Files are opened one at a time, so a long log does not need
	// a descriptor per segment.
	l.replays++
	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		l.replays--
		if l.replays == 0 {
			_ = l.unlinkDoomed()
		}
		l.mu.Unlock()
	}()

	for _, p := range parts {
		want := p.end - p.seg.first
		idx := p.seg.first
		f, err := os.Open(p.seg.path)
		if err != nil {
			return err
		}
		res, err := scan(f, int64(want), func(b []byte) error {
			var e error
			if idx >= from {
				e = fn(idx, b)
			}
			idx++
			return e
		})
		f.Close()
		if err != nil {
			return err
		}
		if res.count != want {
			return fmt.Errorf("%w: %s holds %d records, expected %d", ErrCorrupt, filepath.Base(p.seg.path), res.count, want)
		}
	}
	return nil
}

// unlinkDoomed removes segments that Compact dropped while a replay was
// reading, oldest first with a directory sync after each. mu is held.
func (l *Log) unlinkDoomed() error {
	for len(l.doomed) > 0 {
		if err := removeFile(l.doomed[0].path); err != nil && !os.IsNotExist(err) {
			return err
		}
		l.doomed = l.doomed[1:]
		if err := syncDir(l.dir); err != nil {
			return err
		}
	}
	return nil
}

// Compact deletes whole segments that contain only records below index.
// The active segment is never removed. It returns the number of segments
// dropped from the log. If a Replay is running, their files are unlinked
// when the last Replay finishes rather than at once.
func (l *Log) Compact(index uint64) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0, ErrClosed
	}
	// Oldest first, with a directory sync after each removal. Without the
	// per-file sync the file system may persist a later unlink before an
	// earlier one, and a crash then leaves a gap in the middle of the log.
	// With it, what is on disk after any crash is a contiguous suffix.
	removed := 0
	if l.replays > 0 {
		for len(l.segs) > 1 && l.segs[1].first <= index {
			l.doomed = append(l.doomed, l.segs[0])
			l.segs = l.segs[1:]
			removed++
		}
		return removed, nil
	}
	if err := l.unlinkDoomed(); err != nil {
		return 0, err
	}
	for len(l.segs) > 1 && l.segs[1].first <= index {
		if err := removeFile(l.segs[0].path); err != nil {
			return removed, err
		}
		l.segs = l.segs[1:]
		removed++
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
