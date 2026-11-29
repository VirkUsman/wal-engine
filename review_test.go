package wal

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

// Replay used to read the active segment to its current end and then compare
// the record count with the count it saw at the start, so an Append landing
// during the replay was reported as ErrCorrupt.
func TestReplayDuringAppends(t *testing.T) {
	l, err := Open(t.TempDir(), Options{SegmentSize: 4 << 10, Sync: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	fill(t, l, 200)
	var stop atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 200; !stop.Load() && i < 20000; i++ {
			if _, err := l.Append(rec(i)); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	for r := 0; r < 100; r++ {
		var last uint64
		err := l.Replay(0, func(i uint64, p []byte) error {
			if !bytes.Equal(p, rec(int(i))) {
				t.Fatalf("record %d wrong", i)
			}
			last = i
			return nil
		})
		if err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("replay %d with appends running: %v", r, err)
		}
		if last < 199 {
			t.Fatalf("replay stopped at %d", last)
		}
	}
	stop.Store(true)
	wg.Wait()
}

// Replay used to copy the segment list and open files after dropping the
// lock, so a Compact in between unlinked a file it was about to read. Here
// the Compact runs from inside the callback, after the first record.
func TestReplayDuringCompact(t *testing.T) {
	l, err := Open(t.TempDir(), Options{SegmentSize: 512, Sync: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	fill(t, l, 500)
	seen := 0
	err = l.Replay(0, func(i uint64, p []byte) error {
		if !bytes.Equal(p, rec(int(i))) {
			t.Fatalf("record %d wrong", i)
		}
		if i == 0 {
			if n, err := l.Compact(450); err != nil || n == 0 {
				t.Fatalf("compact removed %d: %v", n, err)
			}
		}
		seen++
		return nil
	})
	if err != nil {
		t.Fatalf("replay with a compaction during it: %v", err)
	}
	if seen != 500 {
		t.Fatalf("replay saw %d of 500", seen)
	}
	// The files the compaction dropped are gone once the replay ended.
	m, _ := filepath.Glob(filepath.Join(l.dir, "*"+segmentExt))
	if len(m) != l.Segments() {
		t.Fatalf("%d files on disk for %d segments", len(m), l.Segments())
	}
}

// A bad record in the middle of the last segment, with fsynced records after
// it, used to truncate the segment there: acknowledged records were dropped
// without an error.
func TestMidSegmentCorruptionRefused(t *testing.T) {
	dir := t.TempDir()
	l, _ := Open(dir, Options{Sync: SyncAlways})
	fill(t, l, 10)
	l.Close()
	path := lastSegment(t, dir)
	b, _ := os.ReadFile(path)
	off := 0
	for i := 0; i < 4; i++ {
		off += headerSize + len(rec(i))
	}
	b[off+headerSize+2] ^= 0x01 // inside the payload of record 4
	os.WriteFile(path, b, 0o644)

	if _, err := Open(dir, Options{}); !errors.Is(err, ErrMidCorrupt) {
		t.Fatalf("Open = %v, want ErrMidCorrupt", err)
	}
	if st, _ := os.Stat(path); st.Size() != int64(len(b)) {
		t.Fatal("refused open still truncated the file")
	}
	l2, err := Open(dir, Options{TruncateCorrupt: true})
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	if l2.NextIndex() != 4 {
		t.Fatalf("next = %d with TruncateCorrupt, want 4", l2.NextIndex())
	}
}

// A length field near MaxRecord in a torn header used to size a 16 MiB
// buffer before the read came up short.
func TestHugeLengthDoesNotAllocate(t *testing.T) {
	dir := t.TempDir()
	l, _ := Open(dir, Options{})
	fill(t, l, 3)
	l.Close()
	f, _ := os.OpenFile(lastSegment(t, dir), os.O_APPEND|os.O_WRONLY, 0)
	f.Write([]byte{0x00, 0x00, 0xf0, 0x00, 1, 2, 3, 4}) // length 15 MiB, no payload
	f.Write(bytes.Repeat([]byte{7}, 100))
	f.Close()
	var a, b runtime.MemStats
	runtime.ReadMemStats(&a)
	l2, err := Open(dir, Options{})
	runtime.ReadMemStats(&b)
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	if d := b.TotalAlloc - a.TotalAlloc; d > 1<<20 {
		t.Fatalf("Open allocated %d bytes for a 15 MiB length in a 108 byte tail", d)
	}
	if l2.NextIndex() != 3 || l2.Repaired() != 108 {
		t.Fatalf("next=%d repaired=%d", l2.NextIndex(), l2.Repaired())
	}
}

func watchDirSyncs(t *testing.T) *[]string {
	var events []string
	var mu sync.Mutex
	origSync, origRemove := syncDir, removeFile
	syncDir = func(d string) error {
		mu.Lock()
		events = append(events, "sync")
		mu.Unlock()
		return origSync(d)
	}
	removeFile = func(p string) error {
		mu.Lock()
		events = append(events, "rm "+filepath.Base(p))
		mu.Unlock()
		return origRemove(p)
	}
	t.Cleanup(func() { syncDir, removeFile = origSync, origRemove })
	return &events
}

// Creating the very first segment used to skip the directory sync that
// rotation does.
func TestFirstSegmentSyncsDirectory(t *testing.T) {
	ev := watchDirSyncs(t)
	l, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if len(*ev) != 1 {
		t.Fatalf("directory syncs on create = %v, want one", *ev)
	}
}

// Every unlink is made durable before the next one, so a crash can never
// leave an older segment on disk with a newer one gone.
func TestCompactSyncsAfterEachRemoval(t *testing.T) {
	l, _ := Open(t.TempDir(), Options{SegmentSize: 512, Sync: SyncNever})
	defer l.Close()
	fill(t, l, 200)
	ev := watchDirSyncs(t)
	n, err := l.Compact(150)
	if err != nil || n < 3 {
		t.Fatalf("removed %d, err %v", n, err)
	}
	if len(*ev) != 2*n {
		t.Fatalf("events %v", *ev)
	}
	for i, e := range *ev {
		if (i%2 == 1) != (e == "sync") {
			t.Fatalf("removal not followed by a directory sync: %v", *ev)
		}
	}
}

// Crash compaction after each step: k files removed, then the process dies.
// The reopened log must start at a segment boundary and replay every record
// it still claims to hold.
func TestCompactCrashAtEveryStep(t *testing.T) {
	for k := 0; k < 6; k++ {
		dir := t.TempDir()
		l, _ := Open(dir, Options{SegmentSize: 512, Sync: SyncNever})
		fill(t, l, 200)
		if err := l.Sync(); err != nil {
			t.Fatal(err)
		}
		segsBefore := l.Segments()
		calls := 0
		orig := removeFile
		removeFile = func(p string) error {
			if calls == k {
				return errors.New("crash")
			}
			calls++
			return orig(p)
		}
		_, err := l.Compact(190)
		removeFile = orig
		if err == nil {
			t.Fatalf("k=%d: compaction finished before the crash point", k)
		}
		l.f.Close() // the process dies; nothing else is flushed

		l2, err := Open(dir, Options{SegmentSize: 512})
		if err != nil {
			t.Fatalf("k=%d: reopen: %v", k, err)
		}
		if l2.Segments() != segsBefore-k {
			t.Fatalf("k=%d: %d segments, want %d", k, l2.Segments(), segsBefore-k)
		}
		first := l2.FirstIndex()
		got := collect(t, l2, first)
		if uint64(len(got)) != 200-first || l2.NextIndex() != 200 {
			t.Fatalf("k=%d: %d records from %d, next %d", k, len(got), first, l2.NextIndex())
		}
		for i, p := range got {
			if !bytes.Equal(p, rec(int(i))) {
				t.Fatalf("k=%d: record %d wrong", k, i)
			}
		}
		l2.Close()
	}
}

// A torn tail right after a rotation: the new segment holds a partial first
// record, or nothing at all. Recovery must land on the boundary.
func TestTornTailAcrossRotation(t *testing.T) {
	dir := t.TempDir()
	l, _ := Open(dir, Options{SegmentSize: 512, Sync: SyncAlways})
	n := 0
	for l.Segments() < 3 {
		l.Append(rec(n))
		n++
	}
	l.Close()
	path := lastSegment(t, dir)
	full, _ := os.ReadFile(path)
	if len(full) != headerSize+len(rec(n-1)) {
		t.Fatalf("last segment should hold one record, has %d bytes", len(full))
	}
	for cut := 0; cut < len(full); cut++ {
		d2 := t.TempDir()
		m, _ := filepath.Glob(filepath.Join(dir, "*"+segmentExt))
		for _, p := range m {
			b, _ := os.ReadFile(p)
			if p == path {
				b = b[:cut]
			}
			os.WriteFile(filepath.Join(d2, filepath.Base(p)), b, 0o644)
		}
		l2, err := Open(d2, Options{SegmentSize: 512})
		if err != nil {
			t.Fatalf("cut %d: %v", cut, err)
		}
		if l2.NextIndex() != uint64(n-1) {
			t.Fatalf("cut %d: next %d want %d", cut, l2.NextIndex(), n-1)
		}
		if got := collect(t, l2, 0); len(got) != n-1 {
			t.Fatalf("cut %d: replayed %d", cut, len(got))
		}
		if idx, err := l2.Append(rec(n - 1)); err != nil || idx != uint64(n-1) {
			t.Fatalf("cut %d: append %d %v", cut, idx, err)
		}
		l2.Close()
	}
}

// After a failed fsync the log refuses further appends. Before, the next
// Append succeeded and was acknowledged after a record whose durability was
// unknown.
func TestFsyncFailureIsSticky(t *testing.T) {
	l, _ := Open(t.TempDir(), Options{Sync: SyncAlways})
	defer l.Close()
	fill(t, l, 3)
	orig := syncFile
	failed := false
	syncFile = func(f *os.File) error {
		if !failed {
			failed = true
			return errors.New("EIO")
		}
		return orig(f)
	}
	defer func() { syncFile = orig }()
	if _, err := l.Append([]byte("a")); err == nil {
		t.Fatal("append with failing fsync returned nil")
	}
	if _, err := l.Append([]byte("b")); err == nil {
		t.Fatal("append after a failed fsync was accepted")
	}
	if err := l.Sync(); err == nil {
		t.Fatal("sync after a failed fsync reported success")
	}
}

// A crash between creating the next segment and syncing the directory.
func TestRotateFailureLeavesConsistentLog(t *testing.T) {
	dir := t.TempDir()
	l, _ := Open(dir, Options{SegmentSize: 512, Sync: SyncAlways})
	orig := syncDir
	n := 0
	for l.Segments() < 2 {
		l.Append(rec(n))
		n++
	}
	syncDir = func(string) error { return errors.New("crash") }
	for {
		if _, err := l.Append(rec(n)); err != nil {
			break
		}
		n++
	}
	syncDir = orig
	l.f.Close()
	l2, err := Open(dir, Options{SegmentSize: 512})
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	if l2.NextIndex() != uint64(n) {
		t.Fatalf("next %d want %d", l2.NextIndex(), n)
	}
	if got := collect(t, l2, 0); len(got) != n {
		t.Fatalf("replayed %d want %d", len(got), n)
	}
}
