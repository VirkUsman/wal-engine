package wal

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func rec(i int) []byte {
	return []byte(fmt.Sprintf("record-%06d-%s", i, bytes.Repeat([]byte("x"), i%37)))
}

func fill(t *testing.T, l *Log, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		idx, err := l.Append(rec(i))
		if err != nil {
			t.Fatal(err)
		}
		if idx != uint64(i) {
			t.Fatalf("index %d want %d", idx, i)
		}
	}
}

func collect(t *testing.T, l *Log, from uint64) map[uint64][]byte {
	t.Helper()
	out := map[uint64][]byte{}
	err := l.Replay(from, func(i uint64, p []byte) error {
		out[i] = append([]byte(nil), p...)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestAppendReplayReopen(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, Options{SegmentSize: 1 << 10, Sync: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	fill(t, l, 500)
	if l.Segments() < 5 {
		t.Fatalf("expected rotation, got %d segments", l.Segments())
	}
	l.Close()
	l, err = Open(dir, Options{SegmentSize: 1 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if l.NextIndex() != 500 || l.Repaired() != 0 {
		t.Fatalf("next=%d repaired=%d", l.NextIndex(), l.Repaired())
	}
	got := collect(t, l, 0)
	for i := 0; i < 500; i++ {
		if !bytes.Equal(got[uint64(i)], rec(i)) {
			t.Fatalf("record %d mismatch", i)
		}
	}
	// Appending after reopen continues the sequence.
	idx, _ := l.Append([]byte("more"))
	if idx != 500 {
		t.Fatalf("idx %d", idx)
	}
	if got := collect(t, l, 498); len(got) != 3 {
		t.Fatalf("replay from 498 returned %d", len(got))
	}
}

func lastSegment(t *testing.T, dir string) string {
	t.Helper()
	m, _ := filepath.Glob(filepath.Join(dir, "*"+segmentExt))
	if len(m) == 0 {
		t.Fatal("no segments")
	}
	return m[len(m)-1] // zero padded names sort lexically
}

// Truncating the tail at every possible byte offset inside the last record
// must recover to exactly the records before it, never an error, never garbage.
func TestTornTailEveryOffset(t *testing.T) {
	dir := t.TempDir()
	l, _ := Open(dir, Options{Sync: SyncNever})
	for i := 0; i < 10; i++ {
		l.Append(rec(i))
	}
	l.Close()
	path := lastSegment(t, dir)
	full, _ := os.ReadFile(path)
	lastLen := headerSize + len(rec(9))
	start := len(full) - lastLen
	for cut := start; cut < len(full); cut++ {
		d2 := t.TempDir()
		if err := os.WriteFile(filepath.Join(d2, filepath.Base(path)), full[:cut], 0o644); err != nil {
			t.Fatal(err)
		}
		l2, err := Open(d2, Options{})
		if err != nil {
			t.Fatalf("cut %d: %v", cut, err)
		}
		if l2.NextIndex() != 9 {
			t.Fatalf("cut %d: next=%d want 9", cut, l2.NextIndex())
		}
		if l2.Repaired() != int64(cut-start) {
			t.Fatalf("cut %d: repaired=%d", cut, l2.Repaired())
		}
		if len(collect(t, l2, 0)) != 9 {
			t.Fatalf("cut %d: wrong replay", cut)
		}
		// The log must accept new writes at the repaired position.
		if idx, err := l2.Append([]byte("after")); err != nil || idx != 9 {
			t.Fatalf("cut %d: append idx=%d err=%v", cut, idx, err)
		}
		l2.Close()
		l3, _ := Open(d2, Options{})
		if l3.NextIndex() != 10 || l3.Repaired() != 0 {
			t.Fatalf("cut %d: after reopen next=%d repaired=%d", cut, l3.NextIndex(), l3.Repaired())
		}
		l3.Close()
	}
}

// Flipping any single bit in the last record must be detected by the CRC.
func TestBitFlipInTailDetected(t *testing.T) {
	dir := t.TempDir()
	l, _ := Open(dir, Options{Sync: SyncNever})
	for i := 0; i < 5; i++ {
		l.Append(rec(i))
	}
	l.Close()
	path := lastSegment(t, dir)
	full, _ := os.ReadFile(path)
	start := len(full) - (headerSize + len(rec(4)))
	for off := start; off < len(full); off++ {
		for bit := 0; bit < 8; bit++ {
			d2 := t.TempDir()
			c := append([]byte(nil), full...)
			c[off] ^= 1 << bit
			os.WriteFile(filepath.Join(d2, filepath.Base(path)), c, 0o644)
			l2, err := Open(d2, Options{})
			if err != nil {
				t.Fatalf("off %d bit %d: %v", off, bit, err)
			}
			if l2.NextIndex() != 4 {
				t.Fatalf("off %d bit %d: corrupt record accepted, next=%d", off, bit, l2.NextIndex())
			}
			l2.Close()
		}
	}
}

func TestGarbageAppendedToTail(t *testing.T) {
	dir := t.TempDir()
	l, _ := Open(dir, Options{})
	for i := 0; i < 3; i++ {
		l.Append(rec(i))
	}
	l.Close()
	path := lastSegment(t, dir)
	f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	f.Write(bytes.Repeat([]byte{0xFF}, 100))
	f.Close()
	l2, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	if l2.NextIndex() != 3 || l2.Repaired() != 100 {
		t.Fatalf("next=%d repaired=%d", l2.NextIndex(), l2.Repaired())
	}
}

func TestCorruptSealedSegmentReported(t *testing.T) {
	dir := t.TempDir()
	l, _ := Open(dir, Options{SegmentSize: 512, Sync: SyncNever})
	for i := 0; i < 100; i++ {
		l.Append(rec(i))
	}
	l.Close()
	m, _ := filepath.Glob(filepath.Join(dir, "*"+segmentExt))
	b, _ := os.ReadFile(m[0])
	b[len(b)/2] ^= 0xFF
	os.WriteFile(m[0], b, 0o644)
	l2, err := Open(dir, Options{SegmentSize: 512})
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	err = l2.Replay(0, func(uint64, []byte) error { return nil })
	if err == nil {
		t.Fatal("expected ErrCorrupt")
	}
}

func TestCompaction(t *testing.T) {
	dir := t.TempDir()
	l, _ := Open(dir, Options{SegmentSize: 512, Sync: SyncNever})
	for i := 0; i < 200; i++ {
		l.Append(rec(i))
	}
	before := l.Segments()
	n, err := l.Compact(120)
	if err != nil || n == 0 {
		t.Fatalf("removed=%d err=%v", n, err)
	}
	if l.Segments() != before-n {
		t.Fatal("segment count off")
	}
	first := l.FirstIndex()
	if first > 120 {
		t.Fatalf("compaction removed record 120: first=%d", first)
	}
	got := collect(t, l, 120)
	if len(got) != 80 {
		t.Fatalf("got %d records from 120", len(got))
	}
	// Active segment survives even when asked to drop everything.
	l.Compact(1 << 40)
	if l.Segments() != 1 {
		t.Fatalf("segments=%d", l.Segments())
	}
	l.Close()
	l2, _ := Open(dir, Options{SegmentSize: 512})
	defer l2.Close()
	if l2.NextIndex() != 200 {
		t.Fatalf("next after compact+reopen = %d", l2.NextIndex())
	}
	if idx, _ := l2.Append([]byte("z")); idx != 200 {
		t.Fatalf("idx %d", idx)
	}
}

func TestConcurrentAppend(t *testing.T) {
	l, _ := Open(t.TempDir(), Options{SegmentSize: 4096, Sync: SyncInterval})
	defer l.Close()
	var wg sync.WaitGroup
	seen := sync.Map{}
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				idx, err := l.Append([]byte(fmt.Sprintf("g%d-%d", g, i)))
				if err != nil {
					t.Error(err)
					return
				}
				if _, dup := seen.LoadOrStore(idx, true); dup {
					t.Errorf("duplicate index %d", idx)
				}
			}
		}(g)
	}
	wg.Wait()
	if got := collect(t, l, 0); len(got) != 4000 {
		t.Fatalf("replayed %d", len(got))
	}
}

func TestLimitsAndClosed(t *testing.T) {
	l, _ := Open(t.TempDir(), Options{})
	if _, err := l.Append(make([]byte, MaxRecord+1)); err != ErrTooLarge {
		t.Fatalf("got %v", err)
	}
	if idx, err := l.Append(nil); err != nil || idx != 0 {
		t.Fatal("empty record should be allowed")
	}
	l.Close()
	if _, err := l.Append([]byte("x")); err != ErrClosed {
		t.Fatalf("got %v", err)
	}
}
