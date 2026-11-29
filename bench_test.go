package wal

import (
	"fmt"
	"testing"
	"time"
)

func benchAppend(b *testing.B, size int, opts Options) {
	l, err := Open(b.TempDir(), opts)
	if err != nil {
		b.Fatal(err)
	}
	defer l.Close()
	p := make([]byte, size)
	b.SetBytes(int64(size))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := l.Append(p); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
}

func BenchmarkAppend(b *testing.B) {
	policies := []struct {
		name string
		o    Options
	}{
		{"SyncNever", Options{Sync: SyncNever}},
		{"SyncInterval50ms", Options{Sync: SyncInterval, SyncInterval: 50 * time.Millisecond}},
		{"SyncAlways", Options{Sync: SyncAlways}},
	}
	for _, size := range []int{128, 1024, 4096} {
		for _, p := range policies {
			b.Run(fmt.Sprintf("%dB/%s", size, p.name), func(b *testing.B) { benchAppend(b, size, p.o) })
		}
	}
}

func BenchmarkAppendRotating(b *testing.B) {
	benchAppend(b, 256, Options{Sync: SyncNever, SegmentSize: 1 << 20})
}

func BenchmarkReplay(b *testing.B) {
	l, _ := Open(b.TempDir(), Options{Sync: SyncNever, SegmentSize: 8 << 20})
	defer l.Close()
	p := make([]byte, 256)
	const n = 200000
	for i := 0; i < n; i++ {
		l.Append(p)
	}
	l.Sync()
	b.SetBytes(int64(n * (256 + headerSize)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c := 0
		l.Replay(0, func(uint64, []byte) error { c++; return nil })
		if c != n {
			b.Fatal(c)
		}
	}
}

func BenchmarkOpenRecovery(b *testing.B) {
	dir := b.TempDir()
	l, _ := Open(dir, Options{Sync: SyncNever, SegmentSize: 64 << 20})
	p := make([]byte, 256)
	for i := 0; i < 200000; i++ {
		l.Append(p)
	}
	l.Close()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		l, err := Open(dir, Options{SegmentSize: 64 << 20})
		if err != nil {
			b.Fatal(err)
		}
		l.Close()
	}
}
