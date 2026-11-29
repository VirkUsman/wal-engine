# wal-engine

A segmented write-ahead log in Go with no dependencies. Records are framed with a length and a CRC32C checksum, the tail is checked and repaired on open, segments rotate at a size limit, and old segments can be compacted away.

## Design

```
segment file  00000000000000000000.wal   (name = index of first record)
  [len u32 LE][crc32c u32 LE][payload]   repeated
```

- The CRC covers the length bytes and the payload (Castagnoli polynomial), so a flipped bit in either is caught.
- Record indexes are implicit: a segment's file name is the index of its first record.
- On `Open`, only the last segment is scanned. The first bad frame (short header, short payload, length over 16 MiB, CRC mismatch) ends the valid prefix and the file is truncated there. The number of dropped bytes is exposed as `Repaired()`.
- Sealed segments are not repaired. A bad record in one is reported as `ErrCorrupt` by `Replay`, because a crash can only tear the tail, so damage elsewhere is real corruption and should not be silently skipped.
- Rotation fsyncs the old segment, creates the next one and fsyncs the directory.
- `Compact(index)` deletes whole segments whose records are all below `index`. The active segment is never deleted.

### Sync policies

| Policy | Behavior | Risk on crash |
|---|---|---|
| `SyncAlways` | flush and fsync inside every `Append` | none for acknowledged records |
| `SyncInterval` | background fsync every `SyncInterval` (default 50 ms) | up to one interval of records |
| `SyncNever` | OS decides, call `Sync()` yourself | anything unsynced |

### Trade-offs

- One writer lock. Appends are serialised, which keeps ordering trivial but means no parallel writes. There is no group commit, so concurrent callers each pay their own fsync under `SyncAlways`.
- Replay reads from disk every time and has no index, so starting from index N still scans the segment that holds N from its start.
- A bit flip in the middle of the last segment truncates everything after it, including valid records. That is the usual WAL choice, since later records may depend on the lost one.

## Usage

```go
l, err := wal.Open("data", wal.Options{SegmentSize: 64 << 20, Sync: wal.SyncInterval})
idx, err := l.Append([]byte("hello"))
err = l.Replay(0, func(i uint64, p []byte) error { return nil })
n, err := l.Compact(idx) // drop segments entirely below idx
l.Close()
```

## Tests

```
go vet ./...
go test -race -count=1 ./...
```

- `TestTornTailEveryOffset` cuts the final record at every byte offset and checks recovery to the previous record, the repaired byte count, and that appends and a second reopen work.
- `TestBitFlipInTailDetected` flips every single bit of the final record (header and payload) and checks none is accepted.
- `TestGarbageAppendedToTail`, `TestCorruptSealedSegmentReported`, `TestCompaction`, `TestConcurrentAppend` (8 goroutines, race detector), limits and closed-log behavior.

## Benchmarks

Machine: Apple M1 Max, 10 cores, macOS, Go 1.27.1, local SSD. Command: `go test -bench . -benchtime=2s -run xxx` (single run, so expect some noise).

| Benchmark | ns/op | Throughput |
|---|---|---|
| Append 128 B, SyncNever | 110.6 | 1158 MB/s |
| Append 128 B, SyncInterval 50ms | 108.3 | 1182 MB/s |
| Append 128 B, SyncAlways | 5,372,812 | 0.02 MB/s (about 186 appends/s) |
| Append 1 KiB, SyncNever | 874.7 | 1171 MB/s |
| Append 1 KiB, SyncInterval 50ms | 710.7 | 1441 MB/s |
| Append 1 KiB, SyncAlways | 5,544,351 | 0.18 MB/s |
| Append 4 KiB, SyncNever | 2,409 | 1700 MB/s |
| Append 4 KiB, SyncInterval 50ms | 2,718 | 1507 MB/s |
| Append 4 KiB, SyncAlways | 5,145,465 | 0.80 MB/s |
| Append 256 B, 1 MiB segments (rotating), SyncNever | 3,603 | 71 MB/s |
| Replay 200k x 256 B records | 13.9 ms total | 3791 MB/s (page cache) |
| Open + recovery scan of 200k records (about 50 MB) | 13.5 ms | |

Reading the numbers:

- `SyncAlways` costs about 5 ms per append here. Go's `File.Sync` on macOS issues `F_FULLFSYNC`, which waits for the drive to flush its own cache, so this is much slower than fsync on Linux. Numbers on Linux will differ; run the benchmark on your target.
- Buffered policies are 40 to 50 thousand times faster per record than `SyncAlways` at 128 B, and the price is the loss window in the table above.
- The rotating case is slower because each 1 MiB rotation creates a file and fsyncs the old segment and the directory.
- Replay and recovery numbers are warm page cache reads, not cold disk.

## License

MIT
