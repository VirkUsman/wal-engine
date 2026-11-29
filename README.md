# wal-engine

A segmented write-ahead log in Go with no dependencies. Records are framed with a length and a CRC32C checksum, the tail is checked and repaired on open, segments rotate at a size limit, and old segments can be compacted away.

## Design

```
segment file  00000000000000000000.wal   (name = index of first record)
  [len u32 LE][crc32c u32 LE][payload]   repeated
```

- The CRC covers the length bytes and the payload (Castagnoli polynomial), so a flipped bit in either is caught.
- Record indexes are implicit: a segment's file name is the index of its first record.
- On `Open`, only the last segment is scanned. A bad frame at the end (short header, short payload, a length longer than the bytes left in the file or over 16 MiB, CRC mismatch on the last frame) ends the valid prefix and the file is truncated there. The number of dropped bytes is exposed as `Repaired()`.
- A CRC mismatch on a frame that is followed by another valid frame is not a torn write. `Open` returns `ErrMidCorrupt` and leaves the file alone, because truncating there would drop records that were already acknowledged. `Options.TruncateCorrupt` opts into cutting at the bad record instead. This check reads the frame right after the bad one, so it relies on the bad frame's length field being intact; a flipped bit in the length itself still looks like a torn tail.
- Sealed segments are not repaired. A bad record in one is reported as `ErrCorrupt` by `Replay`, because a crash can only tear the tail, so damage elsewhere is real corruption and should not be silently skipped.
- Rotation fsyncs the old segment, creates the next one and fsyncs the directory before the old segment is closed. Creating the very first segment also fsyncs the directory.
- `Compact(index)` deletes whole segments whose records are all below `index`, oldest first, with a directory fsync after each unlink, so what is on disk after a crash at any step is a contiguous suffix of the log. The active segment is never deleted.
- `Replay` takes the segment list and record counts under the lock and reads each segment only up to the count it had at that moment, so concurrent `Append`s are not seen. While any replay runs, `Compact` drops segments from the log but leaves their files for the last replay to unlink. Files are opened one at a time.
- After a failed write or fsync the log refuses every later `Append` and `Sync` with the original error. After a failed fsync the kernel may have dropped the dirty pages and a second fsync can report success, so continuing would acknowledge records that sit after a hole. Reopen to recover.

### Sync policies

| Policy | Behavior | Risk on crash |
|---|---|---|
| `SyncAlways` | flush and fsync inside every `Append` | none for acknowledged records |
| `SyncInterval` | background fsync every `SyncInterval` (default 50 ms) | up to one interval of records |
| `SyncNever` | OS decides, call `Sync()` yourself | anything unsynced |

### Trade-offs

- One writer lock. Appends are serialised, which keeps ordering trivial but means no parallel writes. There is no group commit, so concurrent callers each pay their own fsync under `SyncAlways`.
- Replay reads from disk every time and has no index, so starting from index N still scans the segment that holds N from its start.
- Damage in the middle of the last segment stops the log from opening (`ErrMidCorrupt`) rather than skipping the record or silently truncating. Skipping would hand a replaying state machine a log with a hole in it; truncating would drop acknowledged records. The operator decides, with `TruncateCorrupt` as the escape hatch.
- Compaction pays one directory fsync per deleted segment. On this Mac that is several milliseconds each; compaction is rare, so I took the cost.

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
- `review_test.go` holds the tests added in the review below: replay during appends, replay with a compaction inside it, mid-segment corruption refused, a 15 MiB length in a torn header, directory syncs on first create and after each compaction unlink, a crash after each compaction step, a torn tail right after rotation at every byte offset, a crash between creating a segment and syncing the directory, and fsync failure being sticky.

All 18 tests pass under `go test -race -count=1 ./...` on the machine below.

## Review findings

Each row has a test in `review_test.go`. The first four failed on the code before the fix (checked by running them against commit `e682c71`); the others cover steps that had no test.

| What | Why it mattered | Fix |
|---|---|---|
| `Replay` read the active segment to its current end, then compared the count with the one it saw at the start | Any `Append` during a replay made it fail with `ErrCorrupt` (measured: `holds 103 records, expected ...`) | Each segment is read only up to its record count at the start |
| `Replay` copied the segment list, dropped the lock, then opened files by path | A `Compact` in between unlinked a file and the replay failed with "no such file" | Compaction during a replay defers the unlinks to the end of the last replay. A first version of this fix opened every segment up front instead, and CI on macOS failed it: a replay over about 250 segments ran out of file descriptors |
| A bad record in the middle of the last segment truncated the segment there | Acknowledged, fsynced records after it were dropped with no error (the test flipped one byte in record 4 of 10 and `Open` came back with 4 records) | `ErrMidCorrupt`, with `TruncateCorrupt` to opt in |
| A length field up to 16 MiB in a torn header sized the read buffer | Opening a log with a 108 byte torn tail allocated 15,863,168 bytes | The length is checked against the bytes left in the file first |
| `Compact` unlinked several segments and synced the directory once | The file system may persist a later unlink before an earlier one, and a crash then leaves a gap that `Replay` reports as corruption | Directory fsync after each unlink |
| The first segment was created without a directory fsync | A power cut could lose the file and every acknowledged record in it | Directory fsync on create |
| An fsync error was returned once and the next `Append` went ahead | The fsync failure problem: the next fsync can succeed with the earlier pages gone | The error is sticky until reopen |
| Rotation closed the old segment before the new one existed | A failure creating the new file left the log writing to a closed file | New file and directory sync first, then the old one is closed |
| CI's `gofmt -l . \| (! grep .)` step failed on the macOS runner with exit 1 and no output | The repository showed a red build for a formatting check that had nothing to report | Plain `if [ -n "$out" ]` check |

## Benchmarks

Machine: Apple M1 Max, 10 cores, macOS, Go 1.27.1, local SSD. Command: `go test -bench . -benchtime=2s -run xxx` (single run, so expect some noise).

Rerun after the review fixes, same machine and command:

| Benchmark | ns/op | Throughput |
|---|---|---|
| Append 128 B, SyncNever | 89.5 | 1430 MB/s |
| Append 128 B, SyncInterval 50ms | 101.4 | 1263 MB/s |
| Append 128 B, SyncAlways | 5,524,987 | 0.02 MB/s (about 181 appends/s) |
| Append 1 KiB, SyncNever | 546.0 | 1875 MB/s |
| Append 1 KiB, SyncInterval 50ms | 642.6 | 1593 MB/s |
| Append 1 KiB, SyncAlways | 5,148,348 | 0.20 MB/s |
| Append 4 KiB, SyncNever | 2,172 | 1886 MB/s |
| Append 4 KiB, SyncInterval 50ms | 2,488 | 1646 MB/s |
| Append 4 KiB, SyncAlways | 5,408,230 | 0.76 MB/s |
| Append 256 B, 1 MiB segments (rotating), SyncNever | 4,198 | 61 MB/s |
| Replay 200k x 256 B records | 13.2 ms total | 3988 MB/s (page cache) |
| Open + recovery scan of 200k records (about 50 MB) | 12.5 ms | |

The rotating case was 3,603 ns/op before the review. Rotation now does the same three syncs in a different order, and I have not run enough repeats to say whether the difference is the change or noise. `Replay` no longer fsyncs before reading; it only flushes the write buffer, since reading needs the bytes in the file, not on stable storage.

Reading the numbers:

- `SyncAlways` costs about 5 ms per append here. Go's `File.Sync` on macOS issues `F_FULLFSYNC`, which waits for the drive to flush its own cache, so this is much slower than fsync on Linux. Numbers on Linux will differ; run the benchmark on your target.
- Buffered policies are 40 to 50 thousand times faster per record than `SyncAlways` at 128 B, and the price is the loss window in the table above.
- The rotating case is slower because each 1 MiB rotation creates a file and fsyncs the old segment and the directory.
- Replay and recovery numbers are warm page cache reads, not cold disk.

## License

MIT
