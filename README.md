# pagedb

A transactional storage engine written from scratch in C++20: 4 KiB pages, a buffer pool with LRU or CLOCK
eviction, a B+tree with range scans, a write-ahead log with ARIES-style crash recovery, and serializable
transactions through two-phase locking. About 2,300 lines, no dependencies.

![Terminal recording: a transaction's uncommitted change reaches the disk, the process crashes, and reopening rolls the change back; then 1,000 databases survive simulated power cuts](docs/demo.gif)

*An uncommitted change reaches the disk, the process dies, and reopening the database rolls it back.
Recorded with [`docs/demo.tape`](docs/demo.tape).*

```cpp
auto db = pagedb::DB::open("bank");
db->run([](pagedb::Transaction& t) {        // retries if it loses a deadlock
  auto from = std::stol(*t.get("alice", /*for_update=*/true));
  t.put("alice", std::to_string(from - 10));
  t.scan("a", "c", [](auto key, auto value) { return true; });
});                                         // durable once run() returns
```

## Results

Measured with `pagedb_bench` on an Apple M3 (8 GB, internal SSD). Commits use `F_FULLFSYNC`, which on macOS is
what flushes the drive's own cache.

**Throughput, one thread.** 500,000 rows, 16-byte keys, 100-byte values, 1,000 operations per transaction,
256 MiB cache, everything in memory, fsync at every commit.

| Operation | pagedb (ops/s) | SQLite 3.50.4 (ops/s) |
|---|---|---|
| sequential insert | 188k | 169k |
| random read | 1,166k | 989k |
| random update | 133k | 24k |
| full scan (rows/s) | 36,579k | 11,106k |

SQLite ran with the same page size, cache and durability (WAL mode, `synchronous=FULL`, `fullfsync=1`). It is a
yardstick, not a contest: SQLite also interprets SQL, and pagedb does far less. The gap in random updates has a
simple cause. SQLite's log stores a whole page for each page changed; pagedb's stores just the changed row, except
the first time a page is touched after a checkpoint.

**Group commit.** Every transaction writes one row and waits for its own fsync. Concurrent commits share one, so
throughput grows with the number of threads although the disk gets no faster.

| Threads | commits/s | commits per fsync |
|---|---|---|
| 1 | 225 | 1.0 |
| 4 | 698 | 2.1 |
| 16 | 2,630 | 8.1 |
| 64 | 10,010 | 32.1 |

Commit rates follow the SSD's sync time, which varies: over four runs, 164 to 341 commits/s with one thread and 7,675 to
10,010 with 64. Commits per fsync did not change.

**Eviction policy.** Disk reads per random lookup, with a pool of 10% of the data. CLOCK does 2 to 4% more reads than
exact LRU, in exchange for only setting a bit on each access instead of relinking a list.

| Access pattern | LRU | CLOCK |
|---|---|---|
| uniform | 0.918 | 0.938 |
| Zipf 0.99 | 0.520 | 0.538 |
| Zipf 0.99 with range scans | 0.604 | 0.626 |

**Crash recovery.** The process dies without a checkpoint, leaving one transaction open.

| Log to replay | records | time to open |
|---|---|---|
| 16 MiB | 33,343 | 0.07 s |
| 64 MiB | 130,953 | 0.22 s |
| 256 MiB | 617,751 | 0.86 s |

## How it is tested

`kill -9` alone proves little: the operating system still writes out everything the process had handed over. Real
power loss also loses, reorders and tears writes that were never synced. So the engine talks to the disk through a
small interface, and the main test swaps in a [simulated disk](tests/sim_fs.h) that does exactly that.

- **Power loss.** Random transactions run until the power is cut at a random disk operation, often again during
  recovery. Afterwards the database must hold exactly the committed transactions, and every page must check out.
  The longest run covered 12,000 seeds: **71,456 power cuts while running and 22,162 during recovery, no wrong results.**
- **Do the tests notice bugs?** [`tests/mutants.sh`](tests/mutants.sh) removes one safety rule at a time (log before
  page, fsync at checkpoint, full-page images, ...) and expects a test to fail. All 10 are caught.
- **Concurrency.** 8 threads transfer money, scan the total, and split and merge pages in a pool so small that they
  keep evicting each other's pages. The total must never change.
- **Also:** comparison with `std::map` over 120,000 random operations, isolation anomalies, deadlocks, real `SIGKILL`,
  and corrupted files. Everything passes under AddressSanitizer, UBSan and ThreadSanitizer.

## Build

Needs CMake and a C++20 compiler, on macOS or Linux.

```bash
cmake -S . -B build && cmake --build build -j
ctest --test-dir build --output-on-failure
./build/pagedb mydb                          # interactive shell
./build/pagedb_test power_loss 5000          # more crash seeds
./build/pagedb_bench                         # the tables above, about a minute
```

## How it works

| File | What it does |
|---|---|
| [`src/page.h`](src/page.h) | slotted pages with checksums |
| [`src/buffer_pool.cc`](src/buffer_pool.cc) | page cache, pinning, LRU and CLOCK |
| [`src/wal.cc`](src/wal.cc) | log records, segments, group commit |
| [`src/btree.cc`](src/btree.cc) | search, split, merge, scan, redo |
| [`src/lock_manager.cc`](src/lock_manager.cc) | two-level locks, deadlock detection |
| [`src/db.cc`](src/db.cc) | transactions, checkpoints, recovery |

### Design decisions

- **Steal, no-force.** Uncommitted pages may be written out, so transactions can be larger than memory, and commit
  writes only the log. That is why recovery needs both redo and undo.
- **Redo is physical, undo is logical.** Redo replays each change on the same page, guarded by the page's LSN. Undo goes
  through the tree by key, because a split may have moved the key since. Each undo step logs a compensation record,
  so a crash during rollback resumes where it stopped.
- **A split is one log record** holding images of every page it changed. It is in the log entirely or not at all, so
  recovery never meets a half-finished split.
- **Full-page images against torn writes.** A 4 KiB write can stop half way, and a small redo record cannot repair half a
  page. The first change to a page after each checkpoint logs all of it, as PostgreSQL does.
- **Splits happen on the way down.** Any node too full to take another separator is split before moving on, so a
  split never has to climb back up the tree.
- **Locks and latches are separate.** Locks protect transactions, last until commit, and can deadlock. Latches protect
  bytes, last for one operation, and cannot deadlock: tree latch first, then a single leaf. No thread waits for a
  lock while holding a latch.
- **Scans lock the whole tree** in shared mode, and writers announce themselves with an intention lock. This rules out
  phantoms simply, at the price below.
- **A failed fsync is final.** The kernel may forget the unwritten pages, so a retry can "succeed" and lose data. The
  database stops, and recovers from the log when reopened.

### Limitations

- A scan blocks all writers until its transaction ends. Next-key locking or MVCC would fix that.
- A checkpoint pauses writers while it flushes. ARIES's fuzzy checkpoints avoid this.
- Splits and merges latch the whole tree.
- Keys are limited to 255 bytes and values to 700. There are no overflow pages.
- The data file is reused but never shrinks. Files are not portable to big-endian machines.
