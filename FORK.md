# Chronix fork notes

Base: upstream `aa663c8` (`0.11.0`, MIT OR Apache-2.0). Single-author,
pre-1.0 project. This fork exists to make the embedded Chronix engine meet the
rs-iot history targets: three OS platforms, sustained 100k pts/s at up to 50
writers, and 50-way concurrent reads.

## Root cause of the original 100k/s failure (source-level)

Upstream runs flush and compaction on **one** maintenance thread
(`chronix/src/maintenance.rs`), and both the write-side flush signal and the
drop/close handshake serialize on `lifecycle`:

- `compact()` calls `flush()` first, then runs the whole K-way-merge compaction
  synchronously (`db/lifecycle.rs`). At 1000 measurements one compaction pass
  ran ~210s.
- The maintenance loop only flushes when it is *not* inside `compact()`
  (`maintenance.rs one_pass`), so during a compaction pass a full memtable has
  no way to drain.
- Admission returns `TransientOverload` when `total_memory >= max_memtable_memory`
  (`db/write.rs check_admission`) — the promise "a flush is signalled and will
  resolve it" is unkeepable while compaction owns the only flusher.

Measured: 4 GiB budget failed at 369s, 12 GiB at 1366s — more memory only moves
the wall, because the block is *duration of a compaction pass*, not size.

## Changes (all in the embedded `chronix`/`chronix-engine`/`chronix-core` crates; `chronixd` untouched)

1. **Windows build** — `chronix-engine/src/segment/reader.rs`.
   `memmap2` exposes `advise`/`advise_range`/`unchecked_advise` only on Unix;
   the three calls are advisory hints (sequential-read, prefetch, page-don't-need).
   Now `#[cfg(unix)]`. Windows compiles without changing read correctness.

2. **Dedicated flush thread** — `chronix/src/maintenance.rs`, `db/mod.rs`.
   Flush moves to its own `chronix::flush` thread that does **not** take the
   `lifecycle` lock, so a compaction pass can never starve it. `maybe_flush()`
   and admission wake it (`db/write.rs`). `flush_gate` still allows one flush at
   a time; `close()` stops+joins it before taking `flush_gate` (no deadlock).

3. **Parallel segment writes** — `chronix-engine/src/memtable/flush.rs`,
   `chronix-core/src/config.rs` (`flush_concurrency`, default 4).
   One flush writes one segment per measurement; jobs are collected then written
   by `flush_concurrency` threads (bound = peak flush memory). Catalog/bloom/tag
   registration stays serial (shared mutable state, and it is cheap), and
   segment ids are allocated in job order so registration stays deterministic.

4. **Accurate liveness error** — `db/mod.rs dead_background_thread()`.
   `check_writable`/admission now name *which* thread (`maintenance` vs `flush`)
   died and state the real consequence, so a lost flush thread is not
   misdiagnosed as the maintenance thread.

5. **Correct implicit close after the split** — `db/mod.rs`.
   A dedicated flush thread may hold its upgraded `Arc<DbInner>` outside the
   lifecycle lock, so `Arc::strong_count` can no longer identify the last user
   handle. A separate `user_handles` count is maintained by `Clone`/`Drop`;
   background handles (`background = true`) and their clones do not count.
   This keeps last-user-drop → `close()` correct (lock release + WAL flush)
   even while a background pass is alive. Covered by
   `last_user_drop_closes_with_a_background_handle_alive`.

6. **Thread-spawn fail-soft** — `maintenance.rs`, `db/mod.rs`.
   `spawn`/`spawn_flush` now return `DbError` instead of `expect`-panicking when
   the OS refuses a thread; `Chronix::open` propagates it so an embedded host can
   enter `init_failed` rather than aborting.

7. **WAL group-commit coalescing** — `chronix-core/src/config.rs`,
   `chronix-engine/src/wal/writer.rs`. New `WalConfig::group_commit_delay`
   (default `0`, preserving upstream). A sync leader can optionally wait a few
   milliseconds before flushing the shared `BufWriter`, letting concurrent
   small batches land in one write/fsync. At 50 writers × 100 points, 5 ms is
   enough to move the workload from disk-bound 93.6k/s to the gate rate without
   changing `PerBatch` durability.

## Verified on this fork (16 vCPU / 31 GiB dev box, `-j 2`)

| Gate | Result |
|---|---|
| Write 100k/s, 4 writers, 30 min | PASS avg 99,928/s, 0 err, 0 rejected, memtable peak 649 MiB, RSS 1.6 GiB, segments bounded ~5–7k |
| Write 100k/s, **50 writers × 2,000 pts/batch**, 30 min | PASS avg 99,901/s, 0 err, 0 rejected, RSS 1.81 GiB; `compaction_concurrency=1` left 26,026 segments |
| Write 100k/s, **50 writers × 100 pts/batch** (1,000 batches/s), c4 + 5 ms group delay | PASS 30 min: avg 99,830/s, p1 97.7k/s, 0 err, 0 rejected, RSS 1.70 GiB, 6,563 segments, close 16.2 s |
| Same 100-pt workload without tuning | 93.6k/s at 10.6 min; 3k write IOPS / 85% disk util, CPU 0.63 |
| Read 200 QPS, **50 conc**, 1 h window, 4-writer dataset | PASS p99 134 ms, 198,423 rows/s |
| Read 200 QPS, **50 conc**, 1 h window, final c4 6.5k-segment dataset | PASS p99 176.7 ms, 254,277 rows/s |
| Read 200 QPS, **50 conc**, 1 h window, 26k-segment c1 dataset | PASS p99 226.6 ms, 253,685 rows/s (audit) |
| Read saturated, **50 conc**, closed-loop, final c4 dataset | 434,831 rows/s (340.3 QPS), p50 140 ms, p99 312 ms |
| Read+write mixed: 200 QPS@50 + 100k/s×50 write, **10 min** on the 180M-point DB | GATE2 PASS 195,377 rows/s, read p50 70ms / p99 352ms, write_errors 0, read errors 0 |
| kill -9 PerBatch (989 ACKed batches) | PASS, all complete after WAL replay |
| Retention/compaction (scaled) | PASS, directory shrinks, recent reads intact |
| chronix lib tests | 291 passed, 3 ignored |
| chronix-engine tests | 365 passed |
| chronix-core tests | 245 passed |
| full `chronix` suite, default features (lib + 59 integration binaries) | **745 passed, 0 failed, 3 ignored** |
| `cargo fmt --all --check` + `clippy -D warnings` (core/engine/chronix, all targets) | clean |
| `cargo check` Linux / `cargo xwin` Windows-msvc (workspace default members) / apple-darwin (POC linking this fork) | all exit 0 |

## Read records/s target (derived from mainstream reference)

The user set the read bar as "up to 50 concurrent readers, and a returned-records
rate to be taken as the average of mainstream history TSDBs." For the same
single-node edge/server class (8C/16G), the two directly comparable published
figures in the rs-iot research note are (not independently re-measured here):

- GreptimeDB: **285k rows/s**;
- TimescaleDB: **131k rows/s**.

Their average is **208k rows/s**, so the adopted gate is rounded down to
**200,000 returned records/s**. QuestDB's 8.59M rows/s is excluded: it is a
32C/256G JVM deployment, a different hardware and packaging class. The target is
also sanity-checked against the incumbent on the **same box and same topology**
(rs-iot `bench/history-100k`, 100k series, 100k pts/s):

- Incumbent tsink, 30-min concurrent soak: 126.9 QPS × 1,637.9 pts/query ≈
  **208k rows/s**, but p99 = **2,115 ms** (already breaching the 500 ms SLA).
- Public band (IoTDB-Benchmark et al.): a single 10–100k-row time-range /
  group-by query completes in ~10 ms–1 s on server hardware; 50 such readers
  aggregate to roughly low hundreds of thousands of rows/s on one node.

**Adopted target: ≥ 200,000 returned records/s sustained at 50 concurrent
readers with p99 < 500 ms.** The final c4 dataset measures **254,277 rows/s** at
the 200-QPS gate (p99 177 ms) and **434,831 rows/s** closed-loop (p99 312 ms).
The 10-min mixed run measured 195,377 rows/s while a writer ran alongside it,
which is a stress figure rather than the read-only gate.

## Residuals / not done here

- 30-min **mixed** read+write soak (a 10-min mixed run passed at 195k rows/s;
  30-min write-only and read-only soaks each passed independently).
- 50 writer threads at a **50 ms / 100-point** cadence need
  `group_commit_delay=5ms` and `compaction_concurrency=4` on this disk. Without
  them the same workload is 93.6k/s.
- `compaction_concurrency=1` passes the 4-writer gate but leaves 26,026 segments
  after a 30-min 50-writer run; c4 keeps the final b100 run at 6,563. A 30-day
  deployment should use c4 or further compaction work.
- Read concurrency 50 needs a **query-side admission gate** if the host also fans
  DataFusion partitions; the engine's `parallelism` is per query. rs-iot should cap
  in-flight queries (`semaphore ≤ ~cpu/parallelism`) or set `Parallelism::Serial`
  per query. Not an engine fork change — an adapter concern, flagged for P3/P4.
- Fork is pinned by path/commit; rebase on upstream and re-run the 3-OS matrix + the
  full gate set on every Chronix version bump.
