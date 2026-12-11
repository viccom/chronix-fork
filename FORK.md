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

### Added since item 7 (2026-12-06/07, working tree — not yet committed)

Full rationale and evidence: `rs-iot/docs/designs/
2026-12-05-history-chronix-memory-and-segment-convergence-plan.md`
(§6 execution records, §「实施偏差」DEV-1…DEV-9).

8. **Segment lifecycle and scheduling** — `db/lifecycle.rs`, `db/mod.rs`,
   `maintenance.rs`, `chronix-engine/src/index/catalog.rs`.
   No forced flush per pass; per-pass time budget; per-chunk registration so a
   finished merge is visible (and its inputs reclaimable) without waiting for the
   slowest task; one catalog fsync per chunk instead of per output;
   interruptible shutdown with `.tmp` sweep; `trim_allocator` at the end of a
   flush or compaction pass.
9. **Configurable compaction policy** — `chronix-core/src/config.rs`,
   `compaction/picker.rs`. `compaction_strategy` (`hybrid` default, `twcs`,
   `size-tiered`) and `compaction_size_tier_threshold` are now settable; sealed
   shards use a count trigger of 2.
10. **Last-write-wins ordering is now a real invariant** — `db/lifecycle.rs`,
    `compaction/picker.rs`. **Correctness fix, both directions needed.**
    The read path resolves duplicate `(series, timestamp)` by *catalog position*
    (`stream.rs` `build_buckets` restores catalog order; `sort_merge_dedup` lets the
    higher batch index win), so registration order *is* write order. Two paths
    could break it: pass selection used to sort/rotate/truncate **individual
    tasks**, which split a group's chunks and could dispatch the newer chunk first;
    and `pick_size_tiered` emitted a group's multi-tier chunks in tier order
    (Tiny→Small→Medium→Large), which is unrelated to segment age. Selection is now
    group-atomic (`select_pass_tasks`, `task_group_key`) and size-tiered tasks are
    emitted in ascending input-segment order. Regression: 5 unit tests in
    `pass_selection_tests`, 1 picker ordering test, and
    `lww_consistency::a_split_group_still_registers_in_ascending_segment_order`,
    which drives the real `flush -> compact -> execute/execute_stream` path.
11. **Memory accounting units** — `db/lifecycle.rs`, `db/mod.rs`,
    `chronix-core/src/config.rs`.
    `compaction_inflight_bytes` and the `compaction_max_inflight_bytes` budget were
    both denominated in the **compressed** on-disk size of a task's inputs. Measured
    on profile A at 100k/s, a running pass reported ~8 MiB while its RSS increment
    over the quiet baseline was ~707 MiB (86x), so no value an operator could set
    would ever bind, and the "bound the transient working set" knob was inert. Both
    now use `estimated_task_footprint_bytes` (`rows x (columns x 8 + 156)`), the same
    conservative unit the per-task cap splits on. **Breaking for observability**: the
    `chronix_compaction_inflight_bytes` gauge changes unit and reads ~2 orders of
    magnitude higher for the same work. Note this is *not* a breaking change for
    anyone outside this tree: neither gauge exists in either repo's HEAD, and the
    deployed instance does not export the family at all, so no dashboard or alert
    can have depended on the old reading.
    **It is a behaviour change, and whether it binds cannot be predicted statically
    (I got this wrong three times, so the earlier sizing table is withdrawn).** The
    budget compares against the footprint sum of *all tasks selected for the pass*,
    which needs "rows read per pass" — and that is not derivable from the write
    arrival rate, because size-tiered re-merges already-merged segments
    (write amplification). Parsing 844 real segment headers in a profile A dataset
    shows a bimodal size distribution: fresh p50 = 4,509 rows, compacted
    p50 = 896,370 rows (~200x apart; 99.5% of rows live in compacted segments).
    A pass of only fresh segments estimates 0.29 GiB; any re-merged content moves
    that by orders of magnitude. Do **not** reason "N segments/group => X GiB".
    Also do not compare against the RSS increment during a pass: that reflects only
    the `max_par` = 8 concurrently executing tasks, while the budget is the whole
    ~184-task pass (~23x structure difference).
    Resolving it needs measurement: read the new-basis gauge directly, plus
    `compaction_deferred_tasks` / `max_segments_per_group`.
    Separately, `transient_memory_bytes()` no longer adds `flush_inflight_bytes`,
    because `memtable_memory_bytes` is already "active + frozen": summing both
    double-counted the frozen memtable and let accounting exceed `RssAnon`.

## Verified on this fork (16 vCPU / 31 GiB dev box, `-j 2`)

> **Build-artifact footprint.** `[profile.dev] debug = "line-tables-only"` (2026-12-10).
> The `chronix` crate has ~62 integration-test binaries that each link DataFusion
> statically; with full debuginfo they were 1.2–1.65 GiB each (plus ~37 examples at
> ~270 MiB), so one change to a shared type relinked about 75 GiB, and a day of
> iteration left 125 GiB of workspace-member artifacts. The same lib test binary is
> 0.51 GiB with line tables only (−57%). Backtraces keep file:line; variable/type
> detail is gone. To inspect variables in a debugger, build with `--profile dev-full`.
> Test count is unchanged (312 lib tests). To reclaim space after heavy iteration,
> `cargo clean -p <crate>` removes that crate's artifacts and keeps third-party
> `.rlib`s, so the next build relinks rather than rebuilding DataFusion.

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
| Read+write mixed: 200 QPS@50 + 100k/s×50 write, **30 min** on a 360M-point DB copy, c4 + 5 ms | Write PASS 180,033,500 pts / **99,990/s**, 0 err, 0 rejected; read **226,466 rows/s**; requested 200 QPS, achieved **178.7 QPS**, p99 **514 ms**, p999 664 ms — mixed SLA missed; segments 6,563→12,372; RSS ~5.3 GiB |
| Controlled 5-min mixed A/B, same 12k-segment copy | baseline 177.6 QPS / p99 537.5 ms / 225.4k rows/s; **+measurement index** 179.1 / 508.1 / 227.2k; **+batch registration (c4)** 182.7 / 491.4 / 231.9k; **+c8/c8** 184.4 / 492.2 / 234.0k; all writes ~100k/s, 0 rejected |
| **30-min mixed, clean 6,563-segment start, c8 + 5 ms** | **PASS 191.9 QPS, p99 420.6 ms, 243,086 rows/s; writes 180,027,500 / 99,986/s, 0 err, 0 rejected; segments 12,003** |
| 30-min mixed from a 15k-segment state (stress, not clean-start) | 170.3 QPS / p99 573.2 ms / **215.8k rows/s**; writes 180,025,500 / **99,985/s**, 0 err, 0 rejected; segments 15,003→16,093; RSS ~5.8 GiB |
| kill -9 PerBatch (989 ACKed batches) | PASS, all complete after WAL replay |
| Retention/compaction (scaled) | PASS, directory shrinks, recent reads intact |
| chronix lib tests | 304 passed, 0 failed, 3 ignored (re-measured 2026-12-07, incl. DEV-1/DEV-3/DEV-9 tests) |
| chronix-engine tests | 376 unit + 4 integration = **380 passed, 0 failed** (re-measured 2026-12-07, incl. DEV-2 ordering + cap-unit tests) |
| chronix-core tests | **247 passed, 0 failed** (re-measured 2026-12-07; +2 vs the old 245) |
| **full §4 canonical gate**: `cargo test -p chronix-core -p chronix-engine -p chronix` (lib + 59 integration binaries) | **1390 passed, 0 failed, 3 ignored** across 64 binaries — re-measured 2026-12-07 05:46 after items 8–11 |

> The 1390 above is the post-change §4 gate (`rc_full=0`, log
> `/tmp/stage4c-tests-20261207-034830.log`, inner `/tmp/s4c-full.log`);
> per-crate 763 (chronix lib+integration) + 247 (core) + 380 (engine) = 1390.
> The 3 ignored are the manual long-load soaks, not skipped failures.
| `cargo fmt --all --check` + `clippy -D warnings` (core/engine/chronix, all targets) | clean |
| `cargo check` Linux / `cargo xwin` Windows-msvc (workspace default members) / apple-darwin (POC linking this fork) | all exit 0 — **measured before items 8–11; not re-run since** |
| platform gating after items 8–11 (code review, 2026-12-07) | the new code adds **no** new `cfg` gates: `trim_allocator` is `#[cfg(target_os = "linux")]` with an empty non-Linux definition, `with_deferred_sync(cfg!(...))` and `if cfg!(target_os = "linux")` are *expressions* that compile on every target, and DEV-9's unit conversions are platform-independent |

### Manual diagnostics

`crates/chronix/src/db/lifecycle.rs` keeps an `#[ignore]` test that exports every active
segment of a closed database as CSV; `examples/compaction_policy_model.rs --snapshot` reads it.
It opens the database read-only and creates nothing:

```bash
CHRONIX_DUMP_DIR=/path/to/data CHRONIX_DUMP_OUT=/tmp/segments.csv \
  cargo test -j 2 -p chronix --lib dump_active_segments_csv -- --ignored --nocapture
```

### Batch A/B (2026-12-09, `480ee52` + `170021b`)

12. **Flush age decoupled from the maintenance cadence** — `chronix-core/src/config.rs`,
    `chronix/src/maintenance.rs`. New `ChronixConfig::max_unflushed_age: Option<Duration>`.
    Before this, `spawn_flush` derived the age trigger from `maintenance_interval`, so a
    short polling interval (`5 s` in the rs-iot soak) was also a 5 s flush deadline and
    produced a small-flush storm (~20 MiB per flush; 18,667 Tiny segments after 10 h).
    `maintenance_interval` is now polling only. **Behaviour change for callers that do not
    set the new key**: the default is `None`, i.e. no age trigger, where previously the
    maintenance cadence flushed a low-rate memtable. rs-iot sets `60 s` explicitly;
    `chronixd` exposes `max_unflushed_age_secs` (`0` = off) so a server deployment is not
    left without a low-rate flush.
13. **Aged flush yields to write backpressure** — `chronix/src/maintenance.rs`. While the
    largest `(shard, measurement)` group is above `4 × count_trigger`, an age-triggered
    flush is skipped (a full memtable still flushes unconditionally). Hard cap: at
    `10 × max_unflushed_age` it flushes regardless, so a backlog cannot keep data in the
    WAL forever. **Worst-case residence is therefore `10 ×` the configured age** (rs-iot
    default `60 s` ⇒ `600 s`). `DatabaseStatistics.compaction_backpressure_active` and the
    `chronix_compaction_backpressure_active` gauge expose the state.
    Tests: `maintenance_cadence_does_not_age_flush_a_low_rate_memtable`,
    `a_low_rate_memtable_is_flushed_on_the_age_trigger`,
    `aged_flush_yields_to_backpressure_until_the_age_cap`, `over_threshold_flush_ignores_backpressure`,
    `statistics_report_backpressure_when_a_group_exceeds_the_heavy_threshold`.

Known coupling, not a bug: `shard_duration` also sets the absolute out-of-order window
(`ooo_shard_tolerance` is counted in shards). rs-iot's default shard grew from 1 h to
`retention/60` (12 h at 30 d), which widens the window from ±2 h to ±24 h; an explicit
short shard narrows it just as fast (`60 s` ⇒ ±2 min).

### Batch F / LVC correctness (2026-12-11)

14. **The last-value cache can no longer be poisoned by a cold-start late write** —
    `chronix-engine/src/cache/lvc.rs`, `chronix/src/db/write.rs`,
    `chronix/src/db/query.rs`. `last_value` used to trust a cache hit unconditionally,
    while the write path inserted every point into the LVC. After a restart the cache
    is empty, so an out-of-order (older) point arriving first became the cached answer;
    `last_value` then returned it instead of the newer flushed point, for ever.

    Writes now call `update_if_present`: they refresh an existing entry but never create
    one. Entries are created only by `last_value` after a full scan. A cache hit is
    additionally validated against the memtable candidate and the newest bloom-filtered
    segment for the measurement, and re-read once after validation so a concurrent write
    that refreshes the entry cannot be missed. The scan result is written back to the LVC
    before returning, restoring the fast path for subsequent current-value queries.

    Tests: `update_if_present_never_creates_an_entry`,
    `update_if_present_keeps_the_newest_existing_point`, and the integration test
    `last_value_ignores_an_out_of_order_point_after_restart_with_lvc` (restart → late
    older point → return flushed newer point → seeded cache stays correct → newer write
    refreshes it).

14. **Compaction working-set gauge** — `chronix/src/db/{mod,accessors,lifecycle}.rs`.
    `DatabaseStatistics.compaction_working_set_bytes` (gauge
    `chronix_compaction_working_set_bytes`) is the footprint of the compaction chunk
    executing right now (at most `compaction_concurrency` tasks), released chunk by chunk.
    `compaction_inflight_bytes` stays the whole-pass committed footprint and the pass-boundary
    signal the soak's RSS gate keys on. The two differ by pass/chunk — profile A, run E4: 3.6–23.8
    GiB committed against 0.17–1.24 GiB resident, about 19x (154 groups / concurrency 8).
    `transient_memory_bytes()` now uses the working set.

    **Tried and reverted (2026-12-09, run E4):** stop `select_pass_tasks` from trimming by
    `compaction_max_inflight_bytes`, so that a pass reaches every group instead of deferring
    two thirds of them. It did remove the deferral (deferred peak 142 → 0, backpressure
    15.1% → 5.6% of samples, seed p99 33.6 → 13.8 ms) but the peak `max_group` stayed at 17
    and **per-pass work stopped being bounded**. The byte budget was also capping rewrite
    amplification: under a two-way size-tiered merge whose Tiny tier never graduates, every
    pass rewrites each group's whole history, so within 30 minutes the pass grew from 5 s to
    23.5 s and its committed footprint from 3.6 to 23.8 GiB. The selection change is
    reverted; the gauge, the chunk-level guard and their tests stay. Artifacts:
    `chronix-test-artifacts/history-bench-runs/20261209-compaction-e4-coverage-fix/`.
    The amplification, not group coverage, is what has to be fixed next.

15. **Compaction convergence: similar-size runs, output target, terminal pairs** —
    `chronix-engine/src/compaction/picker.rs`, `chronix/src/db/{mod,lifecycle,accessors}.rs`
    (`2026-12-11`). The picker now plans by segment id order: split into runs whose
    decoded sizes are within `SIZE_RUN_RATIO` (4x), fill each run to half of
    `compaction_max_input_bytes`, and never emit a task whose decoded input exceeds the
    hard cap. An adjacent pair over the cap is **terminal**: no task is emitted, so the
    executor no longer reads and refuses it on every pass. `PickOutcome` reports
    `unmergeable_pairs`; `DatabaseStatistics.compaction_unmergeable_pairs` (gauge
    `chronix_compaction_unmergeable_pairs`) carries it. If the estimate is wrong for a
    schema, an `InputTooLarge` refusal memoizes the task's input-id set and the picker
    skips it until an input leaves the catalog; `compaction_refused_tasks_pending`
    (gauge `chronix_compaction_refused_tasks_pending`) exposes the memo. Tests:
    the eight size-run planner cases, `no_task_ever_exceeds_the_cap_or_has_one_input`,
    `a_cap_below_every_pair_emits_nothing_and_reports_it`, and `lww_consistency`.

    **Overlap follow-up (2026-12-11, B).** A size run now also joins a segment whose
    time range overlaps the run, and an overlapping chunk may grow past the soft target
    up to the hard cap instead of splitting into two overlapping outputs. New flushes
    after the big segment's range remain separate. Overlap diagnostics no longer log one
    warning per pair per pass: per-pair detail is `debug!`, and at most one summary
    `warn!` is emitted per minute per process. Tests:
    `a_small_segment_inside_a_big_segment_time_range_is_folded`,
    `a_new_small_flush_after_the_big_range_is_not_folded`, and
    `overlapping_chunks_are_not_split_while_under_the_hard_cap`.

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
The clean-start 30-min mixed run measured **243,086 rows/s at 191.9 QPS,
p99 420.6 ms** while a 100k/s writer ran alongside it. The original code on the
same kind of start measured 178.7 QPS / p99 514 ms, so the index + batch
registration work closed the mixed gate for a clean instance. A 15k-segment
start still degrades (170.3 QPS / 573 ms); that is the remaining segment
equilibrium boundary.

## Residuals / not done here

- 30-min **mixed** read+write soak passes from a clean 6,563-segment start:
  **191.9 QPS / p99 420.6 ms / 243,086 rows/s**, writes 99,986/s, 0 rejected.
  A run from a 15k-segment state still degrades to 170.3 QPS / 573 ms, so
  **segment growth/flush explosion**, not catalog scans, is the remaining
  long-run boundary. The engine now needs either a larger flush threshold,
  multi-flush segment packing, or bounded incremental compaction.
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

## Next tuning priorities (source-level)

**Implemented since the first P0 pass (commits `2734edc`, `4259155`):**

1. **Per-measurement catalog index.** `SegmentCatalog` now keeps a derived
   `measurement -> segments` index, so `active_segments_for_measurement()` no
   longer scans all shards. Controlled p99: 537.5→508.1 ms.
2. **Batch catalog/bloom registration.** A flush now reserves IDs once, appends
   all catalog entries with one manifest fsync (`add_segments`), indexes blooms
   under one lock, and checks overlaps under one catalog read lock. Controlled
   p99: 508.1→491.4 ms; full `chronix` suite and kill -9 re-verified.

**Still open, in priority order:**

1. **Flush segment explosion / segment coalescing.** Every flush writes one
   segment per measurement: 1,000 measurements means 1,000 new segments per
   flush. The compaction pass then merges whole `(shard, measurement)` groups;
   under sustained 50-writer load it does not reach an equilibrium (15k→16k
   segments in the 30-min stress). Larger flush thresholds, multi-flush segment
   packing, or bounded incremental compaction are the likely fixes.
2. **Compaction scheduling and policy.** The picker is hybrid TWCS + size-tiered
   with 4/4 thresholds (`crates/chronix-engine/src/compaction/picker.rs:110`);
   c8/c8 improved 5-min QPS only marginally. Tune the thresholds, write-amplify
   budget and pass duration; avoid a full 1,000-task pass under live reads.
3. **Query admission and projection.** Cap in-flight queries at the adapter
   (semaphore) and use `Parallelism::Serial` or a small fixed thread count;
   a qp=1 probe was slightly worse (181.0 QPS), so do not change this blindly.
   Read only the value column(s) the series can actually use instead of
   `SELECT *`, and add a SQL plan cache keyed by metric/agg/time shape.
4. **Adaptive WAL group commit.** The current 5 ms delay is a fixed sleep before
   the fsync leader (`crates/chronix-engine/src/wal/writer.rs:505`). It works at
   1,000 batches/s but adds 5 ms to every low-rate batch. Make it a maximum wait
   that ends as soon as a pending writer arrives (or skip it when alone), and
   consider `sync_data` where metadata durability permits.
5. **Memory profiles.** 4 GiB accounted memory is proven; 256 MiB is not.
   Benchmark 512 MiB/1 GiB profiles, or raise the documented minimum, and report
   RSS separately from accounted memory (mixed RSS was ~5.3 GiB).
6. **Native three-OS runtime.** Windows currently compiles because `madvise` is
   compiled out; it loses read prefetch hints. Add Windows `PrefetchVirtualMemory`
   (or accept/document the no-op), and run the gate on native Windows/macOS CI,
   not only cross-compilation.
7. **Long-run capacity.** 360M points occupied ~388 MiB (~1.08 B/point) after
   compaction; 100k/s for 30 days is ~259B points, so retention, compression and
   compaction throughput must be part of the deployment envelope. Run a 6h/24h
   soak and measure write amplification and segment-count equilibrium.
