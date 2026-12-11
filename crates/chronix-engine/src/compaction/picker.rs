//! Compaction picker — decides which segments to compact.
//!
//! Implements a **hybrid** compaction strategy combining:
//!
//! - **TWCS** (Time-Window Compaction Strategy) — groups segments by time
//!   shard and triggers compaction when L0 count exceeds a threshold.
//! - **Size-tiered merging** — within each time window, groups segments
//!   by size tier and merges segments in the same tier when their count
//!   reaches a configurable threshold.
//!
//! Both strategies respect shard boundaries (never compact across shards)
//! and support multi-level tiering (L0→L1→L2).
//!
//! A **write-amplification budget** tracks cumulative bytes rewritten per
//! compaction cycle. Low-priority merges are deferred when the budget is
//! exhausted, preventing runaway background I/O.
//!
//! Compaction policies are **configurable per namespace** via
//! [`CompactionPolicy`].

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

use crate::index::SegmentCatalogEntry;
use chronix_core::{SegmentFile, ShardId};

// Re-export `SegmentState` from `chronix_core` for backward compatibility.
pub use chronix_core::SegmentState;

/// Compaction level for segment tiering.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum CompactionLevel {
    /// Level 0: direct memtable flushes.
    L0 = 0,
    /// Level 1: first compaction pass.
    L1 = 1,
    /// Level 2: full shard optimization.
    L2 = 2,
}

impl CompactionLevel {
    /// Returns the next compaction level.
    #[must_use]
    pub fn next(self) -> Self {
        match self {
            Self::L0 => Self::L1,
            Self::L1 | Self::L2 => Self::L2,
        }
    }
}

impl std::fmt::Display for CompactionLevel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::L0 => write!(f, "L0"),
            Self::L1 => write!(f, "L1"),
            Self::L2 => write!(f, "L2"),
        }
    }
}

// ---------------------------------------------------------------------------
// Size-tier classification
// ---------------------------------------------------------------------------

/// Size tier for grouping segments by byte size.
///
/// Used by the size-tiered compaction pass to group similarly-sized
/// segments together, preventing merges of very small segments with very
/// large ones (which would waste I/O bandwidth).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SizeTier {
    /// Segments < 1 MB.
    Tiny,
    /// Segments 1–10 MB.
    Small,
    /// Segments 10–100 MB.
    Medium,
    /// Segments ≥ 100 MB.
    Large,
}

impl SizeTier {
    /// Classify a segment by its byte size.
    #[must_use]
    pub fn classify(byte_size: u64) -> Self {
        match byte_size {
            0..1_048_576 => Self::Tiny,              // < 1 MB
            1_048_576..10_485_760 => Self::Small,    // 1–10 MB
            10_485_760..104_857_600 => Self::Medium, // 10–100 MB
            _ => Self::Large,                        // ≥ 100 MB
        }
    }
}

impl std::fmt::Display for SizeTier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Tiny => write!(f, "Tiny(<1MB)"),
            Self::Small => write!(f, "Small(1-10MB)"),
            Self::Medium => write!(f, "Medium(10-100MB)"),
            Self::Large => write!(f, "Large(≥100MB)"),
        }
    }
}

// ---------------------------------------------------------------------------
// Compaction policy
// ---------------------------------------------------------------------------

/// Compaction strategy selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum CompactionStrategy {
    /// Pure TWCS — count-based trigger only (legacy).
    Twcs,
    /// Size-tiered only — groups by segment size.
    SizeTiered,
    /// Hybrid TWCS + size-tiered (recommended default).
    #[default]
    Hybrid,
}

/// Per-namespace compaction policy configuration.
///
/// Controls how the compaction picker selects candidate segments for
/// merging. Every setting has a sensible default; namespaces without
/// an explicit policy inherit the global default.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompactionPolicy {
    /// Which strategy to use (default: Hybrid).
    pub strategy: CompactionStrategy,
    /// Minimum segments in a count group to trigger TWCS compaction (default: 4).
    pub count_trigger_threshold: usize,
    /// Minimum segments in a size tier to trigger size-tiered merge (default: 4).
    pub size_tier_threshold: usize,
    /// Maximum write amplification ratio per cycle (default: 10.0).
    /// Compaction tasks are deferred when cumulative bytes rewritten
    /// exceed `max_write_amplification * total_input_bytes`.
    pub max_write_amplification: f64,
}

impl Default for CompactionPolicy {
    fn default() -> Self {
        Self {
            strategy: CompactionStrategy::default(),
            count_trigger_threshold: 4,
            size_tier_threshold: 4,
            max_write_amplification: 10.0,
        }
    }
}

impl CompactionPolicy {
    /// Clamp all thresholds to valid ranges.
    ///
    /// - `count_trigger_threshold` and `size_tier_threshold` are clamped to `[2, 1000]`.
    /// - `max_write_amplification` is clamped to `[1.0, 1000.0]`.
    #[must_use]
    pub fn validated(mut self) -> Self {
        self.count_trigger_threshold = self.count_trigger_threshold.clamp(2, 1000);
        self.size_tier_threshold = self.size_tier_threshold.clamp(2, 1000);
        self.max_write_amplification = self.max_write_amplification.clamp(1.0, 1000.0);
        self
    }
}

// ---------------------------------------------------------------------------
// Write-amplification tracker
// ---------------------------------------------------------------------------

/// Tracks cumulative bytes rewritten per compaction cycle for
/// write-amplification budgeting.
///
/// Thread-safe via atomics; designed to be shared across concurrent
/// compaction tasks.
#[derive(Debug)]
pub struct WriteAmpTracker {
    /// Total input bytes across all compaction tasks in this cycle.
    total_input_bytes: AtomicU64,
    /// Total bytes rewritten (output) across all tasks.
    total_output_bytes: AtomicU64,
}

impl Default for WriteAmpTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl WriteAmpTracker {
    /// Create a fresh tracker for a new compaction cycle.
    #[must_use]
    pub fn new() -> Self {
        Self {
            total_input_bytes: AtomicU64::new(0),
            total_output_bytes: AtomicU64::new(0),
        }
    }

    /// Record bytes processed by a compaction task.
    pub fn record(&self, input_bytes: u64, output_bytes: u64) {
        self.total_input_bytes
            .fetch_add(input_bytes, Ordering::Relaxed);
        self.total_output_bytes
            .fetch_add(output_bytes, Ordering::Relaxed);
    }

    /// Current write amplification ratio (output / input).
    ///
    /// Returns 0.0 if no input has been recorded.
    #[must_use]
    pub fn write_amplification(&self) -> f64 {
        let input = self.total_input_bytes.load(Ordering::Relaxed);
        let output = self.total_output_bytes.load(Ordering::Relaxed);
        if input == 0 {
            return 0.0;
        }
        output as f64 / input as f64
    }

    /// Returns `true` if the budget is exhausted.
    #[must_use]
    pub fn budget_exhausted(&self, max_ratio: f64) -> bool {
        self.write_amplification() > max_ratio
    }

    /// Total input bytes recorded.
    #[must_use]
    pub fn input_bytes(&self) -> u64 {
        self.total_input_bytes.load(Ordering::Relaxed)
    }

    /// Total output bytes recorded.
    #[must_use]
    pub fn output_bytes(&self) -> u64 {
        self.total_output_bytes.load(Ordering::Relaxed)
    }

    /// Reset the tracker for a new cycle.
    pub fn reset(&self) {
        self.total_input_bytes.store(0, Ordering::Relaxed);
        self.total_output_bytes.store(0, Ordering::Relaxed);
    }
}

/// Per-row allowance on top of one fixed-width slot per column.
///
/// Sized so the estimate over-bounds what a task really holds. Measured against
/// profile A's 180 B/row breakdown (design 2026-12-05 section 6): the per-row
/// side index a task keeps - hashes 8 + timestamps 8 + canonicals 24 struct +
/// ~40 heap string + canonical_ids 4 = 84 B - is never captured by
/// columns x 8, so this constant has to carry it as well as the batch copies.
///
/// The direction matters more than the precision. Under-estimating turns the cap
/// into a gate that admits a task far bigger than the operator asked for;
/// over-estimating only splits earlier, which costs a little write amplification
/// and can never hand the executor a task it will refuse.
const ROW_STRING_ALLOWANCE: u64 = 156;

/// A compaction task describing which segments to merge.
#[derive(Debug, Clone)]
pub struct CompactionTask {
    /// The shard being compacted.
    pub shard_id: ShardId,
    /// Input segments to merge.
    pub input_segments: Vec<SegmentCatalogEntry>,
    /// Target compaction level for the output.
    pub target_level: CompactionLevel,
    /// Source compaction level of the inputs.
    pub source_level: CompactionLevel,
    /// The `segments/` directory the inputs and the output live under.
    ///
    /// Carried on the task because every path in `input_segments` is
    /// relative to it — see [`SegmentFile`].
    pub segments_dir: PathBuf,
    /// Where the compacted segment goes, relative to `segments_dir`.
    pub output: SegmentFile,
}

impl CompactionTask {
    /// Total input bytes for this task.
    #[must_use]
    pub fn total_input_bytes(&self) -> u64 {
        self.input_segments.iter().map(|s| s.byte_size).sum()
    }

    /// Rough **peak heap footprint** of this task's input, in bytes.
    ///
    /// Not the decoded Arrow size: profile A decodes to 24 B/row (four columns
    /// of i64/dict/f64) yet a pass spikes gigabytes, because a task also holds
    /// a per-row side index — `hashes`, `timestamps` and one heap `String` per
    /// row in `canonicals`. That side index, not the batch, is the peak.
    /// So this is deliberately a footprint estimate, not a decode estimate.
    ///
    /// It runs ~5x over the executor's own `get_array_memory_size()` measure on
    /// profile A, which is the safe direction: the picker splits finer than the
    /// executor must, so a chunk the picker emits can never be refused as
    /// `InputTooLarge`. Making the two numbers agree exactly would remove that
    /// margin and let a misestimate turn into a compaction that never runs.
    #[must_use]
    pub fn estimated_task_footprint_bytes(&self) -> u64 {
        self.input_segments.iter().map(footprint_bytes_of).sum()
    }

    /// Whether the splitter had room to make this task smaller.
    ///
    /// Mirrors the planner's floor: below four inputs it emits the run whole,
    /// because two inputs is the smallest merge that *reduces* a group's count
    /// and a trailing singleton gets folded back into the previous chunk. So a
    /// group of two or three sealed-shard segments that exceeds
    /// `max_input_bytes` is the smallest legal unit there is — nobody will ever
    /// hand the executor a smaller one.
    ///
    /// The executor asks this before refusing a task over the cap.
    #[must_use]
    pub fn is_splittable(&self) -> bool {
        self.input_segments.len() >= SPLIT_MIN_GROUP
    }

    /// The output's absolute path.
    #[must_use]
    pub fn output_path(&self) -> PathBuf {
        self.output.resolve(&self.segments_dir)
    }
}

/// What one [`CompactionPicker`] call produced, and what it had to leave alone.
#[derive(Debug, Default)]
pub struct PickOutcome {
    /// Tasks the planner could emit.
    pub tasks: Vec<CompactionTask>,
    /// Adjacent pairs whose merge would exceed `max_input_bytes`.
    ///
    /// Terminal pairs are not failures: no task is emitted for them, so the
    /// executor never reads and refuses them on every pass.
    pub unmergeable_pairs: usize,
}

/// Hybrid compaction picker combining TWCS and size-tiered strategies.
///
/// The picker operates in two passes:
///
/// 1. **TWCS pass** — groups segments by `(shard_id, measurement)` and
///    triggers compaction when the count exceeds `count_trigger_threshold`.
///
/// 2. **Size-tiered pass** — within each `(shard_id, measurement)` group,
///    classifies segments by [`SizeTier`] and triggers merges when a
///    tier's count exceeds `size_tier_threshold`.
///
/// The [`CompactionPolicy`] selects which passes run:
/// - `Twcs` → TWCS pass only
/// - `SizeTiered` → size-tiered pass only
/// - `Hybrid` → both passes, TWCS first (deduplicates tasks)
#[derive(Debug, Clone, Default)]
pub struct CompactionPicker {
    /// Active compaction policy.
    policy: CompactionPolicy,
    /// Maximum input bytes in one compaction task; 0 = unlimited.
    max_input_bytes: u64,
}

impl CompactionPicker {
    /// Create a picker with the given count-based trigger threshold.
    ///
    /// Uses the default policy with `Hybrid` strategy.
    #[must_use]
    pub fn new(trigger_threshold: usize) -> Self {
        Self {
            policy: CompactionPolicy {
                count_trigger_threshold: trigger_threshold,
                size_tier_threshold: trigger_threshold,
                ..CompactionPolicy::default()
            },
            max_input_bytes: 0,
        }
    }

    /// Create a picker from an explicit [`CompactionPolicy`].
    #[must_use]
    pub fn with_policy(policy: CompactionPolicy) -> Self {
        Self {
            policy,
            max_input_bytes: 0,
        }
    }

    /// Cap the bytes one compaction task may read (0 = unlimited).
    #[must_use]
    pub fn with_max_input_bytes(mut self, max_input_bytes: u64) -> Self {
        self.max_input_bytes = max_input_bytes;
        self
    }

    /// Returns the active compaction policy.
    #[must_use]
    pub fn policy(&self) -> &CompactionPolicy {
        &self.policy
    }

    /// Returns the count-based trigger threshold.
    #[must_use]
    pub fn trigger_threshold(&self) -> usize {
        self.policy.count_trigger_threshold
    }

    /// Scan a set of segments and produce compaction tasks.
    ///
    /// Uses the configured policy to run TWCS, size-tiered, or hybrid
    /// compaction. Groups segments by `(shard_id, measurement)`.
    ///
    /// Segments in `Compacting` or `SoftDeleted` state should be filtered
    /// out before calling this method.
    #[must_use]
    pub fn pick(
        &self,
        segments: &[SegmentCatalogEntry],
        output_dir: &std::path::Path,
    ) -> Vec<CompactionTask> {
        self.pick_from_level(segments, output_dir, CompactionLevel::L0, None, false)
            .tasks
    }

    /// Pick with the current active shard known, so sealed shards use the
    /// lower count trigger.
    #[must_use]
    pub fn pick_with_active_shard(
        &self,
        segments: &[SegmentCatalogEntry],
        output_dir: &std::path::Path,
        active_shard: Option<ShardId>,
    ) -> Vec<CompactionTask> {
        self.pick_from_level(
            segments,
            output_dir,
            CompactionLevel::L0,
            active_shard,
            true,
        )
        .tasks
    }

    /// Plan with the current active shard known, returning both the tasks and
    /// the number of adjacent pairs that are terminal under `max_input_bytes`.
    ///
    /// This is the statistics-bearing entry point; [`pick_with_active_shard`]
    /// is the task-only wrapper used by older callers.
    #[must_use]
    pub fn plan_with_active_shard(
        &self,
        segments: &[SegmentCatalogEntry],
        output_dir: &std::path::Path,
        active_shard: Option<ShardId>,
    ) -> PickOutcome {
        self.pick_from_level(
            segments,
            output_dir,
            CompactionLevel::L0,
            active_shard,
            true,
        )
    }

    /// Scan segments at a specific compaction level and produce tasks.
    ///
    /// Enables multi-level compaction (L0→L1, L1→L2).
    #[must_use]
    pub fn pick_level(
        &self,
        segments: &[SegmentCatalogEntry],
        output_dir: &std::path::Path,
        source_level: CompactionLevel,
    ) -> Vec<CompactionTask> {
        self.pick_from_level(segments, output_dir, source_level, None, false)
            .tasks
    }

    fn pick_from_level(
        &self,
        segments: &[SegmentCatalogEntry],
        output_dir: &std::path::Path,
        source_level: CompactionLevel,
        active_shard: Option<ShardId>,
        apply_sealed_threshold: bool,
    ) -> PickOutcome {
        let target_level = source_level.next();

        // Group by (shard_id, measurement)
        let mut groups: BTreeMap<(ShardId, &str), Vec<&SegmentCatalogEntry>> = BTreeMap::new();
        for seg in segments {
            groups
                .entry((seg.shard_id, seg.measurement.as_str()))
                .or_default()
                .push(seg);
        }

        let mut outcome = PickOutcome::default();

        match self.policy.strategy {
            CompactionStrategy::Twcs => {
                self.pick_twcs(
                    &groups,
                    output_dir,
                    source_level,
                    target_level,
                    active_shard,
                    apply_sealed_threshold,
                    &mut outcome,
                );
            }
            CompactionStrategy::SizeTiered => {
                self.pick_size_tiered(
                    &groups,
                    output_dir,
                    source_level,
                    target_level,
                    &mut outcome,
                );
            }
            CompactionStrategy::Hybrid => {
                // TWCS first (count-based), then size-tiered for remaining groups
                let twcs_shards = self.pick_twcs(
                    &groups,
                    output_dir,
                    source_level,
                    target_level,
                    active_shard,
                    apply_sealed_threshold,
                    &mut outcome,
                );
                // Size-tiered pass on groups NOT already selected by TWCS
                let remaining: BTreeMap<(ShardId, &str), Vec<&SegmentCatalogEntry>> = groups
                    .into_iter()
                    .filter(|(key, _)| !twcs_shards.contains(key))
                    .collect();
                self.pick_size_tiered(
                    &remaining,
                    output_dir,
                    source_level,
                    target_level,
                    &mut outcome,
                );
            }
        }

        outcome
    }

    /// TWCS pass: trigger when count ≥ threshold.
    ///
    /// Returns the set of `(shard_id, measurement)` keys that produced tasks.
    fn pick_twcs<'a>(
        &self,
        groups: &BTreeMap<(ShardId, &'a str), Vec<&SegmentCatalogEntry>>,
        output_dir: &std::path::Path,
        source_level: CompactionLevel,
        target_level: CompactionLevel,
        active_shard: Option<ShardId>,
        apply_sealed_threshold: bool,
        outcome: &mut PickOutcome,
    ) -> std::collections::BTreeSet<(ShardId, &'a str)> {
        let mut selected = std::collections::BTreeSet::new();

        for ((shard_id, measurement), group) in groups {
            let threshold = match (apply_sealed_threshold, active_shard) {
                (true, Some(active)) if active != *shard_id => 2,
                _ => self.policy.count_trigger_threshold,
            };
            if group.len() >= threshold {
                let mut sorted = group.clone();
                sorted.sort_by_key(|segment| segment.segment_id);
                let (chunks, unmergeable) = plan_group_tasks(&sorted, self.max_input_bytes, 2);
                outcome.unmergeable_pairs = outcome.unmergeable_pairs.saturating_add(unmergeable);
                for chunk in chunks {
                    let output = Self::output_file(*shard_id, measurement, &chunk);
                    outcome.tasks.push(CompactionTask {
                        shard_id: *shard_id,
                        input_segments: chunk.into_iter().cloned().collect(),
                        source_level,
                        target_level,
                        segments_dir: output_dir.to_path_buf(),
                        output,
                    });
                }
                // Mark the group even when every pair is terminal: letting the
                // size-tiered pass re-examine it would count the same terminal
                // pair twice in hybrid mode.
                selected.insert((*shard_id, *measurement));
            }
        }

        selected
    }

    /// Size-tiered pass: classify by [`SizeTier`], trigger when tier count ≥ threshold.
    fn pick_size_tiered(
        &self,
        groups: &BTreeMap<(ShardId, &str), Vec<&SegmentCatalogEntry>>,
        output_dir: &std::path::Path,
        source_level: CompactionLevel,
        target_level: CompactionLevel,
        outcome: &mut PickOutcome,
    ) {
        for ((shard_id, measurement), group) in groups {
            // Sub-group by size tier
            let mut tiers: BTreeMap<SizeTier, Vec<&SegmentCatalogEntry>> = BTreeMap::new();
            for seg in group {
                let tier = SizeTier::classify(seg.byte_size);
                tiers.entry(tier).or_default().push(seg);
            }

            // Qualifying tiers, then emitted in ascending **input segment id**
            // order rather than in tier order. Registration order is what the
            // read path resolves last-write-wins on (a task's output takes the
            // next ids, and `sort_merge_dedup` lets the higher index win), so
            // when one group yields several tasks the older inputs have to be
            // merged first — merging `Small` (older, already-compacted) before
            // `Tiny` (newer flushes) would register the stale rows last and
            // make them win reads.
            let mut qualifying: Vec<Vec<&SegmentCatalogEntry>> = tiers
                .values()
                .filter(|t| t.len() >= self.policy.size_tier_threshold)
                .cloned()
                .collect();
            qualifying.sort_by_key(|t| {
                t.iter()
                    .map(|s| s.segment_id)
                    .min()
                    .unwrap_or(chronix_core::SegmentId(0))
            });
            for tier_segments in qualifying {
                // The same decoded-byte cap TWCS applies. A tier is a size
                // class, not a promise that the whole class fits one task:
                // four row-heavy Tiny segments can exceed `max_input_bytes`,
                // and emitting them whole only produces a task the executor
                // refuses with `InputTooLarge`.
                let mut sorted = tier_segments;
                sorted.sort_by_key(|segment| segment.segment_id);
                let (chunks, unmergeable) = plan_group_tasks(
                    &sorted,
                    self.max_input_bytes,
                    self.policy.size_tier_threshold,
                );
                outcome.unmergeable_pairs = outcome.unmergeable_pairs.saturating_add(unmergeable);
                for chunk in chunks {
                    let output = Self::output_file(*shard_id, measurement, &chunk);
                    outcome.tasks.push(CompactionTask {
                        shard_id: *shard_id,
                        input_segments: chunk.into_iter().cloned().collect(),
                        source_level,
                        target_level,
                        segments_dir: output_dir.to_path_buf(),
                        output,
                    });
                }
            }
        }
    }

    /// Build the output file for a compaction task, relative to the
    /// segments directory.
    ///
    /// The name cannot fail validation — it is built here from a measurement
    /// name, which is already rejected at ingest if it carries a separator —
    /// but a measurement is user input, so the fallible constructor is the
    /// one to call and the shard directory alone is the fallback.
    fn output_file(
        shard_id: ShardId,
        measurement: &str,
        segments: &[&SegmentCatalogEntry],
    ) -> SegmentFile {
        let max_id = segments.iter().map(|s| s.segment_id.0).max().unwrap_or(0);
        let name = format!("{measurement}_compacted_{max_id}.csx");
        SegmentFile::new(shard_id, &name).unwrap_or_else(|_| {
            SegmentFile::new(shard_id, &format!("compacted_{max_id}.csx"))
                .expect("a name built from digits is always a valid segment file")
        })
    }

    /// Check if write backpressure should be applied.
    ///
    /// Returns a throttle factor: 0 = no throttle, >0 = delay in
    /// milliseconds per write. Escalates linearly as L0 count grows
    /// beyond `4 × trigger_threshold`.
    #[must_use]
    pub fn backpressure_delay_ms(&self, l0_count: usize) -> u64 {
        let heavy_threshold = self.policy.count_trigger_threshold * 4;
        if l0_count <= heavy_threshold {
            return 0;
        }
        let excess = l0_count - heavy_threshold;
        // Linear: 10ms per excess segment, max 500ms.
        (excess as u64 * 10).min(500)
    }
}

/// Largest size ratio between the members of one merge. A segment is never
/// rewritten to absorb a neighbour less than a quarter of its own size.
const SIZE_RUN_RATIO: u64 = 4;

/// Upper bound of the Arrow bytes a segment decodes to: one 64-bit slot per
/// column per row.
///
/// Profile A measures 24 B/row against this 32 B/row, so the planner
/// under-promises; a schema with wide string columns can overshoot, and the
/// refusal memo in `db/lifecycle.rs` is what catches that.
fn decoded_bytes_of(segment: &SegmentCatalogEntry) -> u64 {
    segment
        .row_count
        .saturating_mul(u64::from(segment.column_count.max(1)) * 8)
}

/// Split an id-ordered list into runs of similar decoded size, or runs whose
/// next segment overlaps the run's time range.
///
/// Time overlap overrides the size ratio: a small segment stranded inside a
/// larger segment's range can never merge under the size rule alone, so it
/// would stay as an overlapping read amplifier forever. New flushes that fall
/// after the large segment's range are still kept apart, which is what stops
/// the old "rewrite the big segment for every flush" behaviour.
fn merge_runs<'a>(sorted: &[&'a SegmentCatalogEntry]) -> Vec<Vec<&'a SegmentCatalogEntry>> {
    let mut runs: Vec<Vec<&SegmentCatalogEntry>> = Vec::new();
    let (mut low, mut high) = (0_u64, 0_u64);
    let (mut min_ts, mut max_ts) = (0_i64, 0_i64);
    for &segment in sorted {
        let bytes = decoded_bytes_of(segment);
        if let Some(run) = runs.last_mut() {
            let overlaps = segment.min_timestamp <= max_ts && min_ts <= segment.max_timestamp;
            let similar = bytes <= low.saturating_mul(SIZE_RUN_RATIO)
                && high <= bytes.saturating_mul(SIZE_RUN_RATIO);
            if overlaps || similar {
                run.push(segment);
                low = low.min(bytes);
                high = high.max(bytes);
                min_ts = min_ts.min(segment.min_timestamp);
                max_ts = max_ts.max(segment.max_timestamp);
                continue;
            }
        }
        runs.push(vec![segment]);
        low = bytes;
        high = bytes;
        min_ts = segment.min_timestamp;
        max_ts = segment.max_timestamp;
    }
    runs
}

/// Plan the merges for one id-ordered candidate list.
///
/// `max_input_bytes` is the executor's hard cap (`0` = unlimited); the planner
/// fills chunks to half of it. Returns the tasks and the number of adjacent
/// pairs that can never be merged because they exceed the cap.
fn plan_group_tasks<'a>(
    sorted: &[&'a SegmentCatalogEntry],
    max_input_bytes: u64,
    min_run_len: usize,
) -> (Vec<Vec<&'a SegmentCatalogEntry>>, usize) {
    let target = max_input_bytes / 2;
    let mut tasks = Vec::new();
    let mut unmergeable_pairs = 0;
    for run in merge_runs(sorted) {
        if run.len() < min_run_len.max(2) {
            continue;
        }
        let run_start = tasks.len();
        let mut chunk: Vec<&SegmentCatalogEntry> = Vec::new();
        let mut bytes = 0_u64;
        let (mut chunk_min_ts, mut chunk_max_ts) = (0_i64, 0_i64);
        for segment in run {
            let next = decoded_bytes_of(segment);
            let combined = bytes.saturating_add(next);
            let over_target = max_input_bytes != 0 && combined > target;
            let over_cap = max_input_bytes != 0 && combined > max_input_bytes;
            let overlaps_chunk = !chunk.is_empty()
                && chunk_min_ts <= segment.max_timestamp
                && segment.min_timestamp <= chunk_max_ts;
            // Keep time-overlapping inputs together while the hard cap allows
            // it: splitting them into two outputs would leave the very overlap
            // this run was formed to remove.
            let fold_overlap = overlaps_chunk && max_input_bytes != 0 && !over_cap;
            let mut started_new_chunk = false;
            if !chunk.is_empty() && over_target && !fold_overlap && (chunk.len() > 1 || over_cap) {
                if chunk.len() == 1 {
                    // This input cannot pair with anything to its right inside
                    // the cap: it stays, and the pair is reported as terminal.
                    unmergeable_pairs += 1;
                    chunk.clear();
                } else {
                    tasks.push(std::mem::take(&mut chunk));
                }
                started_new_chunk = true;
            }
            chunk.push(segment);
            if chunk.len() == 1 {
                chunk_min_ts = segment.min_timestamp;
                chunk_max_ts = segment.max_timestamp;
            } else {
                chunk_min_ts = chunk_min_ts.min(segment.min_timestamp);
                chunk_max_ts = chunk_max_ts.max(segment.max_timestamp);
            }
            bytes = if started_new_chunk { next } else { combined };
        }
        if chunk.len() >= 2 {
            tasks.push(chunk);
        } else if chunk.len() == 1 && tasks.len() > run_start {
            // A trailing singleton is folded back into the previous chunk of
            // the same run while that stays inside the hard cap.
            if let Some(last) = tasks.last_mut() {
                let folded: u64 = last
                    .iter()
                    .map(|segment| decoded_bytes_of(segment))
                    .sum::<u64>()
                    + bytes;
                if max_input_bytes == 0 || folded <= max_input_bytes {
                    last.push(chunk.pop().expect("len checked above"));
                }
            }
        }
    }
    (tasks, unmergeable_pairs)
}

/// The smallest input list [`CompactionTask::is_splittable`] will call
/// splittable.
///
/// Two inputs is the minimum merge that reduces a group's segment count, but
/// below four inputs the planner has no room left to cut: it either emits the
/// whole run or leaves a terminal pair alone. Kept as a named constant because
/// the executor uses it to decide whether refusing a task can ever help; a
/// second literal drifting here would silently re-introduce the stall.
const SPLIT_MIN_GROUP: usize = 4;

/// Decoded footprint of one catalog entry. See [`CompactionTask::estimated_task_footprint_bytes`].
fn footprint_bytes_of(segment: &SegmentCatalogEntry) -> u64 {
    let columns = u64::from(segment.column_count).max(1);
    segment.row_count.saturating_mul(
        columns
            .saturating_mul(8)
            .saturating_add(ROW_STRING_ALLOWANCE),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use chronix_core::SegmentId;
    use std::path::PathBuf;

    fn test_entry(id: u64, shard: i64, measurement: &str) -> SegmentCatalogEntry {
        test_entry_sized(id, shard, measurement, 4096)
    }

    fn test_entry_sized(id: u64, shard: i64, measurement: &str, size: u64) -> SegmentCatalogEntry {
        SegmentCatalogEntry {
            segment_id: SegmentId(id),
            shard_id: ShardId(shard),
            measurement: measurement.to_string(),
            file: SegmentFile::new(ShardId(shard), &format!("seg_{id}.csx")).unwrap(),
            min_timestamp: id as i64 * 1000,
            max_timestamp: id as i64 * 1000 + 999,
            row_count: 1000,
            series_count: 10,
            byte_size: size,
            row_group_count: 1,
            column_count: 5,
            column_stats: Vec::new(),
            state: SegmentState::default(),
        }
    }

    // ── TWCS tests (backward compat) ────────────────────────────────

    #[test]
    fn picker_no_compaction_below_threshold() {
        let picker = CompactionPicker::new(4);
        let segments = vec![
            test_entry(1, 0, "cpu"),
            test_entry(2, 0, "cpu"),
            test_entry(3, 0, "cpu"),
        ];
        let tasks = picker.pick(&segments, std::path::Path::new("/out"));
        assert!(tasks.is_empty());
    }

    #[test]
    fn picker_triggers_at_threshold() {
        let picker = CompactionPicker::new(4);
        let segments = vec![
            test_entry(1, 0, "cpu"),
            test_entry(2, 0, "cpu"),
            test_entry(3, 0, "cpu"),
            test_entry(4, 0, "cpu"),
        ];
        let tasks = picker.pick(&segments, std::path::Path::new("/out"));
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].input_segments.len(), 4);
        assert_eq!(tasks[0].shard_id, ShardId(0));
        assert_eq!(tasks[0].target_level, CompactionLevel::L1);
    }

    #[test]
    fn a_cap_below_every_pair_emits_nothing_and_reports_it() {
        // Every adjacent pair is over the cap, so the planner must leave the
        // group alone instead of emitting a task the executor will refuse on
        // every pass.
        let picker = CompactionPicker::new(4).with_max_input_bytes(250);
        let segments = (1..=5)
            .map(|id| test_entry_sized(id, 0, "cpu", 100))
            .collect::<Vec<_>>();
        let outcome = plan(&picker, &segments);
        assert!(outcome.tasks.is_empty());
        assert_eq!(outcome.unmergeable_pairs, 4);
    }

    /// The cap has to be measured the **same way** the executor measures it.
    ///
    /// `max_input_bytes` reaches two places: the picker splits a group with it,
    /// and the executor rejects a task with it (`CompactionError::InputTooLarge`)
    /// after decoding. If the picker budgets compressed catalog bytes while the
    /// executor counts decoded Arrow bytes, lowering the cap stops producing
    /// "more, smaller tasks" and starts producing tasks that can never run —
    /// the segment count then stops converging instead of converging slower.
    ///
    /// The two groups below are identical in *compressed* bytes and differ only
    /// in row count, so only a decoded-byte budget can tell them apart.
    #[test]
    fn a_decoded_cap_splits_the_row_heavy_group_that_a_compressed_cap_would_leave_whole() {
        let cap = 2_000_000_u64;
        let seg = |id: u64, rows: u64| {
            let mut e = test_entry_sized(id, 0, "cpu", 500); // identical compressed size
            e.row_count = rows;
            e
        };
        // 4 × 1_000 rows → 544 KB decoded: fits under a 2 MB decoded budget, one task.
        let light = (1..=4).map(|id| seg(id, 1_000)).collect::<Vec<_>>();
        // 4 × 10_000 rows → 5.44 MB decoded: must split despite the same 2 MB cap.
        let heavy = (1..=4).map(|id| seg(id, 10_000)).collect::<Vec<_>>();

        let picker = CompactionPicker::new(2).with_max_input_bytes(cap);
        let light_tasks = picker.pick(&light, std::path::Path::new("/out"));
        let heavy_tasks = picker.pick(&heavy, std::path::Path::new("/out"));
        assert!(
            heavy_tasks.len() > light_tasks.len(),
            "equal compressed bytes must not mean equal chunking: \
             light={} heavy={}",
            light_tasks.len(),
            heavy_tasks.len(),
        );
        for tasks in [&light_tasks, &heavy_tasks] {
            let covered: usize = tasks.iter().map(|t| t.input_segments.len()).sum();
            assert_eq!(covered, 4, "splitting must never drop input");
            assert!(
                tasks.iter().all(|t| t.input_segments.len() >= 2),
                "a one-segment task rewrites bytes without converging",
            );
        }
    }

    /// The invariants that hold whatever the cap says: no task over the cap,
    /// no task of one segment, and a cap below every pair reports the terminal
    /// pairs instead of emitting work that can never run.
    #[test]
    fn no_task_ever_exceeds_the_cap_or_has_one_input() {
        for cap in [1_u64, 200_000, 272_000, 300_000, 1_000_000, 10_000_000] {
            for count in [2_usize, 3, 4, 6, 9] {
                let picker = CompactionPicker::new(2).with_max_input_bytes(cap);
                let segments = (1..=count as u64)
                    .map(|id| test_entry_sized(id, 0, "cpu", 100))
                    .collect::<Vec<_>>();
                let outcome = plan(&picker, &segments);
                let covered: usize = outcome
                    .tasks
                    .iter()
                    .map(|task| task.input_segments.len())
                    .sum();
                for task in &outcome.tasks {
                    assert!(
                        task.input_segments.len() >= 2,
                        "cap={cap} count={count}: a one-input task is a no-op"
                    );
                    assert!(
                        decoded_sum(task) <= cap,
                        "cap={cap} count={count}: {} bytes exceeds the cap",
                        decoded_sum(task)
                    );
                }
                if cap >= 80_000 {
                    assert!(
                        !outcome.tasks.is_empty(),
                        "cap={cap} count={count}: a triggered group must produce work"
                    );
                    assert!(
                        covered >= count - 1,
                        "cap={cap} count={count}: covered {covered} segments"
                    );
                    assert!(
                        covered <= count,
                        "cap={cap} count={count}: covered {covered} > {count}"
                    );
                } else {
                    assert!(
                        outcome.tasks.is_empty(),
                        "cap={cap} count={count}: no pair fits"
                    );
                    assert_eq!(
                        outcome.unmergeable_pairs,
                        count - 1,
                        "cap={cap} count={count}"
                    );
                }
            }
        }
    }

    // ── Size-run planner (S+C+A) tests ──────────────────────────────

    const DECODED_BYTES_PER_ROW: u64 = 5 * 8;

    fn rows_for_mib(mib: u64) -> u64 {
        mib * 1_048_576 / DECODED_BYTES_PER_ROW
    }

    fn sized_rows(id: u64, rows: u64) -> SegmentCatalogEntry {
        let mut entry = test_entry_sized(id, 0, "cpu", 500);
        entry.row_count = rows;
        entry
    }

    fn sized_rows_at(id: u64, rows: u64, min_ts: i64, max_ts: i64) -> SegmentCatalogEntry {
        let mut entry = sized_rows(id, rows);
        entry.min_timestamp = min_ts;
        entry.max_timestamp = max_ts;
        entry
    }

    fn plan(picker: &CompactionPicker, segments: &[SegmentCatalogEntry]) -> PickOutcome {
        picker.plan_with_active_shard(segments, std::path::Path::new("/out"), None)
    }

    fn task_ids(outcome: &PickOutcome) -> Vec<Vec<u64>> {
        outcome
            .tasks
            .iter()
            .map(|task| {
                task.input_segments
                    .iter()
                    .map(|segment| segment.segment_id.0)
                    .collect()
            })
            .collect()
    }

    fn decoded_sum(task: &CompactionTask) -> u64 {
        task.input_segments.iter().map(decoded_bytes_of).sum()
    }

    fn size_tiered_picker(threshold: usize, cap: u64) -> CompactionPicker {
        CompactionPicker::with_policy(CompactionPolicy {
            strategy: CompactionStrategy::SizeTiered,
            size_tier_threshold: threshold,
            ..CompactionPolicy::default()
        })
        .with_max_input_bytes(cap)
    }

    #[test]
    fn a_big_segment_never_merges_with_small_neighbours() {
        let picker = size_tiered_picker(2, 256 * 1024 * 1024);
        let segments = vec![
            sized_rows(1, rows_for_mib(150)),
            sized_rows(2, rows_for_mib(1) / 2),
            sized_rows(3, rows_for_mib(1) / 2),
        ];

        let outcome = plan(&picker, &segments);
        assert_eq!(task_ids(&outcome), vec![vec![2, 3]]);
        assert_eq!(outcome.unmergeable_pairs, 0);
    }

    #[test]
    fn a_small_segment_inside_a_big_segment_time_range_is_folded() {
        let picker = size_tiered_picker(2, 256 * 1024 * 1024);
        let segments = vec![
            sized_rows_at(1, rows_for_mib(150), 0, 10_000),
            sized_rows_at(2, rows_for_mib(1) / 2, 100, 200),
        ];

        let outcome = plan(&picker, &segments);
        assert_eq!(
            task_ids(&outcome),
            vec![vec![1, 2]],
            "time overlap must override the size ratio"
        );
    }

    #[test]
    fn a_new_small_flush_after_the_big_range_is_not_folded() {
        let picker = size_tiered_picker(2, 256 * 1024 * 1024);
        let segments = vec![
            sized_rows_at(1, rows_for_mib(150), 0, 10_000),
            sized_rows_at(2, rows_for_mib(1) / 2, 20_000, 20_100),
            sized_rows_at(3, rows_for_mib(1) / 2, 30_000, 30_100),
        ];

        let outcome = plan(&picker, &segments);
        assert_eq!(
            task_ids(&outcome),
            vec![vec![2, 3]],
            "a disjoint new flush must not rewrite the big segment"
        );
    }

    #[test]
    fn overlapping_chunks_are_not_split_while_under_the_hard_cap() {
        let picker = size_tiered_picker(2, 160_000);
        let segments = vec![
            sized_rows_at(1, 1_000, 0, 100),
            sized_rows_at(2, 1_000, 50, 150),
            sized_rows_at(3, 1_000, 100, 200),
            sized_rows_at(4, 1_000, 150, 250),
        ];

        let outcome = plan(&picker, &segments);
        assert_eq!(
            task_ids(&outcome),
            vec![vec![1, 2, 3, 4]],
            "a time-overlapping run must not split into two overlapping outputs"
        );
        assert_eq!(decoded_sum(&outcome.tasks[0]), 160_000);
    }

    #[test]
    fn an_adjacent_pair_over_the_hard_cap_is_terminal_and_counted() {
        let picker = size_tiered_picker(2, 256 * 1024 * 1024);
        let three_big = [150_u64, 150, 150]
            .into_iter()
            .enumerate()
            .map(|(index, mib)| sized_rows(index as u64 + 1, rows_for_mib(mib)))
            .collect::<Vec<_>>();
        let outcome = plan(&picker, &three_big);
        assert!(outcome.tasks.is_empty(), "no legal pair exists");
        assert_eq!(outcome.unmergeable_pairs, 2);

        let mixed = vec![
            sized_rows(1, rows_for_mib(150)),
            sized_rows(2, rows_for_mib(150)),
            sized_rows(3, rows_for_mib(1) / 2),
            sized_rows(4, rows_for_mib(1) / 2),
        ];
        let outcome = plan(&picker, &mixed);
        assert_eq!(task_ids(&outcome), vec![vec![3, 4]]);
        assert_eq!(outcome.unmergeable_pairs, 1);
    }

    #[test]
    fn a_lone_input_may_take_one_partner_up_to_the_hard_cap() {
        let picker = size_tiered_picker(2, 100_000);
        let segments = [1_500_u64, 1_000, 1_000]
            .into_iter()
            .enumerate()
            .map(|(index, rows)| sized_rows(index as u64 + 1, rows))
            .collect::<Vec<_>>();

        let outcome = plan(&picker, &segments);
        assert_eq!(task_ids(&outcome), vec![vec![1, 2]]);
        assert_eq!(outcome.unmergeable_pairs, 0);
    }

    #[test]
    fn a_trailing_singleton_folds_back_inside_the_hard_cap() {
        let picker = size_tiered_picker(2, 100_000);
        let segments = [750_u64; 5]
            .into_iter()
            .enumerate()
            .map(|(index, rows)| sized_rows(index as u64 + 1, rows))
            .collect::<Vec<_>>();

        let outcome = plan(&picker, &segments);
        assert_eq!(task_ids(&outcome), vec![vec![1, 2], vec![3, 4, 5]]);
    }

    #[test]
    fn tasks_are_contiguous_in_id_order_and_within_the_run_ratio() {
        let picker = CompactionPicker::new(2);
        let segments = [1_u64, 1, 9, 1, 1]
            .into_iter()
            .enumerate()
            .map(|(index, mib)| sized_rows(index as u64 + 1, rows_for_mib(mib)))
            .collect::<Vec<_>>();

        let outcome = plan(&picker, &segments);
        assert_eq!(task_ids(&outcome), vec![vec![1, 2], vec![4, 5]]);
        for task in &outcome.tasks {
            let ids: Vec<u64> = task
                .input_segments
                .iter()
                .map(|segment| segment.segment_id.0)
                .collect();
            assert!(
                ids.windows(2).all(|pair| pair[0] < pair[1]),
                "inputs must be contiguous in id order: {ids:?}"
            );
            let decoded: Vec<u64> = task.input_segments.iter().map(decoded_bytes_of).collect();
            let low = decoded.iter().min().copied().unwrap_or(0);
            let high = decoded.iter().max().copied().unwrap_or(0);
            assert!(
                low > 0 && high <= low * SIZE_RUN_RATIO,
                "one task must stay inside the run ratio: {decoded:?}"
            );
        }
    }

    #[test]
    fn a_run_shorter_than_the_tier_threshold_stays() {
        let picker = size_tiered_picker(4, 0);
        let three = (1..=3).map(|id| sized_rows(id, 1_000)).collect::<Vec<_>>();
        assert!(plan(&picker, &three).tasks.is_empty());

        let four = (1..=4).map(|id| sized_rows(id, 1_000)).collect::<Vec<_>>();
        let outcome = plan(&picker, &four);
        assert_eq!(outcome.tasks.len(), 1);
        assert_eq!(outcome.tasks[0].input_segments.len(), 4);
    }

    #[test]
    fn twcs_merges_similar_runs_only() {
        let picker = CompactionPicker::new(4);
        let segments = vec![
            sized_rows(1, rows_for_mib(150)),
            sized_rows(2, rows_for_mib(1) / 2),
            sized_rows(3, rows_for_mib(1) / 2),
            sized_rows(4, rows_for_mib(1) / 2),
        ];

        let outcome = plan(&picker, &segments);
        assert_eq!(task_ids(&outcome), vec![vec![2, 3, 4]]);
    }

    #[test]
    fn the_ten_hour_shape_drains_without_a_task_over_the_cap() {
        let picker = CompactionPicker::new(2).with_max_input_bytes(256 * 1024 * 1024);
        let mut rows = vec![19_481_u64, 7_234_791, 458_907, 7_234_791];
        rows.extend([458_907_u64; 3]);
        rows.extend([19_481_u64; 84]);
        let segments = rows
            .into_iter()
            .enumerate()
            .map(|(index, row_count)| sized_rows(index as u64 + 1, row_count))
            .collect::<Vec<_>>();

        let outcome = plan(&picker, &segments);
        assert_eq!(outcome.tasks.len(), 2);
        for task in &outcome.tasks {
            let ids: Vec<u64> = task
                .input_segments
                .iter()
                .map(|segment| segment.segment_id.0)
                .collect();
            assert!(
                !ids.contains(&2) && !ids.contains(&4),
                "the oversized X segments must stay out: {ids:?}"
            );
            assert!(
                decoded_sum(task) <= 256 * 1024 * 1024,
                "task over the hard cap: {} bytes",
                decoded_sum(task)
            );
        }
    }

    /// One group can yield several tasks when its segments span size tiers, and
    /// they must be emitted in ascending **input segment id** order.
    ///
    /// Iterating the tiers in `SizeTier` order happens to put `Tiny` first, and
    /// in a growing shard the newest flushes are the tiny ones — so the stale,
    /// already-compacted segments would be merged last and registered last.
    /// The read path takes last-write-wins from registration order
    /// (`sort_merge_dedup`: higher batch index wins), so that inversion makes a
    /// query return the older value. Fixture: ids 1-2 are already merged
    /// (Small tier), ids 3-4 are the newest flushes (Tiny tier).
    #[test]
    fn size_tiered_emits_a_multi_tier_group_in_ascending_segment_id_order() {
        let policy = CompactionPolicy {
            strategy: CompactionStrategy::SizeTiered,
            size_tier_threshold: 2,
            ..CompactionPolicy::default()
        };
        let picker = CompactionPicker::with_policy(policy);
        let segments = vec![
            test_entry_sized(1, 0, "cpu", 2_000_000), // Small (older, compacted)
            test_entry_sized(2, 0, "cpu", 2_000_000), // Small
            test_entry_sized(3, 0, "cpu", 300_000),   // Tiny (newest flushes)
            test_entry_sized(4, 0, "cpu", 300_000),   // Tiny
        ];
        let tasks = picker.pick(&segments, std::path::Path::new("/out"));
        assert_eq!(tasks.len(), 2, "both tiers clear the threshold");
        let first: Vec<u64> = tasks[0]
            .input_segments
            .iter()
            .map(|s| s.segment_id.0)
            .collect();
        let second: Vec<u64> = tasks[1]
            .input_segments
            .iter()
            .map(|s| s.segment_id.0)
            .collect();
        assert_eq!(first, vec![1, 2], "the OLDER tier must merge first");
        assert_eq!(second, vec![3, 4], "the NEWER tier registers after it");
    }

    /// Size-tiered takes the same decoded-byte cap as TWCS. Emitting a whole
    /// tier as one task ignores it, and the executor then rejects that task
    /// with `InputTooLarge` — segment count stops converging instead of
    /// converging in smaller steps.
    #[test]
    fn size_tiered_splits_a_tier_that_exceeds_the_task_cap() {
        let policy = CompactionPolicy {
            strategy: CompactionStrategy::SizeTiered,
            size_tier_threshold: 2,
            ..CompactionPolicy::default()
        };
        let picker = CompactionPicker::with_policy(policy).with_max_input_bytes(2_000_000);
        let segments = (1..=4)
            .map(|id| {
                let mut entry = test_entry_sized(id, 0, "cpu", 500);
                entry.row_count = 10_000;
                entry
            })
            .collect::<Vec<_>>();

        let tasks = picker.pick(&segments, std::path::Path::new("/out"));
        let covered: usize = tasks.iter().map(|task| task.input_segments.len()).sum();
        assert_eq!(covered, 4, "splitting must cover every input");
        assert!(
            tasks.len() >= 2,
            "a tier over the decoded cap must split: {} task(s)",
            tasks.len()
        );
        assert!(
            tasks.iter().all(|task| task.input_segments.len() >= 2),
            "a one-segment task rewrites bytes without converging"
        );
    }

    #[test]
    fn picker_groups_by_shard_and_measurement() {
        let picker = CompactionPicker::new(2);
        let segments = vec![
            test_entry(1, 0, "cpu"),
            test_entry(2, 0, "cpu"),
            test_entry(3, 0, "mem"),
            test_entry(4, 1, "cpu"),
            test_entry(5, 1, "cpu"),
        ];
        let tasks = picker.pick(&segments, std::path::Path::new("/out"));
        // Two groups above threshold: (shard=0,cpu) and (shard=1,cpu)
        assert_eq!(tasks.len(), 2);
    }

    #[test]
    fn picker_never_crosses_shard_boundary() {
        let picker = CompactionPicker::new(3);
        let segments = vec![
            test_entry(1, 0, "cpu"),
            test_entry(2, 0, "cpu"),
            test_entry(3, 1, "cpu"),
            test_entry(4, 1, "cpu"),
        ];
        // Each shard only has 2 segments — below threshold of 3
        let tasks = picker.pick(&segments, std::path::Path::new("/out"));
        assert!(tasks.is_empty());
    }

    #[test]
    fn sealed_shards_use_two_segment_trigger_but_active_shards_do_not() {
        let picker = CompactionPicker::new(4);
        let segments = vec![
            test_entry(1, 0, "cpu"),
            test_entry(2, 0, "cpu"),
            test_entry(3, 1, "cpu"),
            test_entry(4, 1, "cpu"),
        ];
        let tasks = picker.pick_with_active_shard(
            &segments,
            std::path::Path::new("/out"),
            Some(ShardId(1)),
        );
        assert_eq!(tasks.len(), 1, "only the sealed shard should trigger");
        assert_eq!(tasks[0].shard_id, ShardId(0));

        let one_segment = vec![test_entry(5, 2, "cpu")];
        let tasks = picker.pick_with_active_shard(
            &one_segment,
            std::path::Path::new("/out"),
            Some(ShardId(1)),
        );
        assert!(
            tasks.is_empty(),
            "a one-segment sealed group is not merged by S3-4"
        );
    }

    #[test]
    fn unknown_active_shard_keeps_the_configured_threshold() {
        let picker = CompactionPicker::new(4);
        let segments = vec![
            test_entry(1, 0, "cpu"),
            test_entry(2, 0, "cpu"),
            test_entry(3, 1, "cpu"),
            test_entry(4, 1, "cpu"),
        ];
        let tasks = picker.pick_with_active_shard(&segments, std::path::Path::new("/out"), None);
        assert!(
            tasks.is_empty(),
            "without an active shard, sealed-shard threshold 2 must not be assumed"
        );
    }

    #[test]
    fn backpressure_none_below_heavy_threshold() {
        let picker = CompactionPicker::new(4);
        assert_eq!(picker.backpressure_delay_ms(0), 0);
        assert_eq!(picker.backpressure_delay_ms(15), 0);
        assert_eq!(picker.backpressure_delay_ms(16), 0);
    }

    #[test]
    fn backpressure_escalates_linearly() {
        let picker = CompactionPicker::new(4);
        // heavy_threshold = 16
        assert_eq!(picker.backpressure_delay_ms(17), 10);
        assert_eq!(picker.backpressure_delay_ms(18), 20);
        assert_eq!(picker.backpressure_delay_ms(26), 100);
    }

    #[test]
    fn backpressure_caps_at_500ms() {
        let picker = CompactionPicker::new(4);
        assert_eq!(picker.backpressure_delay_ms(100), 500);
    }

    #[test]
    fn compaction_level_next() {
        assert_eq!(CompactionLevel::L0.next(), CompactionLevel::L1);
        assert_eq!(CompactionLevel::L1.next(), CompactionLevel::L2);
        assert_eq!(CompactionLevel::L2.next(), CompactionLevel::L2);
    }

    #[test]
    fn segment_state_display() {
        assert_eq!(SegmentState::Active.to_string(), "Active");
        assert_eq!(SegmentState::Compacting.to_string(), "Compacting");
        assert_eq!(
            SegmentState::SoftDeleted { deleted_at_ms: 123 }.to_string(),
            "SoftDeleted(at=123)"
        );
    }

    // ── Size-tier tests ─────────────────────────────────────────────

    #[test]
    fn size_tier_classification() {
        assert_eq!(SizeTier::classify(0), SizeTier::Tiny);
        assert_eq!(SizeTier::classify(500_000), SizeTier::Tiny);
        assert_eq!(SizeTier::classify(1_048_575), SizeTier::Tiny);
        assert_eq!(SizeTier::classify(1_048_576), SizeTier::Small);
        assert_eq!(SizeTier::classify(5_000_000), SizeTier::Small);
        assert_eq!(SizeTier::classify(10_485_760), SizeTier::Medium);
        assert_eq!(SizeTier::classify(50_000_000), SizeTier::Medium);
        assert_eq!(SizeTier::classify(104_857_600), SizeTier::Large);
        assert_eq!(SizeTier::classify(1_000_000_000), SizeTier::Large);
    }

    #[test]
    fn size_tiered_picker_groups_by_tier() {
        let policy = CompactionPolicy {
            strategy: CompactionStrategy::SizeTiered,
            size_tier_threshold: 2,
            ..CompactionPolicy::default()
        };
        let picker = CompactionPicker::with_policy(policy);

        // 4 tiny segments + 1 small segment — should merge the 4 tiny ones
        let segments = vec![
            test_entry_sized(1, 0, "cpu", 100),       // Tiny
            test_entry_sized(2, 0, "cpu", 200),       // Tiny
            test_entry_sized(3, 0, "cpu", 5_000_000), // Small
        ];
        let tasks = picker.pick(&segments, std::path::Path::new("/out"));
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].input_segments.len(), 2); // Only tiny segments
    }

    #[test]
    fn size_tiered_never_crosses_shard_boundary() {
        let policy = CompactionPolicy {
            strategy: CompactionStrategy::SizeTiered,
            size_tier_threshold: 2,
            ..CompactionPolicy::default()
        };
        let picker = CompactionPicker::with_policy(policy);

        // 1 tiny in shard 0 + 1 tiny in shard 1 — should NOT merge
        let segments = vec![
            test_entry_sized(1, 0, "cpu", 100),
            test_entry_sized(2, 1, "cpu", 200),
        ];
        let tasks = picker.pick(&segments, std::path::Path::new("/out"));
        assert!(tasks.is_empty());
    }

    #[test]
    fn hybrid_deduplicates_twcs_and_size_tiered() {
        let policy = CompactionPolicy {
            strategy: CompactionStrategy::Hybrid,
            count_trigger_threshold: 3,
            size_tier_threshold: 3,
            ..CompactionPolicy::default()
        };
        let picker = CompactionPicker::with_policy(policy);

        // 3 tiny segments in one shard — TWCS picks them, size-tiered
        // should NOT duplicate the task
        let segments = vec![
            test_entry_sized(1, 0, "cpu", 100),
            test_entry_sized(2, 0, "cpu", 200),
            test_entry_sized(3, 0, "cpu", 300),
        ];
        let tasks = picker.pick(&segments, std::path::Path::new("/out"));
        assert_eq!(tasks.len(), 1); // NOT 2
    }

    #[test]
    fn hybrid_size_tiered_catches_remaining_groups() {
        let policy = CompactionPolicy {
            strategy: CompactionStrategy::Hybrid,
            count_trigger_threshold: 10, // high threshold — TWCS won't trigger
            size_tier_threshold: 3,
            ..CompactionPolicy::default()
        };
        let picker = CompactionPicker::with_policy(policy);

        // 4 tiny segments — below TWCS threshold (10) but above size-tier (3)
        let segments = vec![
            test_entry_sized(1, 0, "cpu", 100),
            test_entry_sized(2, 0, "cpu", 200),
            test_entry_sized(3, 0, "cpu", 300),
            test_entry_sized(4, 0, "cpu", 400),
        ];
        let tasks = picker.pick(&segments, std::path::Path::new("/out"));
        assert_eq!(tasks.len(), 1); // size-tiered catches them
    }

    #[test]
    fn twcs_only_strategy_ignores_size_tiers() {
        let policy = CompactionPolicy {
            strategy: CompactionStrategy::Twcs,
            count_trigger_threshold: 10,
            size_tier_threshold: 2,
            ..CompactionPolicy::default()
        };
        let picker = CompactionPicker::with_policy(policy);

        // 3 tiny segments — below TWCS threshold, above size-tier
        let segments = vec![
            test_entry_sized(1, 0, "cpu", 100),
            test_entry_sized(2, 0, "cpu", 200),
            test_entry_sized(3, 0, "cpu", 300),
        ];
        let tasks = picker.pick(&segments, std::path::Path::new("/out"));
        assert!(tasks.is_empty()); // TWCS-only: size-tier not used
    }

    // ── Write-amplification budget tests ────────────────────────────

    #[test]
    fn write_amp_tracker_initially_zero() {
        let tracker = WriteAmpTracker::new();
        assert_eq!(tracker.write_amplification(), 0.0);
        assert!(!tracker.budget_exhausted(10.0));
    }

    #[test]
    fn write_amp_tracker_records_correctly() {
        let tracker = WriteAmpTracker::new();
        tracker.record(1000, 1000); // 1:1 amp
        assert!((tracker.write_amplification() - 1.0).abs() < f64::EPSILON);

        tracker.record(1000, 2000); // cumulative: 2000 in, 3000 out
        assert!((tracker.write_amplification() - 1.5).abs() < f64::EPSILON);
    }

    #[test]
    fn write_amp_tracker_budget_exhausted() {
        let tracker = WriteAmpTracker::new();
        tracker.record(1000, 15_000); // 15× amplification
        assert!(tracker.budget_exhausted(10.0));
        assert!(!tracker.budget_exhausted(20.0));
    }

    #[test]
    fn write_amp_tracker_reset() {
        let tracker = WriteAmpTracker::new();
        tracker.record(1000, 5000);
        assert!(tracker.input_bytes() > 0);
        tracker.reset();
        assert_eq!(tracker.input_bytes(), 0);
        assert_eq!(tracker.output_bytes(), 0);
    }

    // ── Policy configuration tests ──────────────────────────────────

    #[test]
    fn default_policy_is_hybrid() {
        let policy = CompactionPolicy::default();
        assert_eq!(policy.strategy, CompactionStrategy::Hybrid);
        assert_eq!(policy.count_trigger_threshold, 4);
        assert_eq!(policy.size_tier_threshold, 4);
        assert!((policy.max_write_amplification - 10.0).abs() < f64::EPSILON);
    }

    #[test]
    fn with_policy_constructor() {
        let policy = CompactionPolicy {
            strategy: CompactionStrategy::SizeTiered,
            count_trigger_threshold: 8,
            size_tier_threshold: 6,
            max_write_amplification: 5.0,
        };
        let picker = CompactionPicker::with_policy(policy.clone());
        assert_eq!(picker.policy().strategy, CompactionStrategy::SizeTiered);
        assert_eq!(picker.policy().size_tier_threshold, 6);
    }

    #[test]
    fn compaction_task_total_input_bytes() {
        let segments = vec![
            test_entry_sized(1, 0, "cpu", 1000),
            test_entry_sized(2, 0, "cpu", 2000),
            test_entry_sized(3, 0, "cpu", 3000),
        ];
        let task = CompactionTask {
            shard_id: ShardId(0),
            input_segments: segments,
            source_level: CompactionLevel::L0,
            target_level: CompactionLevel::L1,
            segments_dir: PathBuf::from("/out"),
            output: SegmentFile::new(ShardId(0), "out.csx").unwrap(),
        };
        assert_eq!(task.total_input_bytes(), 6000);
    }

    #[test]
    fn policy_validated_clamps_thresholds() {
        let policy = CompactionPolicy {
            strategy: CompactionStrategy::Hybrid,
            count_trigger_threshold: 0,
            size_tier_threshold: 100_000,
            max_write_amplification: 0.1,
        }
        .validated();

        assert_eq!(policy.count_trigger_threshold, 2);
        assert_eq!(policy.size_tier_threshold, 1000);
        assert!((policy.max_write_amplification - 1.0).abs() < f64::EPSILON);
    }

    #[test]
    fn policy_validated_keeps_valid_values() {
        let policy = CompactionPolicy::default().validated();
        assert_eq!(policy.count_trigger_threshold, 4);
        assert_eq!(policy.size_tier_threshold, 4);
        assert!((policy.max_write_amplification - 10.0).abs() < f64::EPSILON);
    }
}
