//! # Compaction policy model
//!
//! Feeds synthetic (or snapshot) segment populations to the **real**
//! [`CompactionPicker`] and reports how a policy converges. The model is a
//! planner harness, not an acceptance test: it does not model the executor's
//! I/O time, the maintenance pass budget, write backpressure, or flush-size
//! jitter. Those are exactly the parts the soak run measures.
//!
//! Two modes:
//!
//! * `--hours N` — append one segment per `(shard, measurement)` every
//!   `--flush-secs`, then run one maintenance pass every `--maintenance-secs`.
//!   The default is 10 s, not the 5 s poll interval: the 10 h run measured a
//!   p50 round interval of 10 s because a pass takes time and the loop sleeps
//!   5 s *after* it. Modelling only the poll interval over-compacts by >2x.
//! * `--snapshot <csv>` — drain a real end-of-run catalog, using the CSV from
//!   the `dump_active_segments_csv` diagnostic test.
//!
//! The `fails` count is the number of tasks whose estimated decoded input
//! (`rows × columns × 8`) exceeds `--max-input-bytes`; the executor would
//! refuse those with `InputTooLarge`. It is deliberately an estimate: the
//! real refusal count stays a soak gate (DEV-6).

use std::collections::{BTreeMap, HashSet};
use std::error::Error;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

use chronix::chronix_core::{SegmentFile, SegmentId, ShardId};
use chronix::chronix_engine::compaction::{
    CompactionPicker, CompactionPolicy, CompactionStrategy, CompactionTask,
};
use chronix::chronix_engine::index::{CatalogColumnStats, SegmentCatalogEntry};

const MIB: u64 = 1024 * 1024;
const GIB: f64 = 1024.0 * 1024.0 * 1024.0;

/// What the simulation knows about one segment. `rows` is all the planner reads;
/// `bytes` is the compressed size that decides the size tier.
#[derive(Debug, Clone)]
struct SimSegment {
    id: u64,
    rows: u64,
    bytes: u64,
    min_ts: i64,
    max_ts: i64,
}

impl SimSegment {
    fn entry(&self, measurement: &str, columns: u16) -> SegmentCatalogEntry {
        SegmentCatalogEntry {
            segment_id: SegmentId(self.id),
            shard_id: ShardId(1),
            measurement: measurement.to_owned(),
            file: SegmentFile::new(ShardId(1), &format!("seg_{}.csx", self.id))
                .expect("a name built from digits is valid"),
            min_timestamp: self.min_ts,
            max_timestamp: self.max_ts,
            row_count: self.rows,
            series_count: 1,
            byte_size: self.bytes,
            row_group_count: 1,
            column_count: columns,
            column_stats: Vec::<CatalogColumnStats>::new(),
            state: Default::default(),
        }
    }
}

/// One `(shard, measurement)` group, oldest first by id.
type Group = Vec<SimSegment>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Strategy {
    Current,
    SizeTiered,
    Twcs,
    Hybrid,
}

#[derive(Debug, Clone)]
struct Args {
    hours: f64,
    flush_secs: f64,
    rows_per_flush: u64,
    bytes_per_row: f64,
    groups: usize,
    columns: u16,
    max_input_bytes: u64,
    inflight_bytes: u64,
    max_tasks: usize,
    maintenance_secs: f64,
    threshold: usize,
    count_trigger: usize,
    strategy: Strategy,
    snapshot: Option<PathBuf>,
    max_rounds: usize,
}

impl Default for Args {
    fn default() -> Self {
        Self {
            hours: 10.0,
            flush_secs: 37.5,
            rows_per_flush: 19_481,
            bytes_per_row: 0.16,
            groups: 154,
            columns: 4,
            max_input_bytes: 256 * MIB,
            inflight_bytes: 2 * 1024 * MIB,
            max_tasks: 192,
            maintenance_secs: 10.0,
            threshold: 2,
            count_trigger: 4,
            strategy: Strategy::Current,
            snapshot: None,
            max_rounds: 500,
        }
    }
}

#[derive(Debug, Default)]
struct Stats {
    candidates: usize,
    flushes: usize,
    tasks: usize,
    fails: usize,
    rewritten_bytes: u64,
    max_groups: Vec<usize>,
    rounds: usize,
}

fn main() -> Result<(), Box<dyn Error>> {
    let args = parse_args(std::env::args().skip(1))?;
    if let Some(path) = &args.snapshot {
        run_snapshot(&args, path)
    } else {
        run_synthetic(&args)
    }
}

fn parse_args<I: Iterator<Item = String>>(mut args: I) -> Result<Args, Box<dyn Error>> {
    let mut out = Args::default();
    while let Some(arg) = args.next() {
        if arg == "--help" || arg == "-h" {
            print_help();
            std::process::exit(0);
        }
        let (key, inline) = match arg.split_once('=') {
            Some((key, value)) => (key.to_owned(), Some(value.to_owned())),
            None => (arg, None),
        };
        let mut value = || -> Result<String, Box<dyn Error>> {
            inline
                .clone()
                .or_else(|| args.next())
                .ok_or_else(|| format!("{key} needs a value").into())
        };
        match key.as_str() {
            "--hours" => out.hours = value()?.parse()?,
            "--flush-secs" => out.flush_secs = value()?.parse()?,
            "--rows-per-flush" => out.rows_per_flush = value()?.parse()?,
            "--bytes-per-row" => out.bytes_per_row = value()?.parse()?,
            "--groups" => out.groups = value()?.parse()?,
            "--columns" => out.columns = value()?.parse()?,
            "--max-input-bytes" => out.max_input_bytes = value()?.parse()?,
            "--inflight-bytes" => out.inflight_bytes = value()?.parse()?,
            "--max-tasks" => out.max_tasks = value()?.parse()?,
            "--maintenance-secs" => out.maintenance_secs = value()?.parse()?,
            "--threshold" => out.threshold = value()?.parse()?,
            "--count-trigger" => out.count_trigger = value()?.parse()?,
            "--max-rounds" => out.max_rounds = value()?.parse()?,
            "--strategy" => {
                out.strategy = match value()?.as_str() {
                    "current" => Strategy::Current,
                    "size-tiered" => Strategy::SizeTiered,
                    "twcs" => Strategy::Twcs,
                    "hybrid" => Strategy::Hybrid,
                    other => return Err(format!("unknown strategy: {other}").into()),
                };
            }
            "--snapshot" => out.snapshot = Some(PathBuf::from(value()?)),
            other => return Err(format!("unknown argument: {other}").into()),
        }
    }
    if out.groups == 0 {
        return Err("--groups must be positive".into());
    }
    if out.max_input_bytes == 0 {
        return Err("--max-input-bytes must be positive; 0 would make `fails` meaningless".into());
    }
    Ok(out)
}

fn print_help() {
    println!(
        "compaction_policy_model [options]\n\
         \n\
         --hours N               synthetic ingest length (default 10)\n\
         --flush-secs SECS       one flush segment per group per interval (default 37.5)\n\
         --rows-per-flush N      rows in each synthetic flush segment (default 19481)\n\
         --bytes-per-row B       compressed bytes per row (default 0.16)\n\
         --groups N              number of measurements (default 154)\n\
         --columns N             column count used for the decoded estimate (default 4)\n\
         --max-input-bytes N     executor cap; 0 is rejected (default 268435456)\n\
         --inflight-bytes N      per-pass footprint budget (default 2147483648)\n\
         --max-tasks N           per-pass task cap, 0 = unlimited (default 192)\n\
         --maintenance-secs SECS pass interval (default 10; 5s poll + pass time)\n\
         --threshold N           size-tier threshold (default 2)\n\
         --count-trigger N       TWCS count trigger (default 4)\n\
         --strategy S            current|size-tiered|twcs|hybrid (default current)\n\
         --snapshot CSV          drain a real catalog snapshot instead of synthetic ingest\n\
         --max-rounds N          snapshot drain round cap (default 500)"
    );
}

fn build_picker(args: &Args) -> CompactionPicker {
    let strategy = match args.strategy {
        Strategy::Current | Strategy::SizeTiered => CompactionStrategy::SizeTiered,
        Strategy::Twcs => CompactionStrategy::Twcs,
        Strategy::Hybrid => CompactionStrategy::Hybrid,
    };
    let policy = CompactionPolicy {
        strategy,
        count_trigger_threshold: args.count_trigger,
        size_tier_threshold: args.threshold,
        ..CompactionPolicy::default()
    };
    CompactionPicker::with_policy(policy).with_max_input_bytes(args.max_input_bytes)
}

fn run_synthetic(args: &Args) -> Result<(), Box<dyn Error>> {
    let picker = build_picker(args);
    let mut groups: BTreeMap<String, Group> = (0..args.groups)
        .map(|index| (format!("tag{index:03}"), Vec::new()))
        .collect();
    let mut next_id = 1_u64;
    let mut stats = Stats::default();
    let mut cursor = 0_usize;
    let end = args.hours * 3_600.0;
    let mut next_flush = 0.0_f64;
    let mut next_pass = 0.0_f64;
    let mut now = 0.0_f64;
    while now < end {
        now = next_flush.min(next_pass);
        if now >= end {
            break;
        }
        if now >= next_flush - 1e-9 {
            let min_ts = (now * 1_000.0).round() as i64;
            let max_ts = min_ts + (args.flush_secs * 1_000.0).round() as i64 - 1;
            for group in groups.values_mut() {
                group.push(SimSegment {
                    id: next_id,
                    rows: args.rows_per_flush,
                    bytes: (args.rows_per_flush as f64 * args.bytes_per_row).round() as u64,
                    min_ts,
                    max_ts,
                });
                next_id += 1;
            }
            stats.flushes += 1;
            next_flush += args.flush_secs;
        }
        if now >= next_pass - 1e-9 {
            let entries: Vec<SegmentCatalogEntry> = groups
                .iter()
                .flat_map(|(name, group)| {
                    group
                        .iter()
                        .map(|segment| segment.entry(name, args.columns))
                })
                .collect();
            let candidates = picker.pick(&entries, Path::new("/model/segments"));
            stats.candidates += candidates.len();
            let selected = select_pass(candidates, args.max_tasks, cursor, args.inflight_bytes);
            cursor = cursor.wrapping_add(args.max_tasks);
            let (tasks, fails, rewritten) = apply(&mut groups, &selected, args, &mut next_id);
            stats.tasks += tasks;
            stats.fails += fails;
            stats.rewritten_bytes = stats.rewritten_bytes.saturating_add(rewritten);
            stats
                .max_groups
                .push(groups.values().map(Vec::len).max().unwrap_or(0));
            next_pass += args.maintenance_secs;
        }
    }

    let mut max_groups = stats.max_groups;
    max_groups.sort_unstable();
    let overlap_pairs = count_overlaps(&groups);
    println!(
        "policy={:?}/threshold={} mode=synthetic hours={} flushes={} groups={} \
         max_group_p50={} max_group_p95={} max_group_max={} tasks={} fails={} \
         rewritten_gib={:.1} candidates={} overlap_pairs={}",
        args.strategy,
        args.threshold,
        args.hours,
        stats.flushes,
        args.groups,
        percentile(&max_groups, 0.50),
        percentile(&max_groups, 0.95),
        max_groups.last().copied().unwrap_or(0),
        stats.tasks,
        stats.fails,
        stats.rewritten_bytes as f64 / GIB,
        stats.candidates,
        overlap_pairs,
    );
    Ok(())
}

fn run_snapshot(args: &Args, path: &Path) -> Result<(), Box<dyn Error>> {
    let mut groups = load_snapshot(path)?;
    let picker = build_picker(args);
    let mut next_id = groups
        .values()
        .flat_map(|group| group.iter().map(|segment| segment.id))
        .max()
        .unwrap_or(0)
        + 1;
    let mut stats = Stats::default();
    let mut cursor = 0_usize;
    while stats.rounds < args.max_rounds {
        let entries: Vec<SegmentCatalogEntry> = groups
            .iter()
            .flat_map(|(name, group)| {
                group
                    .iter()
                    .map(|segment| segment.entry(name, args.columns))
            })
            .collect();
        let candidates = picker.pick(&entries, Path::new("/model/segments"));
        if candidates.is_empty() {
            break;
        }
        stats.candidates += candidates.len();
        let selected = select_pass(candidates, args.max_tasks, cursor, args.inflight_bytes);
        cursor = cursor.wrapping_add(args.max_tasks);
        let (tasks, fails, rewritten) = apply(&mut groups, &selected, args, &mut next_id);
        stats.tasks += tasks;
        stats.fails += fails;
        stats.rewritten_bytes = stats.rewritten_bytes.saturating_add(rewritten);
        stats.rounds += 1;
        stats
            .max_groups
            .push(groups.values().map(Vec::len).max().unwrap_or(0));
        if tasks == 0 && fails == 0 {
            break;
        }
    }

    let mut sizes: Vec<usize> = groups.values().map(Vec::len).collect();
    sizes.sort_unstable();
    let overlap_pairs = count_overlaps(&groups);
    println!(
        "policy={:?}/threshold={} mode=snapshot path={} rounds={} tasks={} fails={} \
         rewritten_gib={:.1} segments_per_group_p50={} p90={} max={} overlap_pairs={}",
        args.strategy,
        args.threshold,
        path.display(),
        stats.rounds,
        stats.tasks,
        stats.fails,
        stats.rewritten_bytes as f64 / GIB,
        percentile(&sizes, 0.50),
        percentile(&sizes, 0.90),
        sizes.last().copied().unwrap_or(0),
        overlap_pairs,
    );
    Ok(())
}

/// Mirror `select_pass_tasks`: whole groups, most-backlogged first, rotated by
/// band, and stopped at the inflight/task budget (the first group always runs).
fn select_pass(
    tasks: Vec<CompactionTask>,
    max_tasks: usize,
    cursor: usize,
    inflight_bytes: u64,
) -> Vec<CompactionTask> {
    let mut order: Vec<(i64, String)> = Vec::new();
    let mut groups: BTreeMap<(i64, String), Vec<CompactionTask>> = BTreeMap::new();
    for task in tasks {
        let key = (
            task.shard_id.0,
            task.input_segments
                .first()
                .map(|segment| segment.measurement.clone())
                .unwrap_or_default(),
        );
        if !groups.contains_key(&key) {
            order.push(key.clone());
        }
        groups.entry(key).or_default().push(task);
    }
    let backlog = |tasks: &[CompactionTask]| -> usize {
        tasks.iter().map(|task| task.input_segments.len()).sum()
    };
    order.sort_by(|left, right| backlog(&groups[right]).cmp(&backlog(&groups[left])));

    let mut band_start = 0;
    while band_start < order.len() {
        let severity = backlog(&groups[&order[band_start]]);
        let mut band_end = band_start + 1;
        while band_end < order.len() && backlog(&groups[&order[band_end]]) == severity {
            band_end += 1;
        }
        let len = band_end - band_start;
        order[band_start..band_end].rotate_left(cursor % len);
        band_start = band_end;
    }

    let mut selected = Vec::new();
    let mut total = 0_u64;
    for key in order {
        let group = groups.remove(&key).expect("every key came from a group");
        let bytes: u64 = group
            .iter()
            .map(CompactionTask::estimated_task_footprint_bytes)
            .sum();
        let room = selected.is_empty()
            || (max_tasks == 0 || selected.len() + group.len() <= max_tasks)
                && (inflight_bytes == 0 || total.saturating_add(bytes) <= inflight_bytes);
        if !room {
            break;
        }
        total = total.saturating_add(bytes);
        selected.extend(group);
    }
    selected
}

fn apply(
    groups: &mut BTreeMap<String, Group>,
    tasks: &[CompactionTask],
    args: &Args,
    next_id: &mut u64,
) -> (usize, usize, u64) {
    let mut completed = 0;
    let mut fails = 0;
    let mut rewritten = 0_u64;
    for task in tasks {
        let decoded: u64 = task
            .input_segments
            .iter()
            .map(|segment| {
                segment
                    .row_count
                    .saturating_mul(u64::from(args.columns) * 8)
            })
            .sum();
        if decoded > args.max_input_bytes {
            fails += 1;
            continue;
        }
        let measurement = task
            .input_segments
            .first()
            .map(|segment| segment.measurement.clone())
            .unwrap_or_default();
        let ids: HashSet<u64> = task
            .input_segments
            .iter()
            .map(|segment| segment.segment_id.0)
            .collect();
        let rows: u64 = task
            .input_segments
            .iter()
            .map(|segment| segment.row_count)
            .sum();
        let bytes: u64 = task
            .input_segments
            .iter()
            .map(|segment| segment.byte_size)
            .sum();
        let min_ts = task
            .input_segments
            .iter()
            .map(|segment| segment.min_timestamp)
            .min()
            .unwrap_or(0);
        let max_ts = task
            .input_segments
            .iter()
            .map(|segment| segment.max_timestamp)
            .max()
            .unwrap_or(0);
        let group = groups
            .get_mut(&measurement)
            .expect("a task names an existing measurement");
        group.retain(|segment| !ids.contains(&segment.id));
        group.push(SimSegment {
            id: *next_id,
            rows,
            bytes,
            min_ts,
            max_ts,
        });
        *next_id += 1;
        completed += 1;
        // `rewritten_gib` is decoded bytes, the same unit as `D` and the
        // executor's cap. Using the picker's larger footprint estimate here
        // would understate write amplification by ~5.9x.
        rewritten = rewritten.saturating_add(decoded);
    }
    (completed, fails, rewritten)
}

fn load_snapshot(path: &Path) -> Result<BTreeMap<String, Group>, Box<dyn Error>> {
    let file = File::open(path)?;
    let mut lines = BufReader::new(file).lines();
    let header = lines.next().ok_or("snapshot is empty")??;
    let columns: Vec<&str> = header.split(',').collect();
    let index = |name: &str| -> Result<usize, Box<dyn Error>> {
        columns
            .iter()
            .position(|column| *column == name)
            .ok_or_else(|| format!("snapshot is missing column {name}").into())
    };
    let id = index("segment_id")?;
    let measurement = index("measurement")?;
    let rows = index("row_count")?;
    let bytes = index("byte_size")?;
    let min_ts = index("min_ts")?;
    let max_ts = index("max_ts")?;
    let mut groups: BTreeMap<String, Group> = BTreeMap::new();
    for line in lines {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let fields = split_csv(&line);
        let name = fields
            .get(measurement)
            .ok_or("snapshot row is shorter than its header")?
            .clone();
        groups.entry(name).or_default().push(SimSegment {
            id: fields[id].parse()?,
            rows: fields[rows].parse()?,
            bytes: fields[bytes].parse()?,
            min_ts: fields[min_ts].parse()?,
            max_ts: fields[max_ts].parse()?,
        });
    }
    Ok(groups)
}

fn split_csv(line: &str) -> Vec<String> {
    let mut fields = Vec::new();
    let mut current = String::new();
    let mut quoted = false;
    let mut chars = line.chars().peekable();
    while let Some(character) = chars.next() {
        match character {
            '"' if quoted && chars.peek() == Some(&'"') => {
                current.push('"');
                chars.next();
            }
            '"' => quoted = !quoted,
            ',' if !quoted => fields.push(std::mem::take(&mut current)),
            other => current.push(other),
        }
    }
    fields.push(current);
    fields
}

fn percentile(sorted: &[usize], fraction: f64) -> usize {
    if sorted.is_empty() {
        return 0;
    }
    let index = ((sorted.len() - 1) as f64 * fraction).round() as usize;
    sorted[index]
}

fn count_overlaps(groups: &BTreeMap<String, Group>) -> usize {
    let mut total = 0;
    for group in groups.values() {
        let mut ranges: Vec<(i64, i64)> = group
            .iter()
            .map(|segment| (segment.min_ts, segment.max_ts))
            .collect();
        ranges.sort_unstable();
        let mut max_end = ranges.first().map(|range| range.1).unwrap_or(0);
        for &(min_ts, max_ts) in ranges.iter().skip(1) {
            if max_end >= min_ts {
                total += 1;
            }
            max_end = max_end.max(max_ts);
        }
    }
    total
}
