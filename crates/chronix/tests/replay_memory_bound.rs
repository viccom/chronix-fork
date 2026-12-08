//! A large unflushed WAL must not be materialised whole at open.
//!
//! R2: `open()` used to collect every WAL record above the floor into one
//! `Vec` and only flush after the whole replay. A 512 MiB WAL measured a
//! 10.26 GiB peak. This test creates an unflushed WAL in a child process,
//! aborts it (no `close()`), then opens the directory with a small memtable
//! threshold and watches both the process high-water mark and the heap peak.

#![allow(clippy::unwrap_used, clippy::expect_used)] // test code may unwrap
#![allow(unsafe_code)] // the allocator measurement is the point of the test

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chronix::prelude::*;
use chronix::{Chronix, fields, tags};
use tempfile::TempDir;

const POINTS: usize = 300_000;
const BATCH: usize = 10_000;

struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

// SAFETY: every operation is delegated unchanged to the system allocator;
// the wrapper only adds atomic bookkeeping around it.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let live = LIVE.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
        PEAK.fetch_max(live, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

fn live() -> usize {
    LIVE.load(Ordering::Relaxed)
}

fn point(i: usize) -> Point {
    Point::new(
        SeriesKey::new("m", tags! { "host" => "a" }).unwrap(),
        fields! { "v" => i as f64 },
        i64::try_from(i).unwrap() * 1_000_000,
    )
    .unwrap()
}

fn write_unflushed_wal(path: &std::path::Path) {
    let db = Chronix::open(
        ChronixConfig::builder()
            .data_dir(path)
            // High enough that the 300k points stay in the WAL and memtable
            // for the duration of the child.
            .memtable_flush_threshold(512 * 1024 * 1024)
            .max_memtable_memory(768 * 1024 * 1024)
            .maintenance_interval(Duration::ZERO)
            .build()
            .unwrap(),
    )
    .unwrap();
    for start in (0..POINTS).step_by(BATCH) {
        let batch: Vec<Point> = (start..(start + BATCH).min(POINTS)).map(point).collect();
        assert!(db.insert_batch(&batch).unwrap().is_complete());
    }
    // No close: the WAL is what the next open must recover from.
    std::process::abort();
}

#[cfg(target_os = "linux")]
fn vm_hwm_bytes() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find(|line| line.starts_with("VmHWM:"))?;
    let kb: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kb.saturating_mul(1024))
}

#[test]
fn replay_is_bounded_by_the_memtable_threshold_not_the_wal_size() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().to_path_buf();

    if let Ok(child_dir) = std::env::var("CHRONIX_REPLAY_MEM_DIR") {
        write_unflushed_wal(std::path::Path::new(&child_dir));
    }

    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "replay_is_bounded_by_the_memtable_threshold_not_the_wal_size",
            "--exact",
            "--nocapture",
        ])
        .env("CHRONIX_REPLAY_MEM_DIR", &path)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .unwrap();
    assert!(!status.success(), "the child must abort and leave its WAL");

    #[cfg(target_os = "linux")]
    let hwm_before = vm_hwm_bytes().unwrap_or(0);
    let live_before = live();
    PEAK.store(live_before, Ordering::Release);

    let db = Chronix::open(
        ChronixConfig::builder()
            .data_dir(&path)
            .memtable_flush_threshold(8 * 1024 * 1024)
            .max_memtable_memory(32 * 1024 * 1024)
            .maintenance_interval(Duration::ZERO)
            .build()
            .unwrap(),
    )
    .unwrap();

    let heap_peak = PEAK.load(Ordering::Acquire).saturating_sub(live_before);
    #[cfg(target_os = "linux")]
    let hwm_peak = vm_hwm_bytes()
        .unwrap_or(hwm_before)
        .saturating_sub(hwm_before);

    assert!(
        db.wal_replayed_records() > 0,
        "the child left records to replay"
    );
    let rows: u64 = db.segments_of("m").iter().map(|segment| segment.rows).sum();
    assert_eq!(rows, POINTS as u64, "replay dropped rows");

    println!(
        "replay heap peak: {:.1} MiB",
        heap_peak as f64 / (1024.0 * 1024.0)
    );
    #[cfg(target_os = "linux")]
    println!(
        "replay VmHWM delta: {:.1} MiB",
        hwm_peak as f64 / (1024.0 * 1024.0)
    );

    // The threshold is 8 MiB and the hard memtable cap is 32 MiB. Four times
    // the cap leaves room for the Arrow flush copy and the segment writer;
    // the old whole-WAL materialisation is tens of times this bound.
    let bound = 32 * 1024 * 1024 * 3 / 2;
    assert!(
        heap_peak <= bound,
        "replay heap peak {:.1} MiB exceeds {:.1} MiB",
        heap_peak as f64 / (1024.0 * 1024.0),
        bound as f64 / (1024.0 * 1024.0)
    );
    #[cfg(target_os = "linux")]
    assert!(
        hwm_peak <= bound as u64,
        "replay VmHWM delta {:.1} MiB exceeds {:.1} MiB",
        hwm_peak as f64 / (1024.0 * 1024.0),
        bound as f64 / (1024.0 * 1024.0)
    );

    db.close().unwrap();
}
