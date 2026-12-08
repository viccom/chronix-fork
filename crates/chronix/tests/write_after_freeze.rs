#![allow(clippy::unwrap_used, clippy::expect_used)] // test code may unwrap
//! A write whose WAL append succeeded must never be reported as "not written",
//! and never land in a memtable its flush has already dropped (review item R1).
//!
//! `write_batch` appends to the WAL first, then inserts into the memtable, and
//! propagates an insert error to the caller with `?`. That is only correct if
//! the insert cannot fail once the WAL holds the record. The one error it can
//! return is `MemtableError::Frozen`, so this test pins the invariant that
//! makes it unreachable: `FlushController::insert_with_wal_seq` holds the
//! `active` read guard for the whole insert, and `freeze_and_swap` takes the
//! `active` write guard — so a freeze cannot complete under an in-flight
//! insert, and an insert that starts after a freeze sees the fresh memtable.
//!
//! An earlier reading of the code suspected a window here (writer passes the
//! `frozen` check, loses the CPU, flush writes and drops the table, writer
//! lands its point in the dropped table, caller gets `Ok`). The lock order
//! above closes it; this test exists so a refactor of either side — a
//! lock-free read path, a freeze that no longer takes the write guard — has
//! to come through here. It drives four writers and a flusher against one
//! shard for ~100k inserts and asserts no `Err`, no rejection, and row
//! conservation before and after a restart.

use chronix::chronix_core::ShardId;
use chronix::prelude::*;
use chronix::{Chronix, fields, tags};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

const HOUR_NS: i64 = 3_600 * 1_000_000_000;

fn point(host: &str, ts: i64, v: f64) -> Point {
    Point::new(
        SeriesKey::new("m", tags! {"host" => host}).unwrap(),
        fields! {"value" => v},
        ts,
    )
    .unwrap()
}

fn open(dir: &tempfile::TempDir) -> Chronix {
    let config = ChronixConfig::builder()
        .data_dir(dir.path())
        .memtable_flush_threshold(8 * 1024)
        .max_memtable_memory(64 * 1024 * 1024)
        .maintenance_interval(std::time::Duration::ZERO)
        .build()
        .unwrap();
    Chronix::open(config).unwrap()
}

fn rows(db: &Chronix) -> usize {
    let plan = db
        .query()
        .measurement("m")
        .range(10 * HOUR_NS - 1, 11 * HOUR_NS + 1)
        .build()
        .unwrap();
    db.execute(&plan).unwrap().num_rows()
}

#[test]
fn a_write_that_races_a_flush_is_never_reported_as_frozen() {
    let dir = tempfile::TempDir::new().unwrap();
    let db = Arc::new(open(&dir));
    let stop = Arc::new(AtomicBool::new(false));

    let flusher = {
        let db = Arc::clone(&db);
        let stop = Arc::clone(&stop);
        std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                let shard =
                    ShardId::from_timestamp(10 * HOUR_NS, std::time::Duration::from_secs(3600));
                let _ = db.flush_shard(shard);
                std::thread::yield_now();
            }
        })
    };

    let mut writers = Vec::new();
    for w in 0..4 {
        let db = Arc::clone(&db);
        writers.push(std::thread::spawn(move || {
            // Each writer owns a series (distinct host), so no two writers
            // ever touch the same (series, timestamp): a collision would be a
            // legitimate last-write-wins overwrite and the row count would not
            // be expected to be conserved. All four advance inside one shard so
            // the flusher below races every one of them.
            let host = format!("h{w}");
            let mut ts = 10 * HOUR_NS;
            for _ in 0..400 {
                let pts: Vec<Point> = (0..64)
                    .map(|i| point(&host, ts + i * 1_000_000, i as f64))
                    .collect();
                match db.insert_batch(&pts) {
                    Ok(r) => assert!(
                        r.rejected.is_empty(),
                        "a durable write was rejected: {:?}",
                        r.rejected
                    ),
                    Err(e) => panic!("insert_batch returned Err after WAL append: {e}"),
                }
                ts += 64 * 1_000_000;
            }
        }));
    }
    for h in writers {
        h.join().unwrap();
    }
    stop.store(true, Ordering::Relaxed);
    flusher.join().unwrap();

    let expected: usize = 4 * 400 * 64;
    db.flush().unwrap();
    assert_eq!(rows(&db), expected, "rows lost between WAL and memtable");
    db.close().unwrap();

    let db = open(&dir);
    assert_eq!(rows(&db), expected, "rows differ after restart");
    db.close().unwrap();
}
