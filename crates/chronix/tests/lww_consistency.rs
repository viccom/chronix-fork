#![allow(clippy::unwrap_used, clippy::expect_used)] // test code may unwrap
//! `execute()` and `execute_stream()` must agree on
//! last-write-wins ordering between the memtable and on-disk segments.
//!
//! The third pairing — **one frozen memtable against another** — is pinned in
//! `chronix_engine::memtable::flush::tests::the_newest_frozen_memtable_wins_a_duplicate`,
//! because two *unflushed* frozen memtables cannot be produced from this level
//! on purpose: the router freezes and drains in one call. They coexist for
//! real in two states — sustained ingest, where the queue sits at its depth of
//! two, and after a **failed flush**, which is where a full disk leaves it —
//! and in both the older value used to win.

use arrow::array::{Array, Float64Array};
use arrow::record_batch::RecordBatch;
use chronix::prelude::*;
use chronix::{Chronix, fields, tags};

fn open(dir: &tempfile::TempDir) -> Chronix {
    let config = ChronixConfig::builder()
        .data_dir(dir.path())
        .build()
        .unwrap();
    Chronix::open(config).unwrap()
}

fn value_of(batch: &RecordBatch, col: &str) -> Option<f64> {
    let idx = batch.schema().index_of(col).ok()?;
    let arr = batch.column(idx).as_any().downcast_ref::<Float64Array>()?;
    arr.is_valid(0).then(|| arr.value(0))
}

/// A point overwritten in the memtable *after* its original was flushed to a
/// segment must win. Both read paths must report the new value.
#[test]
fn memtable_overwrite_wins_over_flushed_segment() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir);
    let key = SeriesKey::new("m", tags! { "h" => "a" }).unwrap();

    // Old value → flushed to a segment.
    db.insert(&Point::new(key.clone(), fields! { "v" => 1.0 }, 1_000).unwrap())
        .unwrap();
    db.flush().unwrap();

    // New value for the same (series, ts) → stays in the memtable.
    db.insert(&Point::new(key.clone(), fields! { "v" => 2.0 }, 1_000).unwrap())
        .unwrap();

    let plan = db
        .query()
        .measurement("m")
        .range(0, i64::MAX)
        .build()
        .unwrap();

    let batch = db.execute(&plan).unwrap();
    assert_eq!(batch.num_rows(), 1, "dedup must collapse to one row");
    assert_eq!(
        value_of(&batch, "v"),
        Some(2.0),
        "execute(): the memtable write is newer and must win"
    );

    let chunks = db.execute_stream(&plan).unwrap();
    let total: usize = chunks.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total, 1, "dedup must collapse to one row");
    assert_eq!(
        value_of(&chunks[0], "v"),
        Some(2.0),
        "execute_stream(): the memtable write is newer and must win"
    );
}

/// The same invariant, seen through SQL (which reads via `execute_stream`).
#[tokio::test]
async fn memtable_overwrite_wins_through_sql() {
    let dir = tempfile::tempdir().unwrap();
    let db = std::sync::Arc::new(open(&dir));
    let key = SeriesKey::new("m", tags! { "h" => "a" }).unwrap();

    db.insert(&Point::new(key.clone(), fields! { "v" => 1.0 }, 1_000).unwrap())
        .unwrap();
    db.flush().unwrap();
    db.insert(&Point::new(key.clone(), fields! { "v" => 2.0 }, 1_000).unwrap())
        .unwrap();

    let ctx = chronix::sql::create_session_context(db);
    let batches = ctx
        .sql("SELECT v FROM m")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let total: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total, 1);
    assert_eq!(value_of(&batches[0], "v"), Some(2.0));
}

/// A group the picker splits into several chunks must still be **registered**
/// in ascending input-segment order, because registration order is what the
/// read path resolves last-write-wins on (`sort_merge_dedup` lets the higher
/// batch index win). Bounding the pass by individual *tasks* — which is what the
/// pass selection used to do — can dispatch the newer chunk first, so the older
/// value registers last and wins a query.
///
/// Shape: 5 segments, duplicate `(series, ts)` in segment **1** (old) and
/// segment **5** (new). Any split into two or more chunks separates them, so the
/// assertion genuinely depends on the dispatch order.
#[test]
fn a_split_group_still_registers_in_ascending_segment_order() {
    const ROWS_PER_SEGMENT: i64 = 1_000;
    let dir = tempfile::tempdir().unwrap();
    let config = ChronixConfig::builder()
        .data_dir(dir.path())
        // The cap is a *decoded footprint* estimate, `rows x (columns x 8 + 156)`,
        // i.e. ~172 B/row here, while the executor rejects on **actual** decoded
        // bytes (~24 B/row measured). The estimate is deliberately conservative,
        // so a cap that reliably splits a 5-segment group leaves every chunk well
        // under the executor's refusal threshold: splitting is forced without any
        // task failing (which is the point of the cap unit fix; see the plan's
        // DEV-1 / S1-c notes).
        .compaction_max_input_bytes(400 * 1024)
        .compaction_count_trigger(2)
        // `one_pass` compacts only when the interval is non-zero, so zero keeps
        // the background thread from grabbing the single-pass guard and making
        // the explicit `compact()` below (and its task count) non-deterministic.
        .maintenance_interval(std::time::Duration::ZERO)
        .build()
        .unwrap();
    let db = Chronix::open(config).unwrap();
    let key = SeriesKey::new("m", tags! { "h" => "a" }).unwrap();

    for segment in 0..5 {
        for row in 0..ROWS_PER_SEGMENT {
            let ts = segment * 1_000_000 + row + 1_000;
            db.insert(&Point::new(key.clone(), fields! { "v" => 1.0 }, ts).unwrap())
                .unwrap();
        }
        // The duplicate: old value in the first segment, new value in the last.
        if segment == 0 {
            db.insert(&Point::new(key.clone(), fields! { "v" => 1.0 }, 42).unwrap())
                .unwrap();
        }
        if segment == 4 {
            db.insert(&Point::new(key.clone(), fields! { "v" => 2.0 }, 42).unwrap())
                .unwrap();
        }
        db.flush().unwrap();
    }

    let plan = db.query().measurement("m").range(42, 42).build().unwrap();

    // Baseline before any merge: segment 5 was registered last, so 2.0 wins.
    let before = db.execute(&plan).unwrap();
    assert_eq!(before.num_rows(), 1, "the duplicate must dedup to one row");
    assert_eq!(value_of(&before, "v"), Some(2.0), "pre-compaction baseline");
    let inputs = db.statistics().segment_count;

    db.compact().unwrap();

    // **本测试必须真的走过「一组被切成多块」这条路**，否则它只是在重复
    // `later_segment_wins_over_earlier_segment`，是一个永远为真的装饰。
    let completed = db.statistics().compaction_tasks_completed_total;
    assert!(
        completed >= 2,
        "compaction 只完成 {completed} 个任务（输入 {inputs} 段），说明这组没有被切分，\
         本测试没有覆盖到 split-group 路径"
    );

    let after = db.execute(&plan).unwrap();
    assert_eq!(
        value_of(&after, "v"),
        Some(2.0),
        "compaction registered {} inputs in {} tasks; a split group whose chunks \
         were reordered by task size would let the older value win",
        inputs,
        completed
    );

    let streamed = db.execute_stream(&plan).unwrap();
    let streamed_total: usize = streamed.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(streamed_total, 1, "both read paths see one deduped row");
    assert_eq!(
        value_of(&streamed[0], "v"),
        Some(2.0),
        "execute_stream() must agree with execute() after a split compaction"
    );
}

/// Two flushed segments: the later flush must win in both read paths.
#[test]
fn later_segment_wins_over_earlier_segment() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir);
    let key = SeriesKey::new("m", tags! { "h" => "a" }).unwrap();

    db.insert(&Point::new(key.clone(), fields! { "v" => 1.0 }, 1_000).unwrap())
        .unwrap();
    db.flush().unwrap();
    db.insert(&Point::new(key.clone(), fields! { "v" => 2.0 }, 1_000).unwrap())
        .unwrap();
    db.flush().unwrap();

    let plan = db
        .query()
        .measurement("m")
        .range(0, i64::MAX)
        .build()
        .unwrap();

    let batch = db.execute(&plan).unwrap();
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(value_of(&batch, "v"), Some(2.0), "execute()");

    let chunks = db.execute_stream(&plan).unwrap();
    let total: usize = chunks.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total, 1);
    assert_eq!(value_of(&chunks[0], "v"), Some(2.0), "execute_stream()");
}
