//! Workloads 1 (durable writes) and 2 (reads) over the embedded key-value systems.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::Result;
use rand::Rng;

use crate::stats::{Recorder, ResultRow};
use crate::systems::kv::{self, Kv};

/// Keys sort in insertion order, so range scans read neighbouring records.
pub fn key(i: u64) -> String {
    format!("k{i:012}")
}

/// The stored value: a JSON object padded to roughly `size` bytes. Identical
/// bytes go to every system.
pub fn value(i: u64, size: usize) -> String {
    let head = format!("{{\"id\":{i},\"pad\":\"");
    let pad = size.saturating_sub(head.len() + 2);
    format!("{head}{}\"}}", "x".repeat(pad))
}

fn fresh_dir(base: &Path, system: &str, tag: &str) -> Result<std::path::PathBuf> {
    let dir = base.join(format!("{system}-{tag}"));
    if dir.exists() {
        std::fs::remove_dir_all(&dir)?;
    }
    std::fs::create_dir_all(&dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(dir)
}

/// Workload 1: `records` durable single-record writes spread over `writers`
/// threads. Each write is timed from call to acknowledgement.
pub fn writes(
    system: &str,
    base: &Path,
    records: u64,
    writers: usize,
    value_size: usize,
) -> Result<ResultRow> {
    let dir = fresh_dir(base, system, "writes")?;
    let db: Arc<dyn Kv> = Arc::from(kv::open(system, &dir)?);
    let next = Arc::new(AtomicU64::new(0));
    let start = Instant::now();
    let mut threads = Vec::new();
    for _ in 0..writers {
        let db = Arc::clone(&db);
        let next = Arc::clone(&next);
        threads.push(std::thread::spawn(move || -> Result<Recorder> {
            let mut h = db.handle()?;
            let mut rec = Recorder::default();
            loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                if i >= records {
                    break;
                }
                let (k, v) = (key(i), value(i, value_size));
                let t = Instant::now();
                h.put(&k, &v)?;
                rec.record(t.elapsed());
            }
            Ok(rec)
        }));
    }
    let mut total = Recorder::default();
    for t in threads {
        total.merge(&t.join().expect("writer thread panicked")?);
    }
    let elapsed = start.elapsed();
    let disk = dir_size(&dir);
    drop(db);
    std::fs::remove_dir_all(&dir).ok();
    Ok(ResultRow::new(
        "durable-writes",
        system,
        "embedded",
        format!("records={records};writers={writers};value_bytes={value_size}"),
        &total,
        elapsed,
        format!("disk_bytes={disk}"),
    ))
}

/// Workload 2: load `records` (not measured), then point lookups, range scans,
/// and point lookups while one writer keeps writing.
pub fn reads(
    system: &str,
    base: &Path,
    records: u64,
    readers: usize,
    ops: u64,
    value_size: usize,
    scan_len: usize,
) -> Result<Vec<ResultRow>> {
    let dir = fresh_dir(base, system, "reads")?;
    let db: Arc<dyn Kv> = Arc::from(kv::open(system, &dir)?);
    {
        let mut h = db.handle()?;
        let chunk = 1_000u64;
        let mut i = 0;
        while i < records {
            let end = (i + chunk).min(records);
            let items: Vec<_> = (i..end).map(|j| (key(j), value(j, value_size))).collect();
            h.load(&items)?;
            i = end;
        }
    }
    let params = format!("records={records};readers={readers};value_bytes={value_size}");
    let mut rows = Vec::new();

    // Point lookups of random existing keys.
    let (rec, elapsed, misses) =
        run_readers(&db, readers, ops, records, |h, k| Ok(h.get(&key(k))?))?;
    rows.push(ResultRow::new(
        "reads-point",
        system,
        "embedded",
        params.clone(),
        &rec,
        elapsed,
        format!("misses={misses}"),
    ));

    // Range scans of `scan_len` records from a random start.
    let scan_ops = (ops / 10).max(1);
    let (rec, elapsed, short) = run_readers(&db, readers, scan_ops, records, move |h, k| {
        Ok(h.scan(&key(k), scan_len)? == scan_len || k + scan_len as u64 >= records)
    })?;
    rows.push(ResultRow::new(
        "reads-scan",
        system,
        "embedded",
        format!("{params};scan_len={scan_len}"),
        &rec,
        elapsed,
        format!("short_scans={short}"),
    ));

    // Point lookups while one writer appends new keys as fast as it can.
    let stop = Arc::new(AtomicBool::new(false));
    let written = Arc::new(AtomicU64::new(0));
    let writer = {
        let db = Arc::clone(&db);
        let stop = Arc::clone(&stop);
        let written = Arc::clone(&written);
        std::thread::spawn(move || -> Result<()> {
            let mut h = db.handle()?;
            let mut i = records;
            while !stop.load(Ordering::Relaxed) {
                h.put(&key(i), &value(i, value_size))?;
                written.fetch_add(1, Ordering::Relaxed);
                i += 1;
            }
            Ok(())
        })
    };
    let (rec, elapsed, misses) =
        run_readers(&db, readers, ops, records, |h, k| Ok(h.get(&key(k))?))?;
    stop.store(true, Ordering::Relaxed);
    writer.join().expect("writer thread panicked")?;
    rows.push(ResultRow::new(
        "reads-under-writes",
        system,
        "embedded",
        params,
        &rec,
        elapsed,
        format!(
            "misses={misses};concurrent_writes_per_sec={:.0}",
            written.load(Ordering::Relaxed) as f64 / elapsed.as_secs_f64()
        ),
    ));

    drop(db);
    std::fs::remove_dir_all(&dir).ok();
    Ok(rows)
}

/// Run `ops` operations over `readers` threads on random keys below `records`.
/// `op` returns whether the operation found what it expected; the third value
/// is how many did not.
fn run_readers<F>(
    db: &Arc<dyn Kv>,
    readers: usize,
    ops: u64,
    records: u64,
    op: F,
) -> Result<(Recorder, Duration, u64)>
where
    F: Fn(&mut Box<dyn kv::KvHandle>, u64) -> Result<bool> + Send + Sync + Copy + 'static,
{
    let next = Arc::new(AtomicU64::new(0));
    let failed = Arc::new(AtomicU64::new(0));
    let start = Instant::now();
    let mut threads = Vec::new();
    for _ in 0..readers {
        let db = Arc::clone(db);
        let next = Arc::clone(&next);
        let failed = Arc::clone(&failed);
        threads.push(std::thread::spawn(move || -> Result<Recorder> {
            let mut h = db.handle()?;
            let mut rng = rand::thread_rng();
            let mut rec = Recorder::default();
            while next.fetch_add(1, Ordering::Relaxed) < ops {
                let k = rng.gen_range(0..records);
                let t = Instant::now();
                let ok = op(&mut h, k)?;
                rec.record(t.elapsed());
                if !ok {
                    failed.fetch_add(1, Ordering::Relaxed);
                }
            }
            Ok(rec)
        }));
    }
    let mut total = Recorder::default();
    for t in threads {
        total.merge(&t.join().expect("reader thread panicked")?);
    }
    Ok((total, start.elapsed(), failed.load(Ordering::Relaxed)))
}

fn dir_size(dir: &Path) -> u64 {
    let mut total = 0;
    if let Ok(entries) = std::fs::read_dir(dir) {
        for e in entries.flatten() {
            let p = e.path();
            total += if p.is_dir() {
                dir_size(&p)
            } else {
                e.metadata().map(|m| m.len()).unwrap_or(0)
            };
        }
    }
    total
}
