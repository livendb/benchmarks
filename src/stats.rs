//! Latency recording and result output shared by every workload.

use std::fs::OpenOptions;
use std::path::Path;
use std::time::Duration;

use hdrhistogram::Histogram;
use serde::Serialize;

/// Per-operation latencies in microseconds (1 µs to 60 s, 3 significant digits).
#[derive(Clone)]
pub struct Recorder {
    hist: Histogram<u64>,
}

impl Default for Recorder {
    fn default() -> Self {
        Self {
            hist: Histogram::new_with_bounds(1, 60_000_000, 3).expect("histogram bounds"),
        }
    }
}

impl Recorder {
    pub fn record(&mut self, d: Duration) {
        let us = (d.as_micros() as u64).clamp(1, 60_000_000);
        self.hist.saturating_record(us);
    }

    pub fn merge(&mut self, other: &Recorder) {
        self.hist.add(&other.hist).expect("same histogram bounds");
    }

    pub fn count(&self) -> u64 {
        self.hist.len()
    }

    pub fn quantile(&self, q: f64) -> u64 {
        self.hist.value_at_quantile(q)
    }

    pub fn max(&self) -> u64 {
        self.hist.max()
    }
}

/// One line of results. Every workload writes the same columns so runs can be
/// compared and plotted together.
#[derive(Serialize, Clone, Debug)]
pub struct ResultRow {
    pub workload: String,
    pub system: String,
    pub mode: String,
    pub params: String,
    pub ops: u64,
    pub seconds: f64,
    pub ops_per_sec: f64,
    pub p50_us: u64,
    pub p99_us: u64,
    pub p999_us: u64,
    pub max_us: u64,
    /// Workload-specific measures, `name=value;name=value`.
    pub extra: String,
}

impl ResultRow {
    pub fn new(
        workload: &str,
        system: &str,
        mode: &str,
        params: String,
        rec: &Recorder,
        elapsed: Duration,
        extra: String,
    ) -> Self {
        let secs = elapsed.as_secs_f64();
        let ops = rec.count();
        Self {
            workload: workload.to_string(),
            system: system.to_string(),
            mode: mode.to_string(),
            params,
            ops,
            seconds: secs,
            ops_per_sec: if secs > 0.0 { ops as f64 / secs } else { 0.0 },
            p50_us: rec.quantile(0.50),
            p99_us: rec.quantile(0.99),
            p999_us: rec.quantile(0.999),
            max_us: rec.max(),
            extra,
        }
    }

    pub fn print(&self) {
        println!(
            "{:<20} {:<16} {:<9} {:<34} {:>12.0} ops/s  p50 {:>8} µs  p99 {:>8} µs  p99.9 {:>8} µs  {}",
            self.workload,
            self.system,
            self.mode,
            self.params,
            self.ops_per_sec,
            self.p50_us,
            self.p99_us,
            self.p999_us,
            self.extra
        );
    }
}

/// Append rows to a CSV file, writing the header when the file is new.
pub fn append_csv(path: &Path, rows: &[ResultRow]) -> anyhow::Result<()> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let new = !path.exists();
    let file = OpenOptions::new().create(true).append(true).open(path)?;
    let mut w = csv::WriterBuilder::new().has_headers(new).from_writer(file);
    for row in rows {
        w.serialize(row)?;
    }
    w.flush()?;
    Ok(())
}
