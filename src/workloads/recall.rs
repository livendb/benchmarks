//! Workload 3: recall by meaning.
//!
//! Measures load and index build time, recall@k against exact neighbours,
//! single-client query latency, multi-client throughput (servers), and the time
//! to the first answer after a restart.

use std::time::{Duration, Instant};

use anyhow::Result;

use crate::dataset::{Dataset, recall_at};
use crate::stats::{Recorder, ResultRow};
use crate::systems::vector::{self, AnyVectorDb, Endpoints};

pub struct RecallOptions {
    pub k: usize,
    pub clients: usize,
    /// Shell command that restarts a server system, e.g.
    /// `docker compose restart liven`. Without it, server cold start is skipped.
    pub restart_cmd: Option<String>,
}

pub async fn run(
    system: &str,
    ep: &Endpoints,
    data: &Dataset,
    opts: &RecallOptions,
) -> Result<Vec<ResultRow>> {
    let mut db = vector::open(system, ep).await?;
    let mode = db.mode();
    let params = format!(
        "dataset={};n={};dim={};k={}",
        data.name,
        data.train.len(),
        data.dim,
        opts.k
    );

    let t = Instant::now();
    db.load(&data.train, data.dim).await?;
    let load = t.elapsed();
    let t = Instant::now();
    db.build().await?;
    let build = t.elapsed();

    // Single client: latency and recall.
    let mut rec = Recorder::default();
    let mut recall_sum = 0.0;
    let start = Instant::now();
    for (q, truth) in data.queries.iter().zip(&data.truth) {
        let t = Instant::now();
        let got = db.query(q, opts.k).await?;
        rec.record(t.elapsed());
        recall_sum += recall_at(opts.k, &got, truth);
    }
    let elapsed = start.elapsed();
    let recall = recall_sum / data.queries.len().max(1) as f64;

    // Time to the first answer after a restart.
    let cold = cold_start(system, ep, &mut db, data, opts).await?;

    let mut rows = vec![ResultRow::new(
        "recall",
        system,
        mode,
        params.clone(),
        &rec,
        elapsed,
        format!(
            "recall_at_k={recall:.4};load_secs={:.2};build_secs={:.2};cold_first_query_ms={}",
            load.as_secs_f64(),
            build.as_secs_f64(),
            cold.map(|d| format!("{:.1}", d.as_secs_f64() * 1000.0))
                .unwrap_or_else(|| "skipped".into())
        ),
    )];

    // Several clients at once (server systems only).
    if mode == "server" && opts.clients > 1 {
        rows.push(throughput(system, ep, data, opts, &params).await?);
    }
    Ok(rows)
}

async fn cold_start(
    system: &str,
    ep: &Endpoints,
    db: &mut AnyVectorDb,
    data: &Dataset,
    opts: &RecallOptions,
) -> Result<Option<Duration>> {
    let q = &data.queries[0];
    if db.mode() == "embedded" {
        let t = Instant::now();
        db.reopen().await?;
        db.query(q, opts.k).await?;
        return Ok(Some(t.elapsed()));
    }
    let Some(cmd) = &opts.restart_cmd else {
        return Ok(None);
    };
    let t = Instant::now();
    let status = tokio::process::Command::new("sh")
        .arg("-c")
        .arg(cmd)
        .status()
        .await?;
    anyhow::ensure!(status.success(), "restart command failed: {cmd}");
    // Retry until the server answers a query.
    loop {
        if let Ok(mut fresh) = vector::open(system, ep).await {
            if fresh.query(q, opts.k).await.is_ok() {
                *db = fresh;
                return Ok(Some(t.elapsed()));
            }
        }
        if t.elapsed() > Duration::from_secs(600) {
            anyhow::bail!("{system} did not answer within 10 minutes of restarting");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn throughput(
    system: &str,
    ep: &Endpoints,
    data: &Dataset,
    opts: &RecallOptions,
    params: &str,
) -> Result<ResultRow> {
    let clients = opts.clients;
    let mut handles = Vec::new();
    let start = Instant::now();
    for c in 0..clients {
        let mut db = vector::open(system, ep).await?;
        let queries: Vec<Vec<f32>> = data
            .queries
            .iter()
            .skip(c)
            .step_by(clients)
            .cloned()
            .collect();
        let k = opts.k;
        handles.push(tokio::spawn(async move {
            let mut rec = Recorder::default();
            for q in &queries {
                let t = Instant::now();
                db.query(q, k).await?;
                rec.record(t.elapsed());
            }
            anyhow::Ok(rec)
        }));
    }
    let mut total = Recorder::default();
    for h in handles {
        total.merge(&h.await??);
    }
    Ok(ResultRow::new(
        "recall-throughput",
        system,
        "server",
        format!("{params};clients={clients}"),
        &total,
        start.elapsed(),
        String::new(),
    ))
}
