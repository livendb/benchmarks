//! Workload 4: live subscriptions.
//!
//! Publishers send durable events at a fixed total rate for a fixed time;
//! every subscriber measures write-to-delivery latency for each event it gets.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::Result;
use futures::StreamExt;

use crate::stats::{Recorder, ResultRow};
use crate::systems::pubsub::{self, Endpoints};

pub struct SubscribeOptions {
    /// Events per second across all publishers.
    pub rate: u64,
    pub subscribers: usize,
    pub publishers: usize,
    pub seconds: u64,
}

pub async fn run(system: &str, ep: &Endpoints, o: &SubscribeOptions) -> Result<ResultRow> {
    pubsub::setup(system, ep).await?;
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);

    // Subscribers first, so none misses the start.
    let mut subs = Vec::new();
    for _ in 0..o.subscribers {
        let mut stream = pubsub::subscribe(system, ep).await?;
        let mut stop = stop_rx.clone();
        subs.push(tokio::spawn(async move {
            let mut rec = Recorder::default();
            let mut received = 0u64;
            loop {
                tokio::select! {
                    item = stream.next() => match item {
                        Some(Ok(sent)) => {
                            rec.record(Duration::from_nanos(pubsub::now_ns().saturating_sub(sent)));
                            received += 1;
                        }
                        Some(Err(e)) => return Err(e),
                        None => break,
                    },
                    _ = stop.changed() => break,
                }
            }
            anyhow::Ok((rec, received))
        }));
    }
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Publishers: together they send `rate` events per second for `seconds`.
    let total = o.rate * o.seconds;
    let interval = Duration::from_secs_f64(o.publishers as f64 / o.rate as f64);
    let behind = Arc::new(AtomicU64::new(0));
    let start = Instant::now();
    let mut pubs = Vec::new();
    for p in 0..o.publishers {
        let mut publisher = pubsub::publisher(system, ep).await?;
        let behind = Arc::clone(&behind);
        let step = o.publishers as u64;
        pubs.push(tokio::spawn(async move {
            let mut tick = tokio::time::interval(interval);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Burst);
            let mut seq = p as u64;
            let mut sent = 0u64;
            while seq < total {
                let due = tick.tick().await;
                if due.elapsed() > interval {
                    behind.fetch_add(1, Ordering::Relaxed);
                }
                publisher.publish(seq).await?;
                sent += 1;
                seq += step;
            }
            anyhow::Ok(sent)
        }));
    }
    let mut published = 0;
    for p in pubs {
        published += p.await??;
    }
    let publish_secs = start.elapsed().as_secs_f64();

    // Let in-flight events arrive, then stop the subscribers.
    tokio::time::sleep(Duration::from_secs(2)).await;
    stop_tx.send(true).ok();
    let mut merged = Recorder::default();
    let mut min_received = u64::MAX;
    for s in subs {
        let (rec, received) = s.await??;
        merged.merge(&rec);
        min_received = min_received.min(received);
    }
    let missing = published.saturating_sub(min_received);

    let mut row = ResultRow::new(
        "subscriptions",
        system,
        "server",
        format!(
            "rate={};subscribers={};publishers={};seconds={}",
            o.rate, o.subscribers, o.publishers, o.seconds
        ),
        &merged,
        Duration::from_secs_f64(publish_secs),
        format!(
            "published={published};achieved_rate={:.0};missing_worst_subscriber={missing};publish_ticks_behind={}",
            published as f64 / publish_secs,
            behind.load(Ordering::Relaxed)
        ),
    );
    // Throughput here is the publish rate actually achieved.
    row.ops = published;
    row.ops_per_sec = published as f64 / publish_secs;
    Ok(row)
}
