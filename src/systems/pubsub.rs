//! Systems for the live-subscriptions workload.
//!
//! Each published event is durable before it is delivered:
//! - LivenDB: `insert` (fsync before acknowledging) watched with `tail` (the
//!   native protocol's live subscription).
//! - Postgres: `INSERT` + `pg_notify` in one committed statement
//!   (`synchronous_commit = on`), delivered via `LISTEN`.
//! - Redis: `XADD` with `appendfsync always`, read with blocking `XREAD`.
//! - NATS JetStream: file storage with `sync_interval: always`, read with an
//!   ordered consumer.
//!
//! The payload carries the send time in nanoseconds since the Unix epoch;
//! publishers and subscribers run in the same process, so they share a clock.

use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Result, bail};
use futures::StreamExt;
use futures::stream::BoxStream;

pub const SYSTEMS: &[&str] = &["liven", "postgres", "redis", "nats"];

pub fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}

pub struct Endpoints {
    pub liven: String,
    pub postgres: String,
    pub redis: String,
    pub nats: String,
}

/// Prepare the system (create the stream/table/subject) before a run.
pub async fn setup(system: &str, ep: &Endpoints) -> Result<()> {
    match system {
        #[cfg(feature = "liven")]
        "liven" => {
            // Keys are unique per run, so earlier runs' events don't collide.
            RUN_ID.store(now_ns(), std::sync::atomic::Ordering::Relaxed);
            let _ = ep;
            Ok(())
        }
        #[cfg(feature = "postgres")]
        "postgres" => pg::setup(&ep.postgres).await,
        #[cfg(feature = "redis")]
        "redis" => rd::setup(&ep.redis).await,
        #[cfg(feature = "nats")]
        "nats" => nt::setup(&ep.nats).await,
        other => bail!("unknown or not-built subscription system '{other}' (known: {SYSTEMS:?})"),
    }
}

/// A stream of received send-timestamps (ns), one per event.
pub async fn subscribe(system: &str, ep: &Endpoints) -> Result<BoxStream<'static, Result<u64>>> {
    match system {
        #[cfg(feature = "liven")]
        "liven" => lv::subscribe(&ep.liven).await,
        #[cfg(feature = "postgres")]
        "postgres" => pg::subscribe(&ep.postgres).await,
        #[cfg(feature = "redis")]
        "redis" => rd::subscribe(&ep.redis).await,
        #[cfg(feature = "nats")]
        "nats" => nt::subscribe(&ep.nats).await,
        other => bail!("unknown subscription system '{other}'"),
    }
}

/// A publisher connection.
pub enum Publisher {
    #[cfg(feature = "liven")]
    Liven(liven::client::LivenClient),
    #[cfg(feature = "postgres")]
    Postgres(tokio_postgres::Client),
    #[cfg(feature = "redis")]
    Redis(redis::aio::MultiplexedConnection),
    #[cfg(feature = "nats")]
    Nats(async_nats::jetstream::Context),
}

pub async fn publisher(system: &str, ep: &Endpoints) -> Result<Publisher> {
    match system {
        #[cfg(feature = "liven")]
        "liven" => Ok(Publisher::Liven(
            liven::client::LivenClient::connect_with_auth_mode(&ep.liven, "bench", "none").await?,
        )),
        #[cfg(feature = "postgres")]
        "postgres" => {
            let (client, conn) =
                tokio_postgres::connect(&ep.postgres, tokio_postgres::NoTls).await?;
            tokio::spawn(conn);
            Ok(Publisher::Postgres(client))
        }
        #[cfg(feature = "redis")]
        "redis" => Ok(Publisher::Redis(
            redis::Client::open(ep.redis.as_str())?
                .get_multiplexed_async_connection()
                .await?,
        )),
        #[cfg(feature = "nats")]
        "nats" => Ok(Publisher::Nats(async_nats::jetstream::new(
            async_nats::connect(&ep.nats).await?,
        ))),
        other => bail!("unknown subscription system '{other}'"),
    }
}

const NAME: &str = "bench_events";

/// Distinguishes one run's event keys from the next (LivenDB keys are unique
/// per stream).
static RUN_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

impl Publisher {
    /// Publish one durable event carrying `seq` and the current time.
    pub async fn publish(&mut self, seq: u64) -> Result<()> {
        let sent = now_ns();
        match self {
            #[cfg(feature = "liven")]
            Publisher::Liven(c) => {
                let run = RUN_ID.load(std::sync::atomic::Ordering::Relaxed);
                c.insert(
                    NAME,
                    &format!("e{run}-{seq:012}"),
                    serde_json::json!({ "seq": seq, "sent_ns": sent }),
                )
                .await?;
            }
            #[cfg(feature = "postgres")]
            Publisher::Postgres(c) => {
                let payload = format!("{seq}:{sent}");
                c.execute(
                    "WITH ins AS (INSERT INTO bench_events (seq, payload) VALUES ($1, $2))
                     SELECT pg_notify('bench_events', $2)",
                    &[&(seq as i64), &payload],
                )
                .await?;
            }
            #[cfg(feature = "redis")]
            Publisher::Redis(c) => {
                let _: String = redis::cmd("XADD")
                    .arg(NAME)
                    .arg("*")
                    .arg("seq")
                    .arg(seq)
                    .arg("sent_ns")
                    .arg(sent)
                    .query_async(c)
                    .await?;
            }
            #[cfg(feature = "nats")]
            Publisher::Nats(js) => {
                js.publish(NAME, format!("{seq}:{sent}").into())
                    .await?
                    .await?;
            }
        }
        Ok(())
    }
}

#[cfg(feature = "liven")]
mod lv {
    use super::*;
    use liven::client::LivenClient;

    pub async fn subscribe(addr: &str) -> Result<BoxStream<'static, Result<u64>>> {
        let client = LivenClient::connect_with_auth_mode(addr, "bench", "none").await?;
        let stream = client.listen(NAME).await?;
        Ok(stream
            .map(|r| {
                let rec = r?;
                // Inserted objects are stored as JSON text (type tag 5).
                let v = match &rec.value {
                    liven::types::DataValue::String(s) => serde_json::from_str(s)?,
                    other => serde_json::to_value(other)?,
                };
                v.get("sent_ns")
                    .and_then(|x| x.as_u64())
                    .ok_or_else(|| anyhow::anyhow!("event without sent_ns: {v}"))
            })
            .boxed())
    }
}

#[cfg(feature = "postgres")]
mod pg {
    use super::*;
    use tokio_postgres::{AsyncMessage, NoTls};

    pub async fn setup(url: &str) -> Result<()> {
        let (client, conn) = tokio_postgres::connect(url, NoTls).await?;
        tokio::spawn(conn);
        client
            .batch_execute(
                "DROP TABLE IF EXISTS bench_events;
                 CREATE TABLE bench_events (seq bigint PRIMARY KEY, payload text NOT NULL);",
            )
            .await?;
        Ok(())
    }

    pub async fn subscribe(url: &str) -> Result<BoxStream<'static, Result<u64>>> {
        let (client, mut conn) = tokio_postgres::connect(url, NoTls).await?;
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        // Drive the connection and forward notifications.
        tokio::spawn(async move {
            let mut messages = futures::stream::poll_fn(move |cx| conn.poll_message(cx));
            while let Some(msg) = messages.next().await {
                match msg {
                    Ok(AsyncMessage::Notification(n)) => {
                        let sent = n
                            .payload()
                            .split_once(':')
                            .and_then(|(_, t)| t.parse::<u64>().ok());
                        if tx
                            .send(sent.ok_or_else(|| anyhow::anyhow!("bad payload")))
                            .is_err()
                        {
                            break;
                        }
                    }
                    Ok(_) => {}
                    Err(e) => {
                        let _ = tx.send(Err(e.into()));
                        break;
                    }
                }
            }
        });
        client.batch_execute("LISTEN bench_events").await?;
        // Keep the client alive for as long as the stream is read.
        let stream = channel_stream(rx).map(move |x| {
            let _keep = &client;
            x
        });
        Ok(stream.boxed())
    }
}

#[cfg(feature = "redis")]
mod rd {
    use super::*;
    use redis::AsyncCommands;
    use redis::streams::{StreamReadOptions, StreamReadReply};

    pub async fn setup(url: &str) -> Result<()> {
        let mut c = redis::Client::open(url)?
            .get_multiplexed_async_connection()
            .await?;
        let _: () = c.del(NAME).await?;
        Ok(())
    }

    pub async fn subscribe(url: &str) -> Result<BoxStream<'static, Result<u64>>> {
        // A dedicated connection: blocking reads would stall a shared one.
        let mut c = redis::Client::open(url)?
            .get_multiplexed_async_connection()
            .await?;
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            let mut last = "$".to_string();
            let opts = StreamReadOptions::default().block(0).count(1000);
            loop {
                let reply: redis::RedisResult<StreamReadReply> =
                    c.xread_options(&[NAME], &[last.as_str()], &opts).await;
                match reply {
                    Ok(r) => {
                        for key in r.keys {
                            for id in key.ids {
                                last = id.id.clone();
                                let sent: Option<u64> = id.get("sent_ns");
                                if tx
                                    .send(sent.ok_or_else(|| anyhow::anyhow!("no sent_ns")))
                                    .is_err()
                                {
                                    return;
                                }
                            }
                        }
                    }
                    Err(e) => {
                        let _ = tx.send(Err(e.into()));
                        return;
                    }
                }
            }
        });
        Ok(channel_stream(rx).boxed())
    }
}

/// A receiver as a `Stream`.
#[allow(dead_code)]
fn channel_stream<T: Send + 'static>(
    mut rx: tokio::sync::mpsc::UnboundedReceiver<T>,
) -> impl futures::Stream<Item = T> + Send {
    futures::stream::poll_fn(move |cx| rx.poll_recv(cx))
}

#[cfg(feature = "nats")]
mod nt {
    use super::*;
    use async_nats::jetstream::{self, consumer, stream};

    pub async fn setup(url: &str) -> Result<()> {
        let js = jetstream::new(async_nats::connect(url).await?);
        let _ = js.delete_stream(NAME).await;
        js.create_stream(stream::Config {
            name: NAME.to_string(),
            subjects: vec![NAME.to_string()],
            storage: stream::StorageType::File,
            ..Default::default()
        })
        .await?;
        Ok(())
    }

    pub async fn subscribe(url: &str) -> Result<BoxStream<'static, Result<u64>>> {
        let js = jetstream::new(async_nats::connect(url).await?);
        let stream = js.get_stream(NAME).await?;
        let consumer = stream
            .create_consumer(consumer::pull::OrderedConfig {
                deliver_policy: consumer::DeliverPolicy::New,
                ..Default::default()
            })
            .await?;
        let messages = consumer.messages().await?;
        Ok(messages
            .map(|m| {
                let m = m?;
                let s = std::str::from_utf8(&m.payload)?;
                s.split_once(':')
                    .and_then(|(_, t)| t.parse::<u64>().ok())
                    .ok_or_else(|| anyhow::anyhow!("bad payload {s}"))
            })
            .boxed())
    }
}
