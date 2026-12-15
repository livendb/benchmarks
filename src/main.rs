//! `bench`: open, reproducible benchmarks comparing LivenDB with other
//! databases. See README.md for the rules every run follows.

mod dataset;
mod stats;
mod systems {
    pub mod kv;
    pub mod pubsub;
    pub mod vector;
}
mod workloads {
    pub mod kv_workloads;
    pub mod recall;
    pub mod subscribe;
}

use std::path::PathBuf;

use anyhow::Result;
use clap::{Parser, Subcommand};

use stats::{ResultRow, append_csv};

#[derive(Parser)]
#[command(name = "bench", about = "Open benchmarks: LivenDB and other databases")]
struct Cli {
    /// CSV file results are appended to.
    #[arg(long, default_value = "results/latest.csv", global = true)]
    out: PathBuf,
    /// Scratch directory for embedded databases (use the disk being measured).
    #[arg(long, default_value = "bench-data", global = true)]
    data_dir: PathBuf,
    /// Measured repetitions of each configuration (after one warm-up run).
    #[arg(long, default_value_t = 3, global = true)]
    runs: usize,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// 1. Durable writes (embedded): liven, sqlite, rocksdb.
    Writes {
        #[arg(long, value_delimiter = ',', default_value = "liven,sqlite,rocksdb")]
        systems: Vec<String>,
        #[arg(long, default_value_t = 1_000_000)]
        records: u64,
        #[arg(long, value_delimiter = ',', default_value = "1,8,64")]
        writers: Vec<usize>,
        #[arg(long, value_delimiter = ',', default_value = "100,1024,10240")]
        value_bytes: Vec<usize>,
    },
    /// 2. Reads (embedded): point lookups, range scans, reads under writes.
    Reads {
        #[arg(long, value_delimiter = ',', default_value = "liven,sqlite,rocksdb")]
        systems: Vec<String>,
        #[arg(long, default_value_t = 1_000_000)]
        records: u64,
        #[arg(long, default_value_t = 8)]
        readers: usize,
        #[arg(long, default_value_t = 1_000_000)]
        ops: u64,
        #[arg(long, default_value_t = 1024)]
        value_bytes: usize,
        #[arg(long, default_value_t = 100)]
        scan_len: usize,
    },
    /// 3. Recall by meaning: liven (server), liven-embedded, pgvector, qdrant.
    Recall {
        #[arg(long, value_delimiter = ',', default_value = "liven,pgvector,qdrant")]
        systems: Vec<String>,
        /// A directory from scripts/fetch_dataset.py, or synthetic:<n>x<dim>.
        #[arg(long)]
        dataset: String,
        #[arg(long, default_value_t = 10)]
        k: usize,
        #[arg(long, default_value_t = 10_000)]
        queries: usize,
        #[arg(long, default_value_t = 8)]
        clients: usize,
        /// Restart command for server cold start, e.g. "docker compose restart {system}".
        /// `{system}` is replaced with the system name.
        #[arg(long)]
        restart_cmd: Option<String>,
        #[arg(long, default_value = "127.0.0.1:43121")]
        liven: String,
        #[arg(
            long,
            default_value = "host=127.0.0.1 port=5432 user=bench password=bench dbname=bench"
        )]
        postgres: String,
        #[arg(long, default_value = "http://127.0.0.1:6334")]
        qdrant: String,
    },
    /// 4. Live subscriptions: liven, postgres, redis, nats.
    Subscribe {
        #[arg(
            long,
            value_delimiter = ',',
            default_value = "liven,postgres,redis,nats"
        )]
        systems: Vec<String>,
        #[arg(long, value_delimiter = ',', default_value = "1000,10000,50000")]
        rate: Vec<u64>,
        #[arg(long, value_delimiter = ',', default_value = "1,10,100")]
        subscribers: Vec<usize>,
        #[arg(long, default_value_t = 16)]
        publishers: usize,
        #[arg(long, default_value_t = 30)]
        seconds: u64,
        #[arg(long, default_value = "127.0.0.1:43121")]
        liven: String,
        #[arg(
            long,
            default_value = "host=127.0.0.1 port=5432 user=bench password=bench dbname=bench"
        )]
        postgres: String,
        #[arg(long, default_value = "redis://127.0.0.1:6379")]
        redis: String,
        #[arg(long, default_value = "nats://127.0.0.1:4222")]
        nats: String,
    },
}

/// Run `f` once as a warm-up (discarded), then `runs` times, keeping every
/// measured row with its run number.
fn repeat<F>(runs: usize, mut f: F) -> Result<Vec<ResultRow>>
where
    F: FnMut() -> Result<Vec<ResultRow>>,
{
    f()?;
    let mut rows = Vec::new();
    for run in 1..=runs {
        for mut row in f()? {
            row.params = format!("{};run={run}", row.params);
            row.print();
            rows.push(row);
        }
    }
    Ok(rows)
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    std::fs::create_dir_all(&cli.data_dir)?;
    let mut rows = Vec::new();
    match cli.cmd {
        Cmd::Writes {
            systems,
            records,
            writers,
            value_bytes,
        } => {
            for size in &value_bytes {
                for w in &writers {
                    for s in &systems {
                        let dir = cli.data_dir.clone();
                        rows.extend(tokio::task::block_in_place(|| {
                            repeat(cli.runs, || {
                                Ok(vec![workloads::kv_workloads::writes(
                                    s, &dir, records, *w, *size,
                                )?])
                            })
                        })?);
                    }
                }
            }
        }
        Cmd::Reads {
            systems,
            records,
            readers,
            ops,
            value_bytes,
            scan_len,
        } => {
            for s in &systems {
                let dir = cli.data_dir.clone();
                rows.extend(tokio::task::block_in_place(|| {
                    repeat(cli.runs, || {
                        workloads::kv_workloads::reads(
                            s,
                            &dir,
                            records,
                            readers,
                            ops,
                            value_bytes,
                            scan_len,
                        )
                    })
                })?);
            }
        }
        Cmd::Recall {
            systems,
            dataset,
            k,
            queries,
            clients,
            restart_cmd,
            liven,
            postgres,
            qdrant,
        } => {
            let data = dataset::load(&dataset, queries)?;
            let ep = systems::vector::Endpoints {
                liven,
                postgres,
                qdrant,
                data_dir: cli.data_dir.clone(),
            };
            for s in &systems {
                let opts = workloads::recall::RecallOptions {
                    k,
                    clients,
                    restart_cmd: restart_cmd.as_ref().map(|c| c.replace("{system}", s)),
                };
                // Loading is slow, so recall runs once per system; repeat the
                // command for more runs.
                for mut row in workloads::recall::run(s, &ep, &data, &opts).await? {
                    row.params = format!("{};run=1", row.params);
                    row.print();
                    rows.push(row);
                }
            }
        }
        Cmd::Subscribe {
            systems,
            rate,
            subscribers,
            publishers,
            seconds,
            liven,
            postgres,
            redis,
            nats,
        } => {
            let ep = systems::pubsub::Endpoints {
                liven,
                postgres,
                redis,
                nats,
            };
            for s in &systems {
                for r in &rate {
                    for n in &subscribers {
                        let o = workloads::subscribe::SubscribeOptions {
                            rate: *r,
                            subscribers: *n,
                            publishers,
                            seconds,
                        };
                        workloads::subscribe::run(s, &ep, &o).await?; // warm-up
                        for run in 1..=cli.runs {
                            let mut row = workloads::subscribe::run(s, &ep, &o).await?;
                            row.params = format!("{};run={run}", row.params);
                            row.print();
                            rows.push(row);
                        }
                    }
                }
            }
        }
    }
    append_csv(&cli.out, &rows)?;
    println!("\n{} rows appended to {}", rows.len(), cli.out.display());
    Ok(())
}
