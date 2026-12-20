# LivenDB benchmarks

Open, reproducible benchmarks comparing [LivenDB](https://github.com/livendb/liven)
with other databases. Every number published from this repository can be rerun
from it: the harness, the configs, the pinned versions and the raw results are
all here.

Results where LivenDB is slower are published too.

## Rules

Every run follows these rules. A change to them is a change to this README, in
a pull request.

1. **Same durability.** Every system acknowledges a write only after it is on
   disk: LivenDB `sync_mode = "always"`, SQLite WAL with `synchronous = FULL`,
   RocksDB `sync = true`, Postgres `fsync` and `synchronous_commit` on, Redis
   `appendfsync always`, NATS JetStream `sync_interval: always`.
2. **Like for like.** Embedded systems are compared with embedded systems;
   servers with servers. The `mode` column says which.
3. **Same index settings.** HNSW systems use M = 16, ef_construction = 128,
   ef_search = 64, and cosine distance.
4. **Pinned versions.** LivenDB by release tag, libraries by `Cargo.lock`,
   servers by image tag in `docker-compose.yml`.
5. **Same machine for every system in a result set.** The machine is recorded
   with the results.
6. **Warm-up first.** One unmeasured run, then `--runs` measured runs (default
   3). Each run is a row; report the median and the spread.
7. **Raw results are published,** as CSV, next to the machine description.
8. **Maintainers of the other systems are welcome to improve their system's
   configuration** by pull request, within these rules.

## Workloads

| # | Workload | Systems | Measures |
| --- | --- | --- | --- |
| 1 | Durable writes (embedded) | LivenDB, SQLite, RocksDB | Acknowledged writes/s and latency at 1, 8, 64 writers; 100 B, 1 KB, 10 KB values; disk used |
| 2 | Reads (embedded) | LivenDB, SQLite, RocksDB | Point lookups, 100-record range scans, point lookups during writes |
| 3 | Recall by meaning | LivenDB server, LivenDB embedded, pgvector, Qdrant | recall@10, query latency, multi-client throughput, load and index build time, first query after a restart |
| 4 | Live subscriptions | LivenDB, Postgres LISTEN/NOTIFY, Redis Streams, NATS JetStream | Write-to-subscriber latency at fixed rates with 1, 10, 100 subscribers; missing events |

Not yet included: LanceDB in workload 3.

## Running

Requirements: Rust 1.85+, a C/C++ toolchain and clang (RocksDB), Docker with
Compose for workloads 3 and 4, Python 3 with `h5py` and `numpy` for datasets.

On a fresh Ubuntu 24.04 machine, `./scripts/setup-ubuntu.sh` installs all of
these, builds the harness and records the machine in `results/machine.md`.

```sh
cargo build --release

# 1 and 2: embedded, no servers needed. Point --data-dir at the disk to measure.
./target/release/bench --data-dir /mnt/nvme/bench writes
./target/release/bench --data-dir /mnt/nvme/bench reads

# 3 and 4: start the servers.
docker compose up -d --build

python3 scripts/fetch_dataset.py dbpedia-openai-1000k-angular datasets/
./target/release/bench recall --dataset datasets/dbpedia-openai-1000k-angular \
    --restart-cmd "docker compose restart {system}"

./target/release/bench subscribe
```

Every command appends rows to `results/latest.csv` (`--out` to change it).
Options per workload: `./target/release/bench <workload> --help`.

Quick check that everything runs (small sizes, not for publishing):

```sh
./target/release/bench --runs 1 writes --records 2000 --writers 1,4 --value-bytes 100
./target/release/bench --runs 1 reads --records 5000 --ops 5000
./target/release/bench recall --systems liven-embedded --dataset synthetic:5000x64 --queries 100
```

Build only some systems with features, e.g.
`cargo build --release --no-default-features --features liven,sqlite`.

## Publishing a result set

1. Use a dedicated Linux machine (not a laptop, not a shared CI runner), with
   local NVMe and nothing else running.
2. Run every workload with `--out results/<YYYY-MM-DD>-<machine>/results.csv`.
3. Add `results/<YYYY-MM-DD>-<machine>/MACHINE.md` with: provider and instance
   type (or hardware), CPU, RAM, disk, filesystem, kernel, and the output of
   `git rev-parse HEAD` for this repository.
4. Open a pull request.

## What the numbers mean

- `ops_per_sec`: completed operations divided by wall time. For
  subscriptions, the publish rate actually achieved.
- `p50_us`, `p99_us`, `p999_us`, `max_us`: per-operation latency in
  microseconds. For subscriptions, from the moment an event is published to
  the moment a subscriber receives it.
- `extra`: workload-specific measures, such as `recall_at_k`, `build_secs`,
  `cold_first_query_ms`, `misses` and `missing_worst_subscriber`.

## Notes on fairness

- LivenDB's range scan (`page_cursor`) filters the stream rather than seeking
  an ordered index, so workload 2's scans measure that as it is.
- LivenDB's memory index is rebuilt from disk on the first query after a
  restart; `cold_first_query_ms` shows that cost.
- Workload 3 loads LivenDB through the query language (`.remember`) over eight
  connections, pgvector and Qdrant in batches of 500. Load time is reported
  separately from query results.

## License

Apache 2.0.
