//! Embedded key-value systems for the writes and reads workloads.
//!
//! Every system stores the same bytes (a small JSON object) and acknowledges a
//! write only after it is on disk: LivenDB `sync_mode = "always"` (its default),
//! SQLite WAL with `synchronous = FULL`, RocksDB `WriteOptions::set_sync(true)`.

use std::path::Path;

use anyhow::{Result, bail};

/// A per-thread handle to an open database.
pub trait KvHandle: Send {
    /// Durable single-record write of a new key.
    fn put(&mut self, key: &str, value: &str) -> Result<()>;
    /// Bulk load used to prepare data; not measured.
    fn load(&mut self, items: &[(String, String)]) -> Result<()>;
    /// Point lookup; returns whether the key was found.
    fn get(&mut self, key: &str) -> Result<bool>;
    /// Up to `n` records with keys after `start`, in key order; returns the count.
    fn scan(&mut self, start: &str, n: usize) -> Result<usize>;
}

/// An open database that hands out per-thread handles.
pub trait Kv: Send + Sync {
    fn handle(&self) -> Result<Box<dyn KvHandle>>;
}

pub const SYSTEMS: &[&str] = &["liven", "sqlite", "rocksdb"];

pub fn open(system: &str, dir: &Path) -> Result<Box<dyn Kv>> {
    std::fs::create_dir_all(dir)?;
    match system {
        #[cfg(feature = "liven")]
        "liven" => Ok(Box::new(liven_kv::LivenKv::open(dir)?)),
        #[cfg(feature = "sqlite")]
        "sqlite" => Ok(Box::new(sqlite_kv::SqliteKv::open(dir)?)),
        #[cfg(feature = "rocksdb")]
        "rocksdb" => Ok(Box::new(rocks_kv::RocksKv::open(dir)?)),
        other => bail!(
            "unknown or not-built key-value system '{other}' (built: {SYSTEMS:?} if their features are on)"
        ),
    }
}

const STREAM: &str = "bench";

#[cfg(feature = "liven")]
mod liven_kv {
    use super::*;
    use std::sync::Arc;

    pub struct LivenKv {
        db: Arc<liven::Liven>,
    }

    impl LivenKv {
        pub fn open(dir: &Path) -> Result<Self> {
            // Embedded defaults: sync_mode "always" (fsync before acknowledging),
            // integrity on, encryption off. Allow every record of a large run to
            // stay in the index.
            let config = liven::embed::LivenConfig {
                max_index_ram_mb: 8192,
                max_scan_results: usize::MAX,
                ..Default::default()
            };
            Ok(Self {
                db: Arc::new(liven::Liven::open_with_config(dir, config)?),
            })
        }
    }

    impl Kv for LivenKv {
        fn handle(&self) -> Result<Box<dyn KvHandle>> {
            Ok(Box::new(LivenHandle {
                db: Arc::clone(&self.db),
            }))
        }
    }

    struct LivenHandle {
        db: Arc<liven::Liven>,
    }

    fn json(value: &str) -> Result<serde_json::Value> {
        Ok(serde_json::from_str(value)?)
    }

    impl KvHandle for LivenHandle {
        fn put(&mut self, key: &str, value: &str) -> Result<()> {
            self.db.insert(STREAM, key, json(value)?)?;
            Ok(())
        }
        fn load(&mut self, items: &[(String, String)]) -> Result<()> {
            let batch = items
                .iter()
                .map(|(k, v)| Ok((k.clone(), json(v)?)))
                .collect::<Result<Vec<_>>>()?;
            self.db.insert_many(STREAM, batch)?;
            Ok(())
        }
        fn get(&mut self, key: &str) -> Result<bool> {
            Ok(!self.db.get(STREAM, key)?.is_empty())
        }
        fn scan(&mut self, start: &str, n: usize) -> Result<usize> {
            Ok(self.db.page_cursor(STREAM, start, n)?.len())
        }
    }
}

#[cfg(feature = "sqlite")]
mod sqlite_kv {
    use super::*;
    use rusqlite::{Connection, OptionalExtension, params};
    use std::path::PathBuf;

    pub struct SqliteKv {
        path: PathBuf,
    }

    impl SqliteKv {
        pub fn open(dir: &Path) -> Result<Self> {
            let path = dir.join("bench.sqlite");
            let conn = connect(&path)?;
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT NOT NULL) WITHOUT ROWID;",
            )?;
            Ok(Self { path })
        }
    }

    fn connect(path: &Path) -> Result<Connection> {
        let conn = Connection::open(path)?;
        // WAL + FULL: a commit returns only after the WAL is fsynced.
        conn.execute_batch(
            "PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA busy_timeout = 60000;",
        )?;
        Ok(conn)
    }

    impl Kv for SqliteKv {
        fn handle(&self) -> Result<Box<dyn KvHandle>> {
            Ok(Box::new(SqliteHandle {
                conn: connect(&self.path)?,
            }))
        }
    }

    struct SqliteHandle {
        conn: Connection,
    }

    impl KvHandle for SqliteHandle {
        fn put(&mut self, key: &str, value: &str) -> Result<()> {
            self.conn
                .prepare_cached("INSERT INTO kv (k, v) VALUES (?1, ?2)")?
                .execute(params![key, value])?;
            Ok(())
        }
        fn load(&mut self, items: &[(String, String)]) -> Result<()> {
            let tx = self.conn.transaction()?;
            {
                let mut stmt = tx.prepare_cached("INSERT INTO kv (k, v) VALUES (?1, ?2)")?;
                for (k, v) in items {
                    stmt.execute(params![k, v])?;
                }
            }
            tx.commit()?;
            Ok(())
        }
        fn get(&mut self, key: &str) -> Result<bool> {
            let v: Option<String> = self
                .conn
                .prepare_cached("SELECT v FROM kv WHERE k = ?1")?
                .query_row(params![key], |r| r.get(0))
                .optional()?;
            Ok(v.is_some())
        }
        fn scan(&mut self, start: &str, n: usize) -> Result<usize> {
            let mut stmt = self
                .conn
                .prepare_cached("SELECT k, v FROM kv WHERE k > ?1 ORDER BY k LIMIT ?2")?;
            let mut rows = stmt.query(params![start, n as i64])?;
            let mut count = 0;
            while let Some(row) = rows.next()? {
                let _v: String = row.get(1)?;
                count += 1;
            }
            Ok(count)
        }
    }
}

#[cfg(feature = "rocksdb")]
mod rocks_kv {
    use super::*;
    use rocksdb::{DB, Direction, IteratorMode, Options, WriteBatch, WriteOptions};
    use std::sync::Arc;

    pub struct RocksKv {
        db: Arc<DB>,
    }

    impl RocksKv {
        pub fn open(dir: &Path) -> Result<Self> {
            let mut opts = Options::default();
            opts.create_if_missing(true);
            Ok(Self {
                db: Arc::new(DB::open(&opts, dir.join("rocks"))?),
            })
        }
    }

    impl Kv for RocksKv {
        fn handle(&self) -> Result<Box<dyn KvHandle>> {
            let mut sync = WriteOptions::default();
            sync.set_sync(true);
            Ok(Box::new(RocksHandle {
                db: Arc::clone(&self.db),
                sync,
            }))
        }
    }

    struct RocksHandle {
        db: Arc<DB>,
        sync: WriteOptions,
    }

    impl KvHandle for RocksHandle {
        fn put(&mut self, key: &str, value: &str) -> Result<()> {
            self.db.put_opt(key, value, &self.sync)?;
            Ok(())
        }
        fn load(&mut self, items: &[(String, String)]) -> Result<()> {
            let mut batch = WriteBatch::default();
            for (k, v) in items {
                batch.put(k, v);
            }
            self.db.write_opt(batch, &self.sync)?;
            Ok(())
        }
        fn get(&mut self, key: &str) -> Result<bool> {
            Ok(self.db.get_pinned(key)?.is_some())
        }
        fn scan(&mut self, start: &str, n: usize) -> Result<usize> {
            let iter = self
                .db
                .iterator(IteratorMode::From(start.as_bytes(), Direction::Forward));
            let mut count = 0;
            for item in iter {
                let (k, _v) = item?;
                if k.as_ref() == start.as_bytes() {
                    continue;
                }
                count += 1;
                if count == n {
                    break;
                }
            }
            Ok(count)
        }
    }
}
