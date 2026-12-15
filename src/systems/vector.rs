//! Vector systems for the recall workload.
//!
//! HNSW systems use the same index parameters: M = 16, ef_construction = 128,
//! ef_search = 64 (LivenDB's defaults). Distance is cosine everywhere.

use anyhow::{Result, bail};

pub const SYSTEMS: &[&str] = &["liven", "liven-embedded", "pgvector", "qdrant"];

#[allow(async_fn_in_trait)]
pub trait VectorDb {
    /// "server" or "embedded".
    fn mode(&self) -> &'static str;
    /// Insert every vector; ids are their positions.
    async fn load(&mut self, vectors: &[Vec<f32>], dim: usize) -> Result<()>;
    /// Build the index after loading, where the system does that separately.
    async fn build(&mut self) -> Result<()> {
        Ok(())
    }
    /// Ids of the `k` nearest vectors, best first.
    async fn query(&mut self, v: &[f32], k: usize) -> Result<Vec<u64>>;
    /// Close and reopen (embedded systems), for the cold-start measurement.
    /// Server systems are restarted by `--restart-cmd` instead.
    async fn reopen(&mut self) -> Result<()> {
        Ok(())
    }
}

pub enum AnyVectorDb {
    #[cfg(feature = "liven")]
    Liven(liven_vec::LivenServer),
    #[cfg(feature = "liven")]
    LivenEmbedded(liven_vec::LivenEmbedded),
    #[cfg(feature = "pgvector")]
    Pgvector(pg_vec::Pgvector),
    #[cfg(feature = "qdrant")]
    Qdrant(qdrant_vec::QdrantDb),
}

macro_rules! dispatch {
    ($self:ident, $db:ident => $body:expr) => {
        match $self {
            #[cfg(feature = "liven")]
            AnyVectorDb::Liven($db) => $body,
            #[cfg(feature = "liven")]
            AnyVectorDb::LivenEmbedded($db) => $body,
            #[cfg(feature = "pgvector")]
            AnyVectorDb::Pgvector($db) => $body,
            #[cfg(feature = "qdrant")]
            AnyVectorDb::Qdrant($db) => $body,
        }
    };
}

impl AnyVectorDb {
    pub fn mode(&self) -> &'static str {
        dispatch!(self, db => db.mode())
    }
    pub async fn load(&mut self, vectors: &[Vec<f32>], dim: usize) -> Result<()> {
        dispatch!(self, db => db.load(vectors, dim).await)
    }
    pub async fn build(&mut self) -> Result<()> {
        dispatch!(self, db => db.build().await)
    }
    pub async fn query(&mut self, v: &[f32], k: usize) -> Result<Vec<u64>> {
        dispatch!(self, db => db.query(v, k).await)
    }
    pub async fn reopen(&mut self) -> Result<()> {
        dispatch!(self, db => db.reopen().await)
    }
}

pub struct Endpoints {
    pub liven: String,
    pub postgres: String,
    pub qdrant: String,
    pub data_dir: std::path::PathBuf,
}

pub async fn open(system: &str, ep: &Endpoints) -> Result<AnyVectorDb> {
    match system {
        #[cfg(feature = "liven")]
        "liven" => Ok(AnyVectorDb::Liven(
            liven_vec::LivenServer::connect(&ep.liven).await?,
        )),
        #[cfg(feature = "liven")]
        "liven-embedded" => Ok(AnyVectorDb::LivenEmbedded(liven_vec::LivenEmbedded::open(
            &ep.data_dir.join("liven-recall"),
        )?)),
        #[cfg(feature = "pgvector")]
        "pgvector" => Ok(AnyVectorDb::Pgvector(
            pg_vec::Pgvector::connect(&ep.postgres).await?,
        )),
        #[cfg(feature = "qdrant")]
        "qdrant" => Ok(AnyVectorDb::Qdrant(qdrant_vec::QdrantDb::connect(
            &ep.qdrant,
        )?)),
        other => bail!("unknown or not-built vector system '{other}' (known: {SYSTEMS:?})"),
    }
}

/// `[0.1,0.2,…]` as LivenDB query text.
#[cfg(feature = "liven")]
fn vector_literal(v: &[f32]) -> String {
    let parts: Vec<String> = v.iter().map(|x| format!("{x}")).collect();
    format!("[{}]", parts.join(","))
}

#[cfg(feature = "liven")]
mod liven_vec {
    use super::*;
    use anyhow::Context;
    use liven::client::LivenClient;
    use liven::memory::NewMemory;
    use std::path::{Path, PathBuf};

    const STREAM: &str = "memories";

    fn id_of(key: &str) -> Result<u64> {
        key.parse()
            .with_context(|| format!("unexpected memory id '{key}'"))
    }

    /// LivenDB server over the native protocol, using the query language:
    /// `.remember({...})` to load and `| recall([...], k)` to query.
    pub struct LivenServer {
        addr: String,
        client: LivenClient,
    }

    impl LivenServer {
        pub async fn connect(addr: &str) -> Result<Self> {
            Ok(Self {
                addr: addr.to_string(),
                client: LivenClient::connect_with_auth_mode(addr, "bench", "none").await?,
            })
        }

        /// Send query text as written. (`LivenClient::run` re-serialises a
        /// parsed `Query`, which can write small floats in exponent form.)
        async fn run(client: &mut LivenClient, q: &str) -> Result<Vec<liven::types::Record>> {
            Ok(client.query(q).await?)
        }
    }

    impl VectorDb for LivenServer {
        fn mode(&self) -> &'static str {
            "server"
        }
        async fn load(&mut self, vectors: &[Vec<f32>], _dim: usize) -> Result<()> {
            // Eight connections, like the other servers' batched loaders.
            let chunks: Vec<(usize, Vec<Vec<f32>>)> = vectors
                .chunks(vectors.len().div_ceil(8).max(1))
                .enumerate()
                .map(|(i, c)| (i * vectors.len().div_ceil(8).max(1), c.to_vec()))
                .collect();
            let mut tasks = Vec::new();
            for (offset, chunk) in chunks {
                let addr = self.addr.clone();
                tasks.push(tokio::spawn(async move {
                    let mut c = LivenClient::connect_with_auth_mode(&addr, "bench", "none").await?;
                    for (j, v) in chunk.iter().enumerate() {
                        let q = format!(
                            "from(\"{STREAM}\").remember({{\"id\": \"{}\", \"text\": \"v\", \"embedding\": {}}})",
                            offset + j,
                            vector_literal(v)
                        );
                        Self::run(&mut c, &q).await?;
                    }
                    anyhow::Ok(())
                }));
            }
            for t in tasks {
                t.await??;
            }
            Ok(())
        }
        async fn query(&mut self, v: &[f32], k: usize) -> Result<Vec<u64>> {
            let q = format!("from(\"{STREAM}\") | recall({}, {k})", vector_literal(v));
            Self::run(&mut self.client, &q)
                .await?
                .iter()
                .map(|r| id_of(&r.key.to_string()))
                .collect()
        }
        async fn reopen(&mut self) -> Result<()> {
            self.client = LivenClient::connect_with_auth_mode(&self.addr, "bench", "none").await?;
            Ok(())
        }
    }

    /// LivenDB as a library, through `MemoryStore`.
    pub struct LivenEmbedded {
        dir: PathBuf,
        db: Option<liven::Liven>,
    }

    impl LivenEmbedded {
        pub fn open(dir: &Path) -> Result<Self> {
            if dir.exists() {
                std::fs::remove_dir_all(dir)?;
            }
            std::fs::create_dir_all(dir)?;
            Ok(Self {
                dir: dir.to_path_buf(),
                db: Some(Self::open_db(dir)?),
            })
        }

        fn open_db(dir: &Path) -> Result<liven::Liven> {
            let config = liven::embed::LivenConfig {
                max_index_ram_mb: 8192,
                max_scan_results: usize::MAX,
                ..Default::default()
            };
            Ok(liven::Liven::open_with_config(dir, config)?)
        }

        fn store(&self) -> liven::memory::MemoryStore {
            self.db.as_ref().expect("open").memory_in(&[], STREAM)
        }
    }

    impl VectorDb for LivenEmbedded {
        fn mode(&self) -> &'static str {
            "embedded"
        }
        async fn load(&mut self, vectors: &[Vec<f32>], _dim: usize) -> Result<()> {
            let store = self.store();
            for (i, v) in vectors.iter().enumerate() {
                store.remember(NewMemory::new("v", v.clone()).id(i.to_string()))?;
            }
            Ok(())
        }
        async fn query(&mut self, v: &[f32], k: usize) -> Result<Vec<u64>> {
            self.store()
                .recall(v, k)?
                .iter()
                .map(|r| id_of(&r.memory.id))
                .collect()
        }
        async fn reopen(&mut self) -> Result<()> {
            self.db = None;
            self.db = Some(Self::open_db(&self.dir)?);
            Ok(())
        }
    }
}

#[cfg(feature = "pgvector")]
mod pg_vec {
    use super::*;
    use pgvector::Vector;
    use tokio_postgres::{Client, NoTls};

    pub struct Pgvector {
        client: Client,
    }

    impl Pgvector {
        pub async fn connect(url: &str) -> Result<Self> {
            let (client, conn) = tokio_postgres::connect(url, NoTls).await?;
            tokio::spawn(conn);
            Ok(Self { client })
        }
    }

    impl VectorDb for Pgvector {
        fn mode(&self) -> &'static str {
            "server"
        }
        async fn load(&mut self, vectors: &[Vec<f32>], dim: usize) -> Result<()> {
            self.client
                .batch_execute(&format!(
                    "CREATE EXTENSION IF NOT EXISTS vector;
                     DROP TABLE IF EXISTS items;
                     CREATE TABLE items (id bigint PRIMARY KEY, embedding vector({dim}));"
                ))
                .await?;
            let stmt = self
                .client
                .prepare("INSERT INTO items (id, embedding) SELECT * FROM UNNEST($1::bigint[], $2::vector[])")
                .await?;
            for (c, chunk) in vectors.chunks(500).enumerate() {
                let ids: Vec<i64> = (0..chunk.len()).map(|j| (c * 500 + j) as i64).collect();
                let vecs: Vec<Vector> = chunk.iter().map(|v| Vector::from(v.clone())).collect();
                self.client.execute(&stmt, &[&ids, &vecs]).await?;
            }
            Ok(())
        }
        async fn build(&mut self) -> Result<()> {
            self.client
                .batch_execute(
                    "CREATE INDEX ON items USING hnsw (embedding vector_cosine_ops)
                     WITH (m = 16, ef_construction = 128);",
                )
                .await?;
            Ok(())
        }
        async fn query(&mut self, v: &[f32], k: usize) -> Result<Vec<u64>> {
            self.client.batch_execute("SET hnsw.ef_search = 64").await?;
            let rows = self
                .client
                .query(
                    "SELECT id FROM items ORDER BY embedding <=> $1 LIMIT $2",
                    &[&Vector::from(v.to_vec()), &(k as i64)],
                )
                .await?;
            Ok(rows.iter().map(|r| r.get::<_, i64>(0) as u64).collect())
        }
    }
}

#[cfg(feature = "qdrant")]
mod qdrant_vec {
    use super::*;
    use qdrant_client::Qdrant;
    use qdrant_client::qdrant::{
        CreateCollectionBuilder, Distance, HnswConfigDiffBuilder, PointStruct, SearchParamsBuilder,
        SearchPointsBuilder, UpsertPointsBuilder, VectorParamsBuilder, point_id::PointIdOptions,
    };

    const COLLECTION: &str = "bench";

    pub struct QdrantDb {
        client: Qdrant,
    }

    impl QdrantDb {
        pub fn connect(url: &str) -> Result<Self> {
            Ok(Self {
                client: Qdrant::from_url(url).build()?,
            })
        }
    }

    impl VectorDb for QdrantDb {
        fn mode(&self) -> &'static str {
            "server"
        }
        async fn load(&mut self, vectors: &[Vec<f32>], dim: usize) -> Result<()> {
            let _ = self.client.delete_collection(COLLECTION).await;
            self.client
                .create_collection(
                    CreateCollectionBuilder::new(COLLECTION)
                        .vectors_config(VectorParamsBuilder::new(dim as u64, Distance::Cosine))
                        .hnsw_config(HnswConfigDiffBuilder::default().m(16).ef_construct(128)),
                )
                .await?;
            for (c, chunk) in vectors.chunks(500).enumerate() {
                let points: Vec<PointStruct> = chunk
                    .iter()
                    .enumerate()
                    .map(|(j, v)| {
                        PointStruct::new(
                            (c * 500 + j) as u64,
                            v.clone(),
                            qdrant_client::Payload::new(),
                        )
                    })
                    .collect();
                self.client
                    .upsert_points(UpsertPointsBuilder::new(COLLECTION, points).wait(true))
                    .await?;
            }
            Ok(())
        }
        async fn build(&mut self) -> Result<()> {
            // Qdrant indexes in the background; wait until every point is indexed.
            loop {
                let info = self.client.collection_info(COLLECTION).await?;
                let r = info.result.unwrap_or_default();
                if r.status == qdrant_client::qdrant::CollectionStatus::Green as i32 {
                    return Ok(());
                }
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            }
        }
        async fn query(&mut self, v: &[f32], k: usize) -> Result<Vec<u64>> {
            let res = self
                .client
                .search_points(
                    SearchPointsBuilder::new(COLLECTION, v.to_vec(), k as u64)
                        .params(SearchParamsBuilder::default().hnsw_ef(64)),
                )
                .await?;
            Ok(res
                .result
                .iter()
                .filter_map(|p| match p.id.as_ref()?.point_id_options.as_ref()? {
                    PointIdOptions::Num(n) => Some(*n),
                    PointIdOptions::Uuid(_) => None,
                })
                .collect())
        }
    }
}
