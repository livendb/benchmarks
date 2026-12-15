//! Vector datasets for the recall workload.
//!
//! Files use the simple `.fbin` / `.ibin` layout produced by
//! `scripts/fetch_dataset.py`: a little-endian `u32` row count, a `u32` row
//! width, then the rows (`f32` vectors or `u32` neighbour ids).
//!
//! `synthetic:<n>x<dim>` generates clustered vectors and computes exact
//! neighbours by brute force; it is for smoke runs, not published results.

use std::fs::File;
use std::io::{BufReader, Read};
use std::path::Path;

use anyhow::{Context, Result, bail};
use rand::{Rng, SeedableRng};

pub struct Dataset {
    pub name: String,
    pub dim: usize,
    pub train: Vec<Vec<f32>>,
    pub queries: Vec<Vec<f32>>,
    /// Exact nearest neighbours (by cosine) of each query, best first.
    pub truth: Vec<Vec<u32>>,
}

pub fn load(spec: &str, max_queries: usize) -> Result<Dataset> {
    if let Some(shape) = spec.strip_prefix("synthetic:") {
        let (n, d) = shape
            .split_once('x')
            .context("synthetic dataset spec is synthetic:<n>x<dim>")?;
        return Ok(synthetic(n.parse()?, d.parse()?, max_queries.min(1000)));
    }
    let dir = Path::new(spec);
    let train = read_fbin(&dir.join("train.fbin"))?;
    let mut queries = read_fbin(&dir.join("test.fbin"))?;
    let mut truth = read_ibin(&dir.join("neighbors.ibin"))?;
    queries.truncate(max_queries);
    truth.truncate(max_queries);
    let dim = train.first().map(|v| v.len()).unwrap_or(0);
    if queries.iter().any(|q| q.len() != dim) {
        bail!("queries and train vectors have different dimensions");
    }
    Ok(Dataset {
        name: dir
            .file_name()
            .map(|s| s.to_string_lossy().into_owned())
            .unwrap_or_default(),
        dim,
        train,
        queries,
        truth,
    })
}

fn header(r: &mut impl Read) -> Result<(usize, usize)> {
    let mut b = [0u8; 8];
    r.read_exact(&mut b)?;
    Ok((
        u32::from_le_bytes(b[0..4].try_into()?) as usize,
        u32::from_le_bytes(b[4..8].try_into()?) as usize,
    ))
}

fn read_fbin(path: &Path) -> Result<Vec<Vec<f32>>> {
    let mut r = BufReader::new(File::open(path).with_context(|| path.display().to_string())?);
    let (n, d) = header(&mut r)?;
    let mut buf = vec![0u8; d * 4];
    (0..n)
        .map(|_| {
            r.read_exact(&mut buf)?;
            Ok(buf
                .chunks_exact(4)
                .map(|c| f32::from_le_bytes(c.try_into().unwrap()))
                .collect())
        })
        .collect()
}

fn read_ibin(path: &Path) -> Result<Vec<Vec<u32>>> {
    let mut r = BufReader::new(File::open(path).with_context(|| path.display().to_string())?);
    let (n, d) = header(&mut r)?;
    let mut buf = vec![0u8; d * 4];
    (0..n)
        .map(|_| {
            r.read_exact(&mut buf)?;
            Ok(buf
                .chunks_exact(4)
                .map(|c| u32::from_le_bytes(c.try_into().unwrap()))
                .collect())
        })
        .collect()
}

fn normalize(v: &mut [f32]) {
    let n = v.iter().map(|x| x * x).sum::<f32>().sqrt();
    if n > 0.0 {
        v.iter_mut().for_each(|x| *x /= n);
    }
}

fn synthetic(n: usize, dim: usize, queries: usize) -> Dataset {
    let mut rng = rand::rngs::StdRng::seed_from_u64(42);
    let clusters: Vec<Vec<f32>> = (0..64)
        .map(|_| (0..dim).map(|_| rng.gen_range(-1.0..1.0)).collect())
        .collect();
    let point = |rng: &mut rand::rngs::StdRng| {
        let c = &clusters[rng.gen_range(0..clusters.len())];
        let mut v: Vec<f32> = c.iter().map(|x| x + rng.gen_range(-0.3..0.3)).collect();
        normalize(&mut v);
        v
    };
    let train: Vec<Vec<f32>> = (0..n).map(|_| point(&mut rng)).collect();
    let queries: Vec<Vec<f32>> = (0..queries).map(|_| point(&mut rng)).collect();
    let truth = queries
        .iter()
        .map(|q| {
            let mut scored: Vec<(f32, u32)> = train
                .iter()
                .enumerate()
                .map(|(i, v)| (q.iter().zip(v).map(|(a, b)| a * b).sum::<f32>(), i as u32))
                .collect();
            scored.sort_by(|a, b| b.0.total_cmp(&a.0));
            scored.into_iter().take(100).map(|(_, i)| i).collect()
        })
        .collect();
    Dataset {
        name: format!("synthetic-{n}x{dim}"),
        dim,
        train,
        queries,
        truth,
    }
}

/// Fraction of the true top `k` found in `got`.
pub fn recall_at(k: usize, got: &[u64], truth: &[u32]) -> f64 {
    let want: std::collections::HashSet<u64> = truth.iter().take(k).map(|&i| i as u64).collect();
    got.iter().take(k).filter(|i| want.contains(i)).count() as f64 / k as f64
}
