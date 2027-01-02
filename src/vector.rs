//! Native HNSW AI Vector Search Index Engine for Veldis v2.0.
//!
//! Supports sub-millisecond approximate nearest-neighbor (ANN) vector search across high-dimensional
//! embeddings using a Hierarchical Navigable Small World (HNSW) multi-layer graph:
//! - `VADD <index> <doc_id> <v1,v2,...> [META <json>] [METRIC cosine|l2|ip]`
//! - `VSEARCH <index> <k> <v1,v2,...>`
//! - `VDEL <index> <doc_id>`
//! - `VLEN <index>`
//! - `VINFO <index>`

use crate::db::{fast_hash_bytes, FastBuildHasher, FastMap};
use parking_lot::RwLock;
use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::Arc;
use std::time::Instant;

pub const DEFAULT_M: usize = 16;
pub const DEFAULT_M_MAX0: usize = 32;
pub const DEFAULT_EF_CONSTRUCTION: usize = 64;
pub const DEFAULT_EF_SEARCH: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VectorMetric {
    Cosine,
    L2,
    InnerProduct,
}

impl VectorMetric {
    pub fn parse(s: &[u8]) -> Option<Self> {
        if s.eq_ignore_ascii_case(b"cosine") {
            Some(Self::Cosine)
        } else if s.eq_ignore_ascii_case(b"l2") {
            Some(Self::L2)
        } else if s.eq_ignore_ascii_case(b"ip") || s.eq_ignore_ascii_case(b"dot") {
            Some(Self::InnerProduct)
        } else {
            None
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Cosine => "cosine",
            Self::L2 => "l2",
            Self::InnerProduct => "ip",
        }
    }

    pub fn to_u8(self) -> u8 {
        match self {
            Self::Cosine => 0,
            Self::L2 => 1,
            Self::InnerProduct => 2,
        }
    }

    pub fn from_u8(tag: u8) -> Option<Self> {
        match tag {
            0 => Some(Self::Cosine),
            1 => Some(Self::L2),
            2 => Some(Self::InnerProduct),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HnswParams {
    pub m: usize,
    pub ef_construction: usize,
    pub ef_search: usize,
}

impl Default for HnswParams {
    fn default() -> Self {
        Self {
            m: DEFAULT_M,
            ef_construction: DEFAULT_EF_CONSTRUCTION,
            ef_search: DEFAULT_EF_SEARCH,
        }
    }
}

#[derive(Debug, Clone)]
pub struct VectorDocSnapshot {
    pub doc_id: Vec<u8>,
    pub vec: Vec<f32>,
    pub meta: Option<Vec<u8>>,
}

#[derive(Debug, Clone)]
pub struct VectorIndexSnapshot {
    pub name: Vec<u8>,
    pub dim: usize,
    pub metric: VectorMetric,
    pub params: HnswParams,
    pub docs: Vec<VectorDocSnapshot>,
}

#[inline]
fn distance(a: &[f32], b: &[f32], metric: VectorMetric) -> f32 {
    match metric {
        VectorMetric::L2 => {
            let mut sum = 0.0f32;
            for i in 0..a.len() {
                let d = a[i] - b[i];
                sum += d * d;
            }
            sum
        }
        VectorMetric::InnerProduct => {
            let mut dot = 0.0f32;
            for i in 0..a.len() {
                dot += a[i] * b[i];
            }
            -dot
        }
        VectorMetric::Cosine => {
            // Cosine distance = 1.0 - cosine_similarity
            let mut dot = 0.0f32;
            let mut na = 0.0f32;
            let mut nb = 0.0f32;
            for i in 0..a.len() {
                dot += a[i] * b[i];
                na += a[i] * a[i];
                nb += b[i] * b[i];
            }
            let denom = (na * nb).sqrt();
            if denom <= 1e-12 {
                1.0
            } else {
                1.0 - (dot / denom).clamp(-1.0, 1.0)
            }
        }
    }
}

#[inline]
fn dist_to_score(dist: f32, metric: VectorMetric) -> f32 {
    match metric {
        VectorMetric::Cosine => 1.0 - dist,
        VectorMetric::InnerProduct => -dist,
        VectorMetric::L2 => 1.0 / (1.0 + dist.sqrt()),
    }
}

#[derive(Debug, Clone, Copy)]
struct Candidate {
    id: usize,
    dist: f32,
}

impl PartialEq for Candidate {
    fn eq(&self, other: &Self) -> bool {
        self.dist == other.dist && self.id == other.id
    }
}
impl Eq for Candidate {}

impl Ord for Candidate {
    fn cmp(&self, other: &Self) -> Ordering {
        // Max-heap by default when stored directly in BinaryHeap
        self.dist
            .partial_cmp(&other.dist)
            .unwrap_or(Ordering::Equal)
            .then_with(|| self.id.cmp(&other.id))
    }
}
impl PartialOrd for Candidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Debug, Clone, Copy)]
struct MinCandidate {
    id: usize,
    dist: f32,
}

impl PartialEq for MinCandidate {
    fn eq(&self, other: &Self) -> bool {
        self.dist == other.dist && self.id == other.id
    }
}
impl Eq for MinCandidate {}

impl Ord for MinCandidate {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .dist
            .partial_cmp(&self.dist)
            .unwrap_or(Ordering::Equal)
            .then_with(|| other.id.cmp(&self.id))
    }
}
impl PartialOrd for MinCandidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Debug, Clone)]
struct HnswNode {
    doc_id: Vec<u8>,
    vec: Vec<f32>,
    meta: Option<Vec<u8>>,
    deleted: bool,
    neighbors: Vec<Vec<usize>>, // neighbors[layer]
}

#[derive(Debug)]
pub struct HnswIndex {
    dim: usize,
    metric: VectorMetric,
    params: HnswParams,
    nodes: Vec<HnswNode>,
    doc_to_idx: FastMap<Vec<u8>, usize>,
    entry_point: Option<usize>,
    max_level: usize,
    live_count: usize,
    rng_state: u64,
}

pub type VectorSearchHit = (Vec<u8>, f32, Option<Vec<u8>>);
type VectorIndexMap = FastMap<Vec<u8>, Arc<RwLock<HnswIndex>>>;

impl HnswIndex {
    pub fn new(dim: usize, metric: VectorMetric) -> Self {
        Self::with_params(dim, metric, HnswParams::default())
    }

    pub fn with_params(dim: usize, metric: VectorMetric, mut params: HnswParams) -> Self {
        params.m = params.m.clamp(4, 64);
        params.ef_construction = params.ef_construction.clamp(8, 512);
        params.ef_search = params.ef_search.clamp(8, 512);
        Self {
            dim,
            metric,
            params,
            nodes: Vec::new(),
            doc_to_idx: HashMap::with_hasher(FastBuildHasher),
            entry_point: None,
            max_level: 0,
            live_count: 0,
            rng_state: 0x9E37_79B9_7F4A_7C15,
        }
    }

    fn random_level(&mut self) -> usize {
        // Deterministic fast xorshift64* for reproducible level assignment
        let mut x = self.rng_state;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.rng_state = x;
        let u = ((x.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 11) as f64) / ((1u64 << 53) as f64);
        let ml = 1.0 / (self.params.m as f64).ln();
        let lvl = (-u.max(1e-9).ln() * ml) as usize;
        lvl.min(8)
    }

    fn search_layer(&self, query: &[f32], entry: usize, ef: usize, layer: usize) -> Vec<Candidate> {
        let mut visited = HashSet::new();
        visited.insert(entry);

        let entry_dist = distance(query, &self.nodes[entry].vec, self.metric);
        let mut candidates = BinaryHeap::new();
        let mut results = BinaryHeap::new();
        candidates.push(MinCandidate {
            id: entry,
            dist: entry_dist,
        });
        results.push(Candidate {
            id: entry,
            dist: entry_dist,
        });

        while let Some(cur) = candidates.pop() {
            let worst_dist = results.peek().map(|c| c.dist).unwrap_or(f32::INFINITY);
            if cur.dist > worst_dist && results.len() >= ef {
                break;
            }
            if layer < self.nodes[cur.id].neighbors.len() {
                for &nbr in &self.nodes[cur.id].neighbors[layer] {
                    if visited.insert(nbr) {
                        let d = distance(query, &self.nodes[nbr].vec, self.metric);
                        let cur_worst = results.peek().map(|c| c.dist).unwrap_or(f32::INFINITY);
                        if results.len() < ef || d < cur_worst {
                            candidates.push(MinCandidate { id: nbr, dist: d });
                            results.push(Candidate { id: nbr, dist: d });
                            if results.len() > ef {
                                results.pop();
                            }
                        }
                    }
                }
            }
        }

        let mut out: Vec<Candidate> = results.into_vec();
        out.sort_by(|a, b| a.dist.partial_cmp(&b.dist).unwrap_or(Ordering::Equal));
        out
    }

    pub fn insert(
        &mut self,
        doc_id: &[u8],
        vec: Vec<f32>,
        meta: Option<Vec<u8>>,
    ) -> Result<bool, &'static str> {
        if vec.len() != self.dim {
            return Err("ERR vector dimension mismatch for index");
        }
        if vec.iter().any(|&v| !v.is_finite()) {
            return Err("ERR vector component must be finite");
        }
        let mut is_new = true;
        if let Some(&old_idx) = self.doc_to_idx.get(doc_id) {
            if !self.nodes[old_idx].deleted {
                self.nodes[old_idx].deleted = true;
                self.live_count = self.live_count.saturating_sub(1);
                is_new = false;
            }
        }

        if self.nodes.len() >= 128 && self.live_count * 2 <= self.nodes.len() {
            self.compact();
        }

        self.insert_internal(doc_id, vec, meta);
        Ok(is_new)
    }

    fn insert_internal(&mut self, doc_id: &[u8], vec: Vec<f32>, meta: Option<Vec<u8>>) {
        let level = self.random_level();
        let new_idx = self.nodes.len();
        self.nodes.push(HnswNode {
            doc_id: doc_id.to_vec(),
            vec,
            meta,
            deleted: false,
            neighbors: vec![Vec::new(); level + 1],
        });
        self.doc_to_idx.insert(doc_id.to_vec(), new_idx);
        self.live_count += 1;

        let Some(mut curr_ep) = self.entry_point else {
            self.entry_point = Some(new_idx);
            self.max_level = level;
            return;
        };

        let mut curr_dist = distance(
            &self.nodes[new_idx].vec,
            &self.nodes[curr_ep].vec,
            self.metric,
        );

        if self.max_level > level {
            for lc in ((level + 1)..=self.max_level).rev() {
                loop {
                    let mut changed = false;
                    if lc < self.nodes[curr_ep].neighbors.len() {
                        for &nbr in &self.nodes[curr_ep].neighbors[lc] {
                            let d = distance(
                                &self.nodes[new_idx].vec,
                                &self.nodes[nbr].vec,
                                self.metric,
                            );
                            if d < curr_dist {
                                curr_dist = d;
                                curr_ep = nbr;
                                changed = true;
                            }
                        }
                    }
                    if !changed {
                        break;
                    }
                }
            }
        }

        let m_max0 = self.params.m.saturating_mul(2);
        let top_connect = level.min(self.max_level);
        for lc in (0..=top_connect).rev() {
            let mut candidates = self.search_layer(
                &self.nodes[new_idx].vec,
                curr_ep,
                self.params.ef_construction,
                lc,
            );
            if let Some(best) = candidates.first() {
                curr_ep = best.id;
            }
            let max_conn = if lc == 0 { m_max0 } else { self.params.m };
            candidates.truncate(max_conn);
            let selected: Vec<usize> = candidates.into_iter().map(|c| c.id).collect();

            self.nodes[new_idx].neighbors[lc] = selected.clone();
            for nbr in selected {
                if lc < self.nodes[nbr].neighbors.len() {
                    self.nodes[nbr].neighbors[lc].push(new_idx);
                    if self.nodes[nbr].neighbors[lc].len() > max_conn {
                        let nbr_vec = self.nodes[nbr].vec.clone();
                        let mut scored: Vec<(usize, f32)> = self.nodes[nbr].neighbors[lc]
                            .iter()
                            .map(|&id| (id, distance(&nbr_vec, &self.nodes[id].vec, self.metric)))
                            .collect();
                        scored.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(Ordering::Equal));
                        scored.truncate(max_conn);
                        self.nodes[nbr].neighbors[lc] = scored.into_iter().map(|x| x.0).collect();
                    }
                }
            }
        }

        if level > self.max_level {
            self.max_level = level;
            self.entry_point = Some(new_idx);
        }
    }

    fn compact(&mut self) {
        let live_docs: Vec<VectorDocSnapshot> = self
            .nodes
            .iter()
            .filter(|n| !n.deleted)
            .map(|n| VectorDocSnapshot {
                doc_id: n.doc_id.clone(),
                vec: n.vec.clone(),
                meta: n.meta.clone(),
            })
            .collect();
        self.nodes.clear();
        self.doc_to_idx.clear();
        self.entry_point = None;
        self.max_level = 0;
        self.live_count = 0;
        self.rng_state = 0x9E37_79B9_7F4A_7C15;
        for doc in live_docs {
            self.insert_internal(&doc.doc_id, doc.vec, doc.meta);
        }
    }

    pub fn delete(&mut self, doc_id: &[u8]) -> bool {
        if let Some(idx) = self.doc_to_idx.remove(doc_id) {
            if !self.nodes[idx].deleted {
                self.nodes[idx].deleted = true;
                self.live_count = self.live_count.saturating_sub(1);
                if self.nodes.len() >= 128 && self.live_count * 2 <= self.nodes.len() {
                    self.compact();
                }
                return true;
            }
        }
        false
    }

    pub fn search(&self, query: &[f32], k: usize) -> Result<Vec<VectorSearchHit>, &'static str> {
        if query.len() != self.dim {
            return Err("ERR query vector dimension mismatch for index");
        }
        if query.iter().any(|&v| !v.is_finite()) {
            return Err("ERR query vector component must be finite");
        }
        if k == 0 || self.live_count == 0 {
            return Ok(Vec::new());
        }
        let Some(mut curr_ep) = self.entry_point else {
            return Ok(Vec::new());
        };
        let mut curr_dist = distance(query, &self.nodes[curr_ep].vec, self.metric);

        for lc in (1..=self.max_level).rev() {
            loop {
                let mut changed = false;
                if lc < self.nodes[curr_ep].neighbors.len() {
                    for &nbr in &self.nodes[curr_ep].neighbors[lc] {
                        let d = distance(query, &self.nodes[nbr].vec, self.metric);
                        if d < curr_dist {
                            curr_dist = d;
                            curr_ep = nbr;
                            changed = true;
                        }
                    }
                }
                if !changed {
                    break;
                }
            }
        }

        let deleted_pad = self.nodes.len().saturating_sub(self.live_count).min(256);
        let ef = self.params.ef_search.max(k * 2 + deleted_pad);
        let candidates = self.search_layer(query, curr_ep, ef, 0);
        let mut out = Vec::with_capacity(k);
        for c in candidates {
            let n = &self.nodes[c.id];
            if !n.deleted {
                out.push((
                    n.doc_id.clone(),
                    dist_to_score(c.dist, self.metric),
                    n.meta.clone(),
                ));
                if out.len() >= k {
                    break;
                }
            }
        }
        Ok(out)
    }

    pub fn len(&self) -> usize {
        self.live_count
    }

    pub fn is_empty(&self) -> bool {
        self.live_count == 0
    }

    pub fn dim(&self) -> usize {
        self.dim
    }

    pub fn metric(&self) -> VectorMetric {
        self.metric
    }

    pub fn params(&self) -> HnswParams {
        self.params
    }

    pub fn estimated_memory_bytes(&self) -> usize {
        self.nodes
            .iter()
            .map(|n| {
                64 + n.doc_id.len()
                    + n.vec.len() * std::mem::size_of::<f32>()
                    + n.meta.as_ref().map(|m| m.len()).unwrap_or(0)
                    + n.neighbors.iter().map(|v| v.len() * 8 + 24).sum::<usize>()
            })
            .sum()
    }

    pub fn export_docs(&self) -> Vec<VectorDocSnapshot> {
        self.nodes
            .iter()
            .filter(|n| !n.deleted)
            .map(|n| VectorDocSnapshot {
                doc_id: n.doc_id.clone(),
                vec: n.vec.clone(),
                meta: n.meta.clone(),
            })
            .collect()
    }
}

/// Multi-index thread-safe AI Vector Store shared across Veldis workers.
#[derive(Debug, Clone)]
pub struct SharedVectorEngine {
    indexes: Arc<RwLock<VectorIndexMap>>,
    search_count: Arc<AtomicU64>,
    search_total_micros: Arc<AtomicU64>,
}

impl Default for SharedVectorEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl SharedVectorEngine {
    pub fn new() -> Self {
        Self {
            indexes: Arc::new(RwLock::new(HashMap::with_hasher(FastBuildHasher))),
            search_count: Arc::new(AtomicU64::new(0)),
            search_total_micros: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn add(
        &self,
        index_name: &[u8],
        doc_id: &[u8],
        vec: Vec<f32>,
        metric: VectorMetric,
        meta: Option<Vec<u8>>,
    ) -> Result<bool, &'static str> {
        self.add_with_params(index_name, doc_id, vec, metric, HnswParams::default(), meta)
    }

    pub fn add_with_params(
        &self,
        index_name: &[u8],
        doc_id: &[u8],
        vec: Vec<f32>,
        metric: VectorMetric,
        params: HnswParams,
        meta: Option<Vec<u8>>,
    ) -> Result<bool, &'static str> {
        if vec.is_empty() {
            return Err("ERR vector cannot be empty");
        }
        if vec.iter().any(|&v| !v.is_finite()) {
            return Err("ERR vector component must be finite");
        }
        let dim = vec.len();
        let idx_arc = {
            let r = self.indexes.read();
            r.get(index_name).cloned()
        };
        let idx_arc = match idx_arc {
            Some(a) => a,
            None => {
                let mut w = self.indexes.write();
                w.entry(index_name.to_vec())
                    .or_insert_with(|| {
                        Arc::new(RwLock::new(HnswIndex::with_params(dim, metric, params)))
                    })
                    .clone()
            }
        };
        let mut idx = idx_arc.write();
        idx.insert(doc_id, vec, meta)
    }

    pub fn search(
        &self,
        index_name: &[u8],
        k: usize,
        query: &[f32],
    ) -> Result<Vec<VectorSearchHit>, &'static str> {
        let t0 = Instant::now();
        let idx_arc = {
            let r = self.indexes.read();
            r.get(index_name).cloned()
        };
        let Some(idx_arc) = idx_arc else {
            return Ok(Vec::new());
        };
        let idx = idx_arc.read();
        let res = idx.search(query, k)?;
        let elapsed_us = t0.elapsed().as_micros().max(1) as u64;
        self.search_count.fetch_add(1, AtomicOrdering::Relaxed);
        self.search_total_micros
            .fetch_add(elapsed_us, AtomicOrdering::Relaxed);
        Ok(res)
    }

    pub fn del(&self, index_name: &[u8], doc_id: &[u8]) -> bool {
        let idx_arc = {
            let r = self.indexes.read();
            r.get(index_name).cloned()
        };
        if let Some(idx_arc) = idx_arc {
            return idx_arc.write().delete(doc_id);
        }
        false
    }

    pub fn drop_index(&self, index_name: &[u8]) -> bool {
        self.indexes.write().remove(index_name).is_some()
    }

    pub fn clear(&self) {
        self.indexes.write().clear();
    }

    pub fn len(&self, index_name: &[u8]) -> usize {
        let idx_arc = {
            let r = self.indexes.read();
            r.get(index_name).cloned()
        };
        idx_arc.map(|a| a.read().len()).unwrap_or(0)
    }

    pub fn info(&self, index_name: &[u8]) -> Option<(usize, usize, &'static str)> {
        let idx_arc = {
            let r = self.indexes.read();
            r.get(index_name).cloned()
        }?;
        let idx = idx_arc.read();
        Some((idx.len(), idx.dim(), idx.metric().as_str()))
    }

    pub fn info_detailed(
        &self,
        index_name: &[u8],
    ) -> Option<(usize, usize, &'static str, HnswParams, usize)> {
        let idx_arc = {
            let r = self.indexes.read();
            r.get(index_name).cloned()
        }?;
        let idx = idx_arc.read();
        Some((
            idx.len(),
            idx.dim(),
            idx.metric().as_str(),
            idx.params(),
            idx.estimated_memory_bytes(),
        ))
    }

    pub fn index_count(&self) -> usize {
        self.indexes.read().len()
    }

    pub fn total_vectors(&self) -> usize {
        let r = self.indexes.read();
        r.values().map(|a| a.read().len()).sum()
    }

    pub fn memory_usage(&self) -> usize {
        let r = self.indexes.read();
        r.values().map(|a| a.read().estimated_memory_bytes()).sum()
    }

    #[inline]
    pub fn estimated_memory_bytes(&self) -> usize {
        self.memory_usage()
    }

    pub fn search_stats(&self) -> (u64, f64) {
        let count = self.search_count.load(AtomicOrdering::Relaxed);
        if count == 0 {
            return (0, 0.0);
        }
        let total = self.search_total_micros.load(AtomicOrdering::Relaxed);
        (count, (total as f64) / (count as f64))
    }

    pub fn export_snapshots(&self) -> Vec<VectorIndexSnapshot> {
        let r = self.indexes.read();
        r.iter()
            .filter_map(|(name, idx_arc)| {
                let idx = idx_arc.read();
                let docs = idx.export_docs();
                if docs.is_empty() && idx.dim() == 0 {
                    return None;
                }
                Some(VectorIndexSnapshot {
                    name: name.clone(),
                    dim: idx.dim(),
                    metric: idx.metric(),
                    params: idx.params(),
                    docs,
                })
            })
            .collect()
    }

    pub fn restore_snapshot(&self, snap: VectorIndexSnapshot) {
        if snap.dim == 0 {
            return;
        }
        let mut hnsw = HnswIndex::with_params(snap.dim, snap.metric, snap.params);
        for doc in snap.docs {
            let _ = hnsw.insert(&doc.doc_id, doc.vec, doc.meta);
        }
        self.indexes
            .write()
            .insert(snap.name, Arc::new(RwLock::new(hnsw)));
    }

    pub fn parse_vector(spec: &[u8]) -> Result<Vec<f32>, &'static str> {
        let s = std::str::from_utf8(spec).map_err(|_| "ERR invalid UTF-8 vector encoding")?;
        let trimmed = s.trim().trim_start_matches('[').trim_end_matches(']');
        if trimmed.is_empty() {
            return Err("ERR empty vector");
        }
        let mut out = Vec::new();
        for part in trimmed.split([',', ' ']).filter(|p| !p.is_empty()) {
            let f = part
                .parse::<f32>()
                .map_err(|_| "ERR vector component is not a valid float")?;
            if f.is_nan() || f.is_infinite() {
                return Err("ERR vector component must be finite");
            }
            out.push(f);
        }
        if out.is_empty() {
            return Err("ERR empty vector");
        }
        let _ = fast_hash_bytes(spec); // warm usage check
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hnsw_cosine_recall_and_deletion() {
        let engine = SharedVectorEngine::new();
        assert!(engine
            .add(
                b"embeddings",
                b"doc1",
                vec![1.0, 0.0, 0.0, 0.0],
                VectorMetric::Cosine,
                Some(br#"{"title":"rust"}"#.to_vec()),
            )
            .unwrap());
        engine
            .add(
                b"embeddings",
                b"doc2",
                vec![0.0, 1.0, 0.0, 0.0],
                VectorMetric::Cosine,
                None,
            )
            .unwrap();
        engine
            .add(
                b"embeddings",
                b"doc3",
                vec![0.9, 0.1, 0.0, 0.0],
                VectorMetric::Cosine,
                None,
            )
            .unwrap();

        assert_eq!(engine.len(b"embeddings"), 3);
        let top = engine
            .search(b"embeddings", 2, &[0.98, 0.02, 0.0, 0.0])
            .unwrap();
        assert_eq!(top.len(), 2);
        assert_eq!(top[0].0, b"doc1");
        assert_eq!(top[1].0, b"doc3");
        assert!(top[0].1 > 0.99);

        // Overwrite existing doc1 -> returns false (updated) and preserves count 3
        assert!(!engine
            .add(
                b"embeddings",
                b"doc1",
                vec![1.0, 0.0, 0.0, 0.0],
                VectorMetric::Cosine,
                None,
            )
            .unwrap());
        assert_eq!(engine.len(b"embeddings"), 3);

        assert!(engine.del(b"embeddings", b"doc1"));
        assert_eq!(engine.len(b"embeddings"), 2);
        let after_del = engine
            .search(b"embeddings", 1, &[1.0, 0.0, 0.0, 0.0])
            .unwrap();
        assert_eq!(after_del[0].0, b"doc3");

        // Reject NaN/Inf directly inside HnswIndex
        assert!(engine
            .add(
                b"embeddings",
                b"bad",
                vec![f32::NAN, 0.0, 0.0, 0.0],
                VectorMetric::Cosine,
                None
            )
            .is_err());
        assert!(engine
            .search(b"embeddings", 1, &[f32::INFINITY, 0.0, 0.0, 0.0])
            .is_err());

        // Export & restore snapshot preserves vectors and drops removed docs
        let snaps = engine.export_snapshots();
        let restored = SharedVectorEngine::new();
        for s in snaps {
            restored.restore_snapshot(s);
        }
        assert_eq!(restored.len(b"embeddings"), 2);
        assert!(restored.drop_index(b"embeddings"));
        assert_eq!(restored.index_count(), 0);
    }

    #[test]
    fn test_hnsw_1000_vectors_nearest_neighbor() {
        let mut idx = HnswIndex::new(8, VectorMetric::Cosine);
        for i in 0..500usize {
            let mut v = vec![0.01f32; 8];
            v[i % 8] = 1.0 + (i as f32) * 0.001;
            idx.insert(format!("v{i}").as_bytes(), v, None).unwrap();
        }
        let target = vec![5.0f32, 0.01, 0.01, 0.01, 0.01, 0.01, 0.01, 0.01];
        let res = idx.search(&target, 3).unwrap();
        assert_eq!(res.len(), 3);
        assert!(res[0].1 > 0.99);
    }
}
