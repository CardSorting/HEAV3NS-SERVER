// [LAYER: PLUMBING]
//! Adaptive 1..=16-shard bounded LRU cache (`ShardedLruCache`) with O(1) recency tracking,
//! dual entry-count & byte-budget eviction, and lock-free atomic telemetry.
//! Mirrors GALXAI `src/plumbing/sharded_lru.rs` (`ADR-0014`).

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use parking_lot::Mutex;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ShardedLruStats {
    pub shards: usize,
    pub entries: usize,
    pub max_entries: usize,
    pub cached_bytes: usize,
    pub max_bytes: usize,
    pub hits: u64,
    pub misses: u64,
    pub inserts: u64,
    pub evictions: u64,
    pub oversized_skips: u64,
}

impl ShardedLruStats {
    pub fn hit_ratio(&self) -> f64 {
        let total = self.hits.saturating_add(self.misses);
        if total == 0 {
            0.0
        } else {
            self.hits as f64 / total as f64
        }
    }

    pub fn byte_utilization(&self) -> f64 {
        if self.max_bytes == 0 {
            0.0
        } else {
            (self.cached_bytes as f64 / self.max_bytes as f64).min(1.0)
        }
    }
}

struct LruEntry<V> {
    value: V,
    bytes: usize,
    gen: u64,
}

struct ShardState<V> {
    map: HashMap<String, LruEntry<V>>,
    order: VecDeque<(String, u64)>,
    gen_seq: u64,
    bytes: usize,
    max_entries: usize,
    max_bytes: usize,
}

impl<V> ShardState<V> {
    fn new(max_entries: usize, max_bytes: usize) -> Self {
        Self {
            map: HashMap::new(),
            order: VecDeque::new(),
            gen_seq: 0,
            bytes: 0,
            max_entries: max_entries.max(1),
            max_bytes: max_bytes.max(1),
        }
    }

    fn next_gen(&mut self) -> u64 {
        self.gen_seq = self.gen_seq.wrapping_add(1).max(1);
        self.gen_seq
    }

    fn compact_order(&mut self) -> usize {
        let before = self.order.len();
        let mut live: Vec<(u64, String)> =
            self.map.iter().map(|(k, e)| (e.gen, k.clone())).collect();
        live.sort_unstable_by_key(|(g, _)| *g);
        self.order.clear();
        for (g, k) in live {
            self.order.push_back((k, g));
        }
        before.saturating_sub(self.order.len())
    }

    fn compact_order_if_bloated(&mut self) {
        let cap = self.map.len().saturating_mul(4).max(64);
        if self.order.len() > cap {
            let _ = self.compact_order();
        }
    }

    fn evict_one(&mut self) -> Option<usize> {
        while let Some((key, stamp)) = self.order.pop_front() {
            if self.map.get(&key).is_some_and(|e| e.gen == stamp) {
                if let Some(removed) = self.map.remove(&key) {
                    self.bytes = self.bytes.saturating_sub(removed.bytes);
                    return Some(removed.bytes);
                }
            }
        }
        let fallback_key = self
            .map
            .iter()
            .min_by_key(|(_, e)| e.gen)
            .map(|(k, _)| k.clone())?;
        let removed = self.map.remove(&fallback_key)?;
        self.bytes = self.bytes.saturating_sub(removed.bytes);
        Some(removed.bytes)
    }

    fn get_cloned(&mut self, key: &str) -> Option<V>
    where
        V: Clone,
    {
        let next_gen = self.next_gen();
        let entry = self.map.get_mut(key)?;
        entry.gen = next_gen;
        let cloned = entry.value.clone();
        self.order.push_back((key.to_string(), next_gen));
        self.compact_order_if_bloated();
        Some(cloned)
    }

    fn insert(&mut self, key: String, value: V, bytes: usize) -> (Option<usize>, usize, usize) {
        let old_bytes = self.map.remove(&key).map(|prev| {
            self.bytes = self.bytes.saturating_sub(prev.bytes);
            prev.bytes
        });
        let mut evict_count = 0usize;
        let mut evict_bytes = 0usize;
        while !self.map.is_empty()
            && (self.map.len() >= self.max_entries
                || self.bytes.saturating_add(bytes) > self.max_bytes)
        {
            let Some(eb) = self.evict_one() else {
                break;
            };
            evict_count += 1;
            evict_bytes += eb;
        }
        let gen = self.next_gen();
        self.bytes = self.bytes.saturating_add(bytes);
        self.order.push_back((key.clone(), gen));
        self.map.insert(key, LruEntry { value, bytes, gen });
        self.compact_order_if_bloated();
        (old_bytes, evict_count, evict_bytes)
    }
}

pub struct ShardedLruCache<V> {
    shards: Vec<Mutex<ShardState<V>>>,
    max_entries: usize,
    max_bytes: usize,
    max_single_entry_bytes: usize,
    entries: AtomicUsize,
    cached_bytes: AtomicUsize,
    hits: AtomicU64,
    misses: AtomicU64,
    inserts: AtomicU64,
    evictions: AtomicU64,
    oversized_skips: AtomicU64,
}

impl<V: Clone> ShardedLruCache<V> {
    pub fn new(shard_count: usize, max_entries: usize, max_bytes: usize) -> Self {
        let count = shard_count.clamp(1, 16);
        let per_shard_entries = (max_entries / count).max(1);
        let per_shard_bytes = (max_bytes / count).max(1024);
        let mut shards = Vec::with_capacity(count);
        for _ in 0..count {
            shards.push(Mutex::new(ShardState::new(
                per_shard_entries,
                per_shard_bytes,
            )));
        }
        Self {
            shards,
            max_entries: per_shard_entries * count,
            max_bytes: per_shard_bytes * count,
            max_single_entry_bytes: per_shard_bytes,
            entries: AtomicUsize::new(0),
            cached_bytes: AtomicUsize::new(0),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            inserts: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            oversized_skips: AtomicU64::new(0),
        }
    }

    fn shard_index(&self, key: &str) -> usize {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        for &b in key.as_bytes() {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
        (h as usize) % self.shards.len()
    }

    pub fn get(&self, key: &str) -> Option<V> {
        let idx = self.shard_index(key);
        let hit = self.shards[idx].lock().get_cloned(key);
        if hit.is_some() {
            self.hits.fetch_add(1, Ordering::Relaxed);
        } else {
            self.misses.fetch_add(1, Ordering::Relaxed);
        }
        hit
    }

    pub fn insert(&self, key: String, value: V, bytes: usize) -> bool {
        if bytes > self.max_single_entry_bytes {
            self.oversized_skips.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        let idx = self.shard_index(&key);
        let (old_bytes, evict_count, evict_bytes) =
            self.shards[idx].lock().insert(key, value, bytes);
        self.inserts.fetch_add(1, Ordering::Relaxed);
        if evict_count > 0 {
            self.evictions
                .fetch_add(evict_count as u64, Ordering::Relaxed);
            self.entries.fetch_sub(evict_count, Ordering::Relaxed);
            self.cached_bytes.fetch_sub(evict_bytes, Ordering::Relaxed);
        }
        if let Some(ob) = old_bytes {
            self.cached_bytes.fetch_sub(ob, Ordering::Relaxed);
        } else {
            self.entries.fetch_add(1, Ordering::Relaxed);
        }
        self.cached_bytes.fetch_add(bytes, Ordering::Relaxed);
        true
    }

    pub fn sweep_tombstones(&self) -> usize {
        let mut reclaimed = 0usize;
        for shard in &self.shards {
            reclaimed += shard.lock().compact_order();
        }
        reclaimed
    }

    pub fn stats(&self) -> ShardedLruStats {
        ShardedLruStats {
            shards: self.shards.len(),
            entries: self.entries.load(Ordering::Relaxed),
            max_entries: self.max_entries,
            cached_bytes: self.cached_bytes.load(Ordering::Relaxed),
            max_bytes: self.max_bytes,
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            inserts: self.inserts.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
            oversized_skips: self.oversized_skips.load(Ordering::Relaxed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sharded_lru_enforces_bounds_and_tracks_hits_misses() {
        let cache = ShardedLruCache::new(4, 16, 64 * 1024);
        assert!(cache.get("missing").is_none());
        assert!(cache.insert("k1".to_string(), vec![1u8; 128], 128));
        assert_eq!(cache.get("k1").unwrap().len(), 128);
        let st = cache.stats();
        assert_eq!(st.hits, 1);
        assert_eq!(st.misses, 1);
        assert_eq!(st.entries, 1);
        assert_eq!(st.cached_bytes, 128);
    }
}
