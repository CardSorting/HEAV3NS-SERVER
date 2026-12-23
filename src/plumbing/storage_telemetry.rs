// [LAYER: PLUMBING]
//! High-throughput storage telemetry primitives mirroring GALXAI `src/plumbing/storage_telemetry.rs` (`ADR-0014`):
//! `ByteBufferPool`, lazy-sorted `LatencyWindow`, `StoragePressureLevel`, and `BoundedIdDedupRing`.

use std::collections::{HashSet, VecDeque};
use std::ops::{Deref, DerefMut};

use parking_lot::Mutex;

pub struct ByteBufferPool {
    pool: Mutex<Vec<Vec<u8>>>,
    max_buffers: usize,
    initial_bytes: usize,
    max_retain_bytes: usize,
}

impl ByteBufferPool {
    pub fn new(max_buffers: usize, initial_bytes: usize, max_retain_bytes: usize) -> Self {
        Self {
            pool: Mutex::new(Vec::with_capacity(max_buffers.min(64))),
            max_buffers: max_buffers.max(1),
            initial_bytes: initial_bytes.max(256),
            max_retain_bytes: max_retain_bytes.max(initial_bytes.max(256)),
        }
    }

    pub fn acquire(&self) -> PooledBytes<'_> {
        let mut buf = self
            .pool
            .lock()
            .pop()
            .unwrap_or_else(|| Vec::with_capacity(self.initial_bytes));
        buf.clear();
        PooledBytes {
            pool: self,
            buf: Some(buf),
        }
    }

    fn release(&self, mut buf: Vec<u8>) {
        if buf.capacity() > self.max_retain_bytes {
            return;
        }
        buf.clear();
        let mut guard = self.pool.lock();
        if guard.len() < self.max_buffers {
            guard.push(buf);
        }
    }
}

pub struct PooledBytes<'a> {
    pool: &'a ByteBufferPool,
    buf: Option<Vec<u8>>,
}

impl Deref for PooledBytes<'_> {
    type Target = Vec<u8>;
    fn deref(&self) -> &Self::Target {
        self.buf.as_ref().expect("PooledBytes active")
    }
}

impl DerefMut for PooledBytes<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.buf.as_mut().expect("PooledBytes active")
    }
}

impl Drop for PooledBytes<'_> {
    fn drop(&mut self) {
        if let Some(buf) = self.buf.take() {
            self.pool.release(buf);
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LatencyPercentiles {
    pub samples: usize,
    pub p50_us: u64,
    pub p95_us: u64,
    pub p99_us: u64,
    pub max_us: u64,
}

#[derive(Debug, Clone)]
pub struct LatencyWindow {
    ring: VecDeque<u64>,
    cap: usize,
    sorted_cache: Vec<u64>,
    dirty: bool,
}

impl Default for LatencyWindow {
    fn default() -> Self {
        Self::with_capacity(4_096)
    }
}

impl LatencyWindow {
    pub fn with_capacity(cap: usize) -> Self {
        let cap = cap.max(16);
        Self {
            ring: VecDeque::with_capacity(cap.min(1024)),
            cap,
            sorted_cache: Vec::new(),
            dirty: false,
        }
    }

    pub fn record_us(&mut self, us: u64) {
        if self.ring.len() >= self.cap {
            self.ring.pop_front();
        }
        self.ring.push_back(us);
        self.dirty = true;
    }

    pub fn percentiles(&mut self) -> LatencyPercentiles {
        let n = self.ring.len();
        if n == 0 {
            return LatencyPercentiles::default();
        }
        if self.dirty {
            self.sorted_cache.clear();
            self.sorted_cache.extend(self.ring.iter().copied());
            self.sorted_cache.sort_unstable();
            self.dirty = false;
        }
        let idx = |pct: usize| -> u64 {
            let pos = ((n.saturating_sub(1)) * pct) / 100;
            self.sorted_cache[pos.min(n - 1)]
        };
        LatencyPercentiles {
            samples: n,
            p50_us: idx(50),
            p95_us: idx(95),
            p99_us: idx(99),
            max_us: self.sorted_cache[n - 1],
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StoragePressureLevel {
    Normal,
    Elevated,
    High,
    Critical,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct StoragePressureInputs {
    pub queue_ratio: f64,
    pub cache_byte_ratio: f64,
    pub wal_p99_us: u64,
}

pub fn evaluate_storage_pressure(inp: StoragePressureInputs) -> StoragePressureLevel {
    if inp.queue_ratio >= 0.92 || inp.wal_p99_us >= 250_000 {
        StoragePressureLevel::Critical
    } else if inp.queue_ratio >= 0.75 || inp.cache_byte_ratio >= 0.90 || inp.wal_p99_us >= 100_000 {
        StoragePressureLevel::High
    } else if inp.queue_ratio >= 0.50 || inp.cache_byte_ratio >= 0.75 || inp.wal_p99_us >= 40_000 {
        StoragePressureLevel::Elevated
    } else {
        StoragePressureLevel::Normal
    }
}

/// O(1) bounded FIFO idempotency deduplication ring.
#[derive(Debug, Clone)]
pub struct BoundedIdDedupRing {
    cap: usize,
    set: HashSet<String>,
    fifo: VecDeque<String>,
}

impl BoundedIdDedupRing {
    pub fn new(cap: usize) -> Self {
        let cap = cap.max(16);
        Self {
            cap,
            set: HashSet::with_capacity(cap.min(1024)),
            fifo: VecDeque::with_capacity(cap.min(1024)),
        }
    }

    pub fn insert_if_new(&mut self, id: &str) -> bool {
        if self.set.contains(id) {
            return false;
        }
        while self.fifo.len() >= self.cap {
            if let Some(old) = self.fifo.pop_front() {
                self.set.remove(&old);
            }
        }
        self.set.insert(id.to_string());
        self.fifo.push_back(id.to_string());
        true
    }

    pub fn contains(&self, id: &str) -> bool {
        self.set.contains(id)
    }

    pub fn len(&self) -> usize {
        self.set.len()
    }

    pub fn is_empty(&self) -> bool {
        self.set.is_empty()
    }
}
