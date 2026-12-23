// [LAYER: PLUMBING]
//! Poison-resilient synchronization primitives, striped lock pools, and bounded sliding-window rate limiters.
//! Mirrored directly from GALXAI's `src/plumbing/sync.rs`.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use parking_lot::{RwLock, RwLockReadGuard, RwLockWriteGuard};

/// Thread-safe, task-fair, poison-free wrapper around `Arc<parking_lot::RwLock<T>>`.
#[derive(Debug)]
pub struct SharedState<T> {
    inner: Arc<RwLock<T>>,
}

impl<T: Default> Default for SharedState<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<T> Clone for SharedState<T> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T> SharedState<T> {
    pub fn new(value: T) -> Self {
        Self {
            inner: Arc::new(RwLock::new(value)),
        }
    }

    pub fn read(&self) -> RwLockReadGuard<'_, T> {
        self.inner.read()
    }

    pub fn write(&self) -> RwLockWriteGuard<'_, T> {
        self.inner.write()
    }

    pub fn poison_recovery_count(&self) -> u64 {
        0
    }
}

/// Fixed-size, bounded-memory striped mutex table indexed by key FNV-1a hash.
#[derive(Debug)]
pub struct StripedLocks<const N: usize> {
    stripes: Vec<Mutex<()>>,
}

impl<const N: usize> Default for StripedLocks<N> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const N: usize> StripedLocks<N> {
    pub fn new() -> Self {
        let count = N.max(1);
        let mut stripes = Vec::with_capacity(count);
        for _ in 0..count {
            stripes.push(Mutex::new(()));
        }
        Self { stripes }
    }

    fn stripe_index(&self, key: &str) -> usize {
        let mut h: u64 = 0xcbf29ce484222325;
        for &b in key.as_bytes() {
            h ^= b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
        (h as usize) % self.stripes.len()
    }

    pub fn lock_key(&self, key: &str) -> MutexGuard<'_, ()> {
        let idx = self.stripe_index(key);
        self.stripes[idx]
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

#[derive(Debug, Clone)]
struct RateBucket {
    hits: VecDeque<(Instant, u32)>,
    total_cost: u32,
    window: Duration,
    last_seen: Instant,
}

#[derive(Debug, Default)]
struct LimiterState {
    buckets: HashMap<String, RateBucket>,
    last_sweep: Option<Instant>,
}

/// Bounded in-memory sliding-window rate limiter safe for long-running servers.
#[derive(Debug, Default)]
pub struct SlidingWindowRateLimiter {
    state: Mutex<LimiterState>,
}

impl SlidingWindowRateLimiter {
    const MAX_KEYS: usize = 16_384;
    const SWEEP_COOLDOWN: Duration = Duration::from_secs(5);

    pub fn new() -> Self {
        Self::default()
    }

    pub fn check_and_record(
        &self,
        key: &str,
        max_requests: u32,
        window_secs: u64,
    ) -> Result<(), u64> {
        self.check_and_record_cost(key, max_requests, window_secs, 1)
    }

    pub fn check_and_record_cost(
        &self,
        key: &str,
        max_requests: u32,
        window_secs: u64,
        cost: u32,
    ) -> Result<(), u64> {
        if max_requests == 0 || window_secs == 0 || cost == 0 {
            return Ok(());
        }
        let effective_cost = cost.max(1);
        let now = Instant::now();
        let window = Duration::from_secs(window_secs);
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);

        if guard.buckets.len() >= Self::MAX_KEYS && !guard.buckets.contains_key(key) {
            let should_sweep = guard
                .last_sweep
                .map(|t| now.saturating_duration_since(t) >= Self::SWEEP_COOLDOWN)
                .unwrap_or(true);
            if should_sweep {
                guard.last_sweep = Some(now);
                guard
                    .buckets
                    .retain(|_, b| now.saturating_duration_since(b.last_seen) < b.window);
            }
            if guard.buckets.len() >= Self::MAX_KEYS {
                if let Some(oldest_key) = guard
                    .buckets
                    .iter()
                    .min_by_key(|(_, b)| b.last_seen)
                    .map(|(k, _)| k.clone())
                {
                    guard.buckets.remove(&oldest_key);
                }
            }
        }

        let bucket = guard
            .buckets
            .entry(key.to_string())
            .or_insert_with(|| RateBucket {
                hits: VecDeque::new(),
                total_cost: 0,
                window,
                last_seen: now,
            });
        bucket.window = window;
        bucket.last_seen = now;

        while let Some(&(ts, c)) = bucket.hits.front() {
            if now.saturating_duration_since(ts) >= window {
                bucket.hits.pop_front();
                bucket.total_cost = bucket.total_cost.saturating_sub(c);
            } else {
                break;
            }
        }

        if bucket.total_cost.saturating_add(effective_cost) > max_requests {
            let retry_after = bucket
                .hits
                .front()
                .map(|(ts, _)| {
                    window
                        .saturating_sub(now.saturating_duration_since(*ts))
                        .as_secs()
                        .max(1)
                })
                .unwrap_or(1);
            return Err(retry_after);
        }

        bucket.hits.push_back((now, effective_cost));
        bucket.total_cost = bucket.total_cost.saturating_add(effective_cost);
        Ok(())
    }

    pub fn clear_key(&self, key: &str) {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        guard.buckets.remove(key);
    }

    pub fn active_key_count(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .buckets
            .len()
    }

    /// Proactive expired-bucket reaper invoked by `RuntimeSweeper` (`ADR-0014`).
    pub fn sweep_expired(&self) -> usize {
        let now = Instant::now();
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let before = guard.buckets.len();
        guard
            .buckets
            .retain(|_, b| now.saturating_duration_since(b.last_seen) < b.window);
        before.saturating_sub(guard.buckets.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_state_and_rate_limiter_work() {
        let st = SharedState::new(41u32);
        *st.write() += 1;
        assert_eq!(*st.read(), 42);
        assert_eq!(st.poison_recovery_count(), 0);

        let rl = SlidingWindowRateLimiter::new();
        assert!(rl.check_and_record_cost("ip:1", 3, 60, 2).is_ok());
        assert!(rl.check_and_record_cost("ip:1", 3, 60, 1).is_ok());
        assert!(rl.check_and_record_cost("ip:1", 3, 60, 1).is_err());
        rl.clear_key("ip:1");
        assert!(rl.check_and_record("ip:1", 3, 60).is_ok());
    }
}
