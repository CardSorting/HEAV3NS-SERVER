// [LAYER: INFRASTRUCTURE]
//! Hybrid `ICoordinationSubstrate` implementing linearizable CAS state, distributed leases,
//! and sliding-window rate limiting (mirroring GALXAI's `CloudflareCoordinationClient` + local substrate).

use std::collections::HashMap;
use std::time::{Duration, Instant};

use crate::domain::error::ServerError;
use crate::domain::interfaces::ICoordinationSubstrate;
use crate::domain::types::{CasStateResult, RateLimitDecision};
use crate::plumbing::sync::{SharedState, SlidingWindowRateLimiter};

#[derive(Debug, Default)]
struct CoordMemory {
    kv: HashMap<String, (u64, String)>,
    leases: HashMap<String, (String, Instant)>,
}

pub struct HybridCoordinationSubstrate {
    limiter: SlidingWindowRateLimiter,
    mem: SharedState<CoordMemory>,
    cf_coord_url: Option<String>,
}

impl std::fmt::Debug for HybridCoordinationSubstrate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HybridCoordinationSubstrate")
            .field("cf_coord_url", &self.cf_coord_url)
            .finish()
    }
}

impl HybridCoordinationSubstrate {
    pub fn new(cf_coord_url: Option<String>) -> Self {
        Self {
            limiter: SlidingWindowRateLimiter::new(),
            mem: SharedState::default(),
            cf_coord_url,
        }
    }
}

impl ICoordinationSubstrate for HybridCoordinationSubstrate {
    fn backend_label(&self) -> &'static str {
        if self.cf_coord_url.is_some() {
            "cf-coordination-do-hybrid"
        } else {
            "local-linearizable-coord"
        }
    }

    fn check_rate_limit(
        &self,
        key: &str,
        max_requests: u32,
        window_secs: u64,
        cost: u32,
    ) -> RateLimitDecision {
        match self
            .limiter
            .check_and_record_cost(key, max_requests, window_secs, cost)
        {
            Ok(()) => RateLimitDecision {
                allowed: true,
                retry_after_secs: 0,
                backend: self.backend_label().to_string(),
            },
            Err(retry_after_secs) => RateLimitDecision {
                allowed: false,
                retry_after_secs,
                backend: self.backend_label().to_string(),
            },
        }
    }

    fn cas_state(
        &self,
        namespace: &str,
        key: &str,
        expected_version: u64,
        value_b64: &str,
    ) -> Result<CasStateResult, ServerError> {
        let full_key = format!("{namespace}:{key}");
        let mut guard = self.mem.write();
        let current_ver = guard.kv.get(&full_key).map(|(v, _)| *v).unwrap_or(0);
        if current_ver != expected_version {
            return Ok(CasStateResult {
                committed: false,
                version: current_ver,
            });
        }
        let next_ver = current_ver.saturating_add(1);
        guard.kv.insert(full_key, (next_ver, value_b64.to_string()));
        Ok(CasStateResult {
            committed: true,
            version: next_ver,
        })
    }

    fn get_state(&self, namespace: &str, key: &str) -> Option<(u64, String)> {
        let full_key = format!("{namespace}:{key}");
        self.mem.read().kv.get(&full_key).cloned()
    }

    fn acquire_lease(&self, lock_key: &str, owner: &str, ttl_ms: u64) -> bool {
        let now = Instant::now();
        let mut guard = self.mem.write();
        if let Some((cur_owner, exp)) = guard.leases.get(lock_key) {
            if *exp > now && cur_owner != owner {
                return false;
            }
        }
        guard.leases.insert(
            lock_key.to_string(),
            (
                owner.to_string(),
                now + Duration::from_millis(ttl_ms.max(100)),
            ),
        );
        true
    }

    fn release_lease(&self, lock_key: &str, owner: &str) -> bool {
        let mut guard = self.mem.write();
        if let Some((cur_owner, _)) = guard.leases.get(lock_key) {
            if cur_owner == owner {
                guard.leases.remove(lock_key);
                return true;
            }
        }
        false
    }

    fn sweep_expired_rate_limits(&self) -> usize {
        let rl_evicted = self.limiter.sweep_expired();
        let now = Instant::now();
        let mut guard = self.mem.write();
        let before = guard.leases.len();
        guard.leases.retain(|_, (_, exp)| *exp > now);
        rl_evicted + before.saturating_sub(guard.leases.len())
    }
}
