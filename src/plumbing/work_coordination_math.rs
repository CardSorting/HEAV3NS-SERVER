// [LAYER: PLUMBING]
//! Pure stateless math primitives for Netflix Gradient2 + AIMD adaptive lane concurrency,
//! rolling latency percentiles, jittered exponential backoff, and SHA-256 audit hash chaining.
//! Mirrors GALXAI `src/plumbing/work_coordination_math.rs` (`ADR-0015`).

use sha2::{Digest, Sha256};
use std::collections::VecDeque;

/// Computes a tamper-evident SHA-256 chain hash over one endpoint work coordination audit event.
pub fn compute_endpoint_audit_chain_hash(
    prev_hash: &str,
    seq: u64,
    at_ms: u64,
    lane: &str,
    work_key: &str,
    action: &str,
    detail: &str,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(prev_hash.as_bytes());
    hasher.update(b"|");
    hasher.update(seq.to_le_bytes());
    hasher.update(b"|");
    hasher.update(at_ms.to_le_bytes());
    hasher.update(b"|");
    hasher.update(lane.as_bytes());
    hasher.update(b"|");
    hasher.update(work_key.as_bytes());
    hasher.update(b"|");
    hasher.update(action.as_bytes());
    hasher.update(b"|");
    hasher.update(detail.as_bytes());
    hex::encode(hasher.finalize())
}

/// Computes deterministic exponential retry backoff with bounded jitter to avoid thundering herds.
pub fn compute_coordinated_backoff_ms(
    attempt: u32,
    base_delay_ms: u64,
    max_delay_ms: u64,
    throttled: bool,
    jitter_seed: u64,
) -> u64 {
    let base = if throttled {
        base_delay_ms.saturating_mul(2).max(50)
    } else {
        base_delay_ms.max(10)
    };
    let shift = attempt.saturating_sub(1).min(10);
    let cap = max_delay_ms.max(base);
    let exp = base.saturating_mul(1u64 << shift).min(cap);
    let max_jitter = (exp / 4).max(1);
    let jitter = jitter_seed % max_jitter;
    exp.saturating_add(jitter).min(cap)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Gradient2AimdSignals {
    pub current_limit: usize,
    pub min_limit: usize,
    pub max_limit: usize,
    pub observed_throttle_events: u32,
    pub observed_failure_rate_pct: u8,
    pub queued_waiters: usize,
    pub baseline_rtt_ms: u64,
    pub current_p95_ms: u64,
    pub clean_completions_since_adjust: u32,
    pub ms_since_last_increase: u64,
    pub min_increase_dwell_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Gradient2AimdDecision {
    pub next_limit: usize,
    pub reason: &'static str,
}

/// Netflix Gradient2 + AIMD adaptive concurrency step.
pub fn compute_gradient2_aimd_step(sig: Gradient2AimdSignals) -> Gradient2AimdDecision {
    let min_l = sig.min_limit.max(1);
    let max_l = sig.max_limit.max(min_l);
    let cur = sig.current_limit.clamp(min_l, max_l);

    if sig.observed_throttle_events > 0 {
        return Gradient2AimdDecision {
            next_limit: (cur / 2).max(min_l),
            reason: "service_throttling_backoff",
        };
    }
    if sig.observed_failure_rate_pct >= 25 {
        return Gradient2AimdDecision {
            next_limit: (cur / 2).max(min_l),
            reason: "elevated_failure_rate_backoff",
        };
    }
    if sig.baseline_rtt_ms >= 10
        && sig.current_p95_ms >= sig.baseline_rtt_ms.saturating_mul(18) / 10
        && cur > min_l
    {
        return Gradient2AimdDecision {
            next_limit: cur.saturating_sub(1).max(min_l),
            reason: "gradient2_latency_inflation_backoff",
        };
    }
    let clean_threshold = (cur / 2).clamp(2, 16) as u32;
    if sig.clean_completions_since_adjust >= clean_threshold
        && sig.observed_failure_rate_pct == 0
        && sig.ms_since_last_increase >= sig.min_increase_dwell_ms
        && cur < max_l
        && (sig.queued_waiters > 0 || sig.clean_completions_since_adjust >= cur.max(4) as u32)
    {
        return Gradient2AimdDecision {
            next_limit: cur.saturating_add(1).min(max_l),
            reason: "clean_wave_additive_increase",
        };
    }
    Gradient2AimdDecision {
        next_limit: cur,
        reason: "steady_state",
    }
}

pub fn rolling_window_percentile_ms(samples: &VecDeque<u64>, pct: f64) -> u64 {
    if samples.is_empty() {
        return 0;
    }
    let mut sorted: Vec<u64> = samples.iter().copied().collect();
    sorted.sort_unstable();
    let clamped = pct.clamp(0.0, 1.0);
    let idx = (((sorted.len() - 1) as f64) * clamped).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

pub fn rolling_window_p95_ms(samples: &VecDeque<u64>) -> u64 {
    rolling_window_percentile_ms(samples, 0.95)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gradient2_steps_down_on_rtt_inflation_and_recovers_on_clean_wave() {
        let dec = compute_gradient2_aimd_step(Gradient2AimdSignals {
            current_limit: 8,
            min_limit: 2,
            max_limit: 32,
            observed_throttle_events: 0,
            observed_failure_rate_pct: 0,
            queued_waiters: 0,
            baseline_rtt_ms: 20,
            current_p95_ms: 40, // 2.0x > 1.8x
            clean_completions_since_adjust: 10,
            ms_since_last_increase: 5_000,
            min_increase_dwell_ms: 1_000,
        });
        assert_eq!(dec.next_limit, 7);
        assert_eq!(dec.reason, "gradient2_latency_inflation_backoff");

        let inc = compute_gradient2_aimd_step(Gradient2AimdSignals {
            current_limit: 7,
            min_limit: 2,
            max_limit: 32,
            observed_throttle_events: 0,
            observed_failure_rate_pct: 0,
            queued_waiters: 2,
            baseline_rtt_ms: 20,
            current_p95_ms: 22,
            clean_completions_since_adjust: 8,
            ms_since_last_increase: 5_000,
            min_increase_dwell_ms: 1_000,
        });
        assert_eq!(inc.next_limit, 8);
        assert_eq!(inc.reason, "clean_wave_additive_increase");
    }
}
