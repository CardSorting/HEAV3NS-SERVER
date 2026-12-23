// [LAYER: CORE]
//! 5-phase operational `RuntimeLifecycleGate` (`ADR-0014`):
//! `Active -> Announcing -> Draining -> Maintenance -> Recovering`
//! Enforces strict flush-before-mark durability, live RAII in-flight tracking, and request shedding.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use chrono::Utc;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

use crate::domain::error::ServerError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationalMode {
    Active,
    Announcing,
    Draining,
    Maintenance,
    Recovering,
}

#[derive(Debug, Clone, Serialize)]
pub struct LifecycleSnapshot {
    pub mode: OperationalMode,
    pub in_flight_work: usize,
    pub shed_total: u64,
    pub strict_flush_failures: u64,
    pub reason: String,
    pub updated_at: String,
}

struct ModeState {
    mode: OperationalMode,
    reason: String,
    updated_at: String,
}

pub struct RuntimeLifecycleGate {
    state: RwLock<ModeState>,
    in_flight: Arc<AtomicUsize>,
    shed_total: AtomicU64,
    strict_flush_failures: AtomicU64,
}

impl Default for RuntimeLifecycleGate {
    fn default() -> Self {
        Self::new()
    }
}

impl RuntimeLifecycleGate {
    pub fn new() -> Self {
        Self {
            state: RwLock::new(ModeState {
                mode: OperationalMode::Active,
                reason: "normal_operation".to_string(),
                updated_at: Utc::now().to_rfc3339(),
            }),
            in_flight: Arc::new(AtomicUsize::new(0)),
            shed_total: AtomicU64::new(0),
            strict_flush_failures: AtomicU64::new(0),
        }
    }

    pub fn mode(&self) -> OperationalMode {
        self.state.read().mode
    }

    pub fn try_enter_work(&self) -> Result<LifecycleWorkGuard, ServerError> {
        let mode = self.state.read().mode;
        if matches!(
            mode,
            OperationalMode::Draining | OperationalMode::Maintenance
        ) {
            self.shed_total.fetch_add(1, Ordering::Relaxed);
            return Err(ServerError::Unavailable(format!(
                "server is in {mode:?} mode; new mutating work temporarily shed"
            )));
        }
        self.in_flight.fetch_add(1, Ordering::AcqRel);
        Ok(LifecycleWorkGuard {
            in_flight: Arc::clone(&self.in_flight),
        })
    }

    /// Transitions lifecycle mode with strict flush-before-mark durability for `Draining`/`Maintenance`.
    pub fn transition_with_flush<F>(
        &self,
        next_mode: OperationalMode,
        reason: &str,
        flush_hook: F,
    ) -> Result<LifecycleSnapshot, ServerError>
    where
        F: FnOnce() -> Result<(), ServerError>,
    {
        if matches!(
            next_mode,
            OperationalMode::Draining | OperationalMode::Maintenance
        ) {
            if let Err(err) = flush_hook() {
                self.strict_flush_failures.fetch_add(1, Ordering::Relaxed);
                return Err(err);
            }
        }
        {
            let mut st = self.state.write();
            st.mode = next_mode;
            st.reason = reason.to_string();
            st.updated_at = Utc::now().to_rfc3339();
        }
        Ok(self.snapshot())
    }

    pub fn snapshot(&self) -> LifecycleSnapshot {
        let st = self.state.read();
        LifecycleSnapshot {
            mode: st.mode,
            in_flight_work: self.in_flight.load(Ordering::Relaxed),
            shed_total: self.shed_total.load(Ordering::Relaxed),
            strict_flush_failures: self.strict_flush_failures.load(Ordering::Relaxed),
            reason: st.reason.clone(),
            updated_at: st.updated_at.clone(),
        }
    }
}

pub struct LifecycleWorkGuard {
    in_flight: Arc<AtomicUsize>,
}

impl Drop for LifecycleWorkGuard {
    fn drop(&mut self) {
        self.in_flight.fetch_sub(1, Ordering::AcqRel);
    }
}
