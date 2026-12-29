// [LAYER: CORE]
//! Single-flight, anti-thrashing, `IoCycleGuard`-bounded multi-subsystem `RuntimeSweeper` (`ADR-0014`).

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};

use chrono::Utc;
use parking_lot::RwLock;
use serde::Serialize;

use crate::core::fabric::HeavensGameFabric;
use crate::domain::queue::QueueIntegrityReport;
use crate::plumbing::io_loop_guard::{IoCycleBudget, IoCycleGuard};

const DEFAULT_SWEEP_COOLDOWN_MS: i64 = 15_000;

#[derive(Debug, Clone, Default, Serialize)]
pub struct RuntimeSweepReport {
    pub executed: bool,
    pub skipped_reason: Option<String>,
    pub at: String,
    pub stale_presence_reaped: usize,
    pub stale_pvp_reaped: usize,
    pub stale_dungeon_reaped: usize,
    pub outbox_dispatched: usize,
    pub asset_cache_reclaimed: usize,
    pub stream_zombies_reaped: usize,
    pub rate_limits_reaped: usize,
    pub work_receipts_reaped: usize,
    pub expired_sessions_reaped: usize,
    pub job_queue_report: QueueIntegrityReport,
    pub io_guard_tripped: Option<String>,
}

struct SweepLease<'a>(&'a AtomicBool);
impl Drop for SweepLease<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

pub struct RuntimeSweeper {
    in_flight: AtomicBool,
    last_sweep_ms: AtomicI64,
    total_sweeps: AtomicU64,
    last_report: RwLock<Option<RuntimeSweepReport>>,
}

impl Default for RuntimeSweeper {
    fn default() -> Self {
        Self::new()
    }
}

impl RuntimeSweeper {
    pub fn new() -> Self {
        Self {
            in_flight: AtomicBool::new(false),
            last_sweep_ms: AtomicI64::new(0),
            total_sweeps: AtomicU64::new(0),
            last_report: RwLock::new(None),
        }
    }

    pub fn run_sweep(&self, fabric: &HeavensGameFabric, force: bool) -> RuntimeSweepReport {
        let now_ms = Utc::now().timestamp_millis();
        if self
            .in_flight
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
        {
            return RuntimeSweepReport {
                executed: false,
                skipped_reason: Some("sweep_already_in_flight".to_string()),
                at: Utc::now().to_rfc3339(),
                ..RuntimeSweepReport::default()
            };
        }
        let _lease = SweepLease(&self.in_flight);

        let last = self.last_sweep_ms.load(Ordering::Acquire);
        if !force && last > 0 && now_ms.saturating_sub(last) < DEFAULT_SWEEP_COOLDOWN_MS {
            return RuntimeSweepReport {
                executed: false,
                skipped_reason: Some("cooldown_active".to_string()),
                at: Utc::now().to_rfc3339(),
                ..RuntimeSweepReport::default()
            };
        }

        let mut guard = IoCycleGuard::new(IoCycleBudget::default());
        let (stale_presence, stale_pvp, stale_dg, outbox_dispatched) =
            fabric.run_reconciliation_tick();
        let asset_cache_reclaimed = fabric.assets().sweep_stale_metadata_and_orphans(&mut guard);
        let stream_zombies_reaped = fabric.stream_hub().sweep_zombies();
        let rate_limits_reaped = fabric.coordination().sweep_expired_rate_limits();
        let work_receipts_reaped = fabric.workload().coordinator().sweep_expired_receipts();
        let expired_sessions_reaped = fabric.ledger().prune_expired_sessions();
        let job_queue_report = fabric.job_queue().audit_and_heal();

        self.last_sweep_ms.store(now_ms, Ordering::Release);
        self.total_sweeps.fetch_add(1, Ordering::Relaxed);

        let report = RuntimeSweepReport {
            executed: true,
            skipped_reason: None,
            at: Utc::now().to_rfc3339(),
            stale_presence_reaped: stale_presence,
            stale_pvp_reaped: stale_pvp,
            stale_dungeon_reaped: stale_dg,
            outbox_dispatched,
            asset_cache_reclaimed,
            stream_zombies_reaped,
            rate_limits_reaped,
            work_receipts_reaped,
            expired_sessions_reaped,
            job_queue_report,
            io_guard_tripped: guard.tripped_reason().map(str::to_string),
        };
        *self.last_report.write() = Some(report.clone());
        report
    }

    pub fn last_report(&self) -> Option<RuntimeSweepReport> {
        self.last_report.read().clone()
    }

    pub fn total_sweeps(&self) -> u64 {
        self.total_sweeps.load(Ordering::Relaxed)
    }
}
