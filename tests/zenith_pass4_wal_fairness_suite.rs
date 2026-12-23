// [LAYER: UI]
//! Pass 4 Zenith Beyond-the-Ceiling Adversarial Verification Suite:
//! Proves all 5 GALXAI REPORT-030 / ADR-0012 / Outbox-Queue ceilings end-to-end:
//! 1. REPORT-030 Stale-Handle Fail-Closed: external WAL removal/replacement while ledger is open
//!    fails closed with `ServerError::Storage` WITHOUT mutating in-memory `LedgerState`.
//! 2. REPORT-030 Two-Phase Compaction Rotation & Crash Recovery: rotates `heav3ns_wal.jsonl` ->
//!    `heav3ns_wal_g2.jsonl`, verifies `heav3ns_wal_gen.json`, simulates crash with lingering
//!    `previous_wal_file`, and proves deterministic cleanup + zero data loss on reopen.
//! 3. ADR-0012 Anti-Monopoly Fair Reserve + Bounded Round-Robin Wait Queue + Mid-Wait Cancellation
//!    Zero Leak (`permits_acquired == permits_released`, `waiters_entered == waiters_exited`) +
//!    Pre-Permit Settled Replay Fast-Path under 100% bulkhead saturation.
//! 4. ADR-0012 Desynchronized `Retry-After` (`>= 3` distinct buckets at 100% saturation).
//! 5. Outbox -> `BroccoliJobQueue` durable idempotent pipeline & `audit_and_heal()` zero orphans.

use std::collections::HashSet;
use std::fs;
use std::time::Duration;

use serde_json::json;

use heav3ns_server::core::economic_containment::{
    compute_desynchronized_retry_after, EconomicContainmentController,
};
use heav3ns_server::domain::economics::{EconomicContainmentPolicy, GameCostCenterKind};
use heav3ns_server::domain::interfaces::IGameLedger;
use heav3ns_server::infrastructure::ledger::HybridGameLedger;
use heav3ns_server::{build_fabric, build_in_memory_fabric, ServerRuntimeConfig};

#[test]
fn pass4_report030_stale_wal_handle_fails_closed_and_two_phase_rotation_recovers() {
    let tmp = std::env::temp_dir().join(format!(
        "heav3ns_pass4_wal_{}",
        uuid::Uuid::new_v4().simple()
    ));
    let _ = fs::create_dir_all(&tmp);

    // Phase A: Open ledger (Gen 1), commit account, then trigger Two-Phase Compaction Rotation -> Gen 2
    {
        let ledger = HybridGameLedger::open_local(&tmp).expect("open gen 1");
        assert_eq!(ledger.wal_generation(), 1);
        assert!(tmp.join("heav3ns_wal.jsonl").exists());

        ledger
            .create_account("wal_rot_hero", "hash_v1")
            .expect("create account on gen 1");
        ledger.flush_durable().expect("two-phase compaction 1 -> 2");
        assert_eq!(ledger.wal_generation(), 2);
        assert!(
            tmp.join("heav3ns_wal_g2.jsonl").exists(),
            "Gen 2 WAL file must exist after two-phase rotation"
        );
        assert!(
            !tmp.join("heav3ns_wal.jsonl").exists(),
            "Gen 1 WAL file must be retired after Active switch"
        );

        let manifest_raw = fs::read_to_string(tmp.join("heav3ns_wal_gen.json")).unwrap();
        let manifest: serde_json::Value = serde_json::from_str(&manifest_raw).unwrap();
        assert_eq!(manifest["generation_id"], 2);
        assert_eq!(manifest["active_wal_file"], "heav3ns_wal_g2.jsonl");
        assert_eq!(manifest["status"], "active");
        assert!(manifest["previous_wal_file"].is_null());

        // Commit a second account on Gen 2 WAL
        ledger
            .create_account("wal_gen2_hero", "hash_v2")
            .expect("create account on gen 2");

        // REPORT-030 Stale-Handle Attack: externally replace active WAL file with a different inode!
        let g2_path = tmp.join("heav3ns_wal_g2.jsonl");
        let backup_bytes = fs::read(&g2_path).unwrap();
        fs::remove_file(&g2_path).unwrap();
        fs::write(&g2_path, &backup_bytes).unwrap();

        // Attempt to mutate ledger while holding stale handle -> MUST fail closed WITHOUT mutating memory!
        let err = ledger
            .create_account("ghost_divergent_hero", "hash_bad")
            .expect_err("stale WAL inode replacement must fail closed");
        assert!(
            err.to_string().contains("WAL handle identity mismatch"),
            "unexpected error: {err}"
        );
        assert!(
            ledger
                .find_account_by_username("ghost_divergent_hero")
                .is_none(),
            "failed WAL write must NEVER mutate in-memory LedgerState"
        );
    }

    // Phase B: Simulate crash after Step 3 of compaction (lingering previous_wal_file + status=switching)
    {
        fs::write(tmp.join("heav3ns_wal.jsonl"), b"stale_gen1_residue\n").unwrap();
        let m_path = tmp.join("heav3ns_wal_gen.json");
        let mut manifest: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&m_path).unwrap()).unwrap();
        manifest["status"] = json!("switching");
        manifest["previous_wal_file"] = json!("heav3ns_wal.jsonl");
        fs::write(&m_path, serde_json::to_vec_pretty(&manifest).unwrap()).unwrap();

        let reopened = HybridGameLedger::open_local(&tmp).expect("reopen cleans switching state");
        assert_eq!(reopened.wal_generation(), 2);
        assert!(
            !tmp.join("heav3ns_wal.jsonl").exists(),
            "lingering previous_wal_file must be deterministically removed on startup"
        );
        assert!(reopened.find_account_by_username("wal_rot_hero").is_some());
        assert!(reopened.find_account_by_username("wal_gen2_hero").is_some());
        assert!(reopened
            .find_account_by_username("ghost_divergent_hero")
            .is_none());
    }

    let _ = fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn pass4_adr0012_fair_reserve_round_robin_zero_leak_and_settled_replay_under_saturation() {
    // Configure tight bounds: global_max_cashshop = 4 (regular_ceiling = 3, fair_reserve = 1),
    // per_account_max_cashshop = 3 so one noisy account cannot take the final quiet-account reserve!
    let ctrl = EconomicContainmentController::new();
    let pol = EconomicContainmentPolicy {
        global_max_cashshop: 4,
        per_account_max_cashshop: 4,
        ..EconomicContainmentPolicy::default()
    };
    ctrl.update_policy_cas(1, pol, "admin").unwrap();

    // Noisy account grabs 3 slots (fills up to regular_ceiling = 3)
    let p1 = ctrl
        .try_acquire_permit(GameCostCenterKind::CashShopSettlement, "noisy_whale")
        .unwrap();
    let p2 = ctrl
        .try_acquire_permit(GameCostCenterKind::CashShopSettlement, "noisy_whale")
        .unwrap();
    let p3 = ctrl
        .try_acquire_permit(GameCostCenterKind::CashShopSettlement, "noisy_whale")
        .unwrap();

    // 4th slot is the Anti-Monopoly Fair Reserve: noisy_whale (>=2 active) MUST be denied!
    assert!(
        ctrl.try_acquire_permit(GameCostCenterKind::CashShopSettlement, "noisy_whale")
            .is_err(),
        "noisy account must not monopolize quiet-account fair reserve"
    );

    // Quiet legitimate account (<2 active) MUST immediately win the reserved 4th slot!
    let p_quiet = ctrl
        .try_acquire_permit(GameCostCenterKind::CashShopSettlement, "quiet_player")
        .expect("quiet player must enter via anti-monopoly fair reserve");
    assert_eq!(ctrl.snapshot().fair_reserve_grants, 1);

    // Now at 100% saturation (4/4): spawn 2 waiters, cancel 1 mid-wait, and verify 2nd wakes up cleanly on drop!
    let ctrl_arc = std::sync::Arc::new(ctrl);
    let c_cancel = std::sync::Arc::clone(&ctrl_arc);
    let cancel_task = tokio::spawn(async move {
        c_cancel
            .try_acquire_permit_fair(
                GameCostCenterKind::CashShopSettlement,
                "cancelled_user",
                1_000,
            )
            .await
    });
    let c_wake = std::sync::Arc::clone(&ctrl_arc);
    let wake_task = tokio::spawn(async move {
        c_wake
            .try_acquire_permit_fair(
                GameCostCenterKind::CashShopSettlement,
                "waiting_quiet_user",
                1_000,
            )
            .await
    });

    tokio::time::sleep(Duration::from_millis(25)).await;
    assert_eq!(ctrl_arc.snapshot().active_waiters, 2);

    // Abort first waiter mid-flight -> WaiterGuard Drop MUST decrement waiters cleanly!
    cancel_task.abort();
    let _ = cancel_task.await;
    tokio::time::sleep(Duration::from_millis(15)).await;

    // Drop quiet slot -> waiting_quiet_user immediately wakes and acquires permit!
    drop(p_quiet);
    let p_woke = wake_task
        .await
        .unwrap()
        .expect("waiting quiet player must acquire freed slot via round-robin wakeup");
    drop(p_woke);
    drop(p1);
    drop(p2);
    drop(p3);

    let snap = ctrl_arc.snapshot();
    assert_eq!(
        snap.permits_acquired, snap.permits_released,
        "RAII permits must have zero leaks"
    );
    assert_eq!(
        snap.waiters_entered, snap.waiters_exited,
        "RAII waiters must have zero leaks after cancellation & wakeup"
    );
    assert_eq!(snap.active_waiters, 0);

    // Desynchronized Retry-After buckets at 100% saturation: must produce >= 3 distinct buckets (8, 9, 10s)
    let mut buckets = HashSet::new();
    for i in 0..64 {
        let (secs, jitter_ms) = compute_desynchronized_retry_after(1.0, &format!("caller-{i}"));
        assert!((8..=10).contains(&secs));
        assert!(jitter_ms <= 900);
        buckets.insert(secs);
    }
    assert!(
        buckets.len() >= 3,
        "expected >=3 distinct Retry-After buckets at 100% saturation, got {buckets:?}"
    );

    // Pre-Permit Settled Replay Fast-Path under 100% saturation:
    let tmp = std::env::temp_dir().join(format!(
        "heav3ns_pass4_sat_{}",
        uuid::Uuid::new_v4().simple()
    ));
    let fabric = build_fabric(ServerRuntimeConfig {
        data_dir: Some(tmp.clone()),
        ..ServerRuntimeConfig::default()
    })
    .unwrap();
    let (acc, tok) = fabric.register_account("sat_hero", "SatPass!2026").unwrap();
    let principal = fabric.authenticate_bearer(&tok).unwrap();

    // Settle a purchase first
    let first = fabric
        .settlement()
        .settle_cashshop_purchase(
            &fabric,
            &principal,
            "royal_cube",
            200,
            1,
            Some("idem-sat-1"),
        )
        .await
        .unwrap();
    assert_eq!(first.work_status, "committed_verified");

    // Now shrink bulkhead to 1 and hold the ONLY slot so CashShop is 100% saturated
    let mut tight = fabric.economics().policy();
    tight.global_max_cashshop = 1;
    tight.per_account_max_cashshop = 1;
    fabric
        .update_economic_policy_cas(tight.revision, tight, "admin")
        .unwrap();
    let _holder = fabric
        .economics()
        .try_acquire_permit(GameCostCenterKind::CashShopSettlement, "blocker_acc")
        .unwrap();

    // Retry of the ALREADY-SETTLED purchase MUST succeed immediately via pre-permit replay fast-path!
    let replay = fabric
        .settlement()
        .settle_cashshop_purchase(
            &fabric,
            &principal,
            "royal_cube",
            200,
            1,
            Some("idem-sat-1"),
        )
        .await
        .expect("settled replay must bypass 100% bulkhead saturation");
    assert_eq!(replay.work_status, "replayed_verified");
    assert!(replay.deduplicated);
    assert_eq!(acc.account_id, principal.account_id);

    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn pass4_outbox_to_broccoli_queue_durable_pipeline_and_heal() {
    let fabric = build_in_memory_fabric();
    let _ = fabric
        .register_account("outbox_hero_1", "Pass!2026")
        .unwrap();
    let _ = fabric
        .register_account("outbox_hero_2", "Pass!2026")
        .unwrap();

    let (_p, _pvp, _dg, dispatched) = fabric.run_reconciliation_tick();
    assert_eq!(dispatched, 2);

    let overview = fabric.job_queue().overview();
    assert_eq!(overview.total_enqueued, 2);
    assert_eq!(overview.total_completed, 2);
    assert_eq!(overview.ready_count, 0);

    let heal = fabric.job_queue().audit_and_heal();
    assert_eq!(heal.expired_leases_reclaimed, 0);
    assert_eq!(heal.expired_locks_purged, 0);
}
