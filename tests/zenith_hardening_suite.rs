// [LAYER: UI]
//! Zenith Production Hardening Adversarial Suite (`ADR-0011`, `ADR-0014`, `ADR-0015`, `REPORT-032`):
//! Verifies WAL crash/torn-tail recovery & middle-record fail-closed corruption,
//! 4-heap BroccoliJobQueue priority/fencing/DLQ replay, 9-lane adaptive workload isolation &
//! SHA-256 hash-chained fenced work coordination (`UncertainCompletion`), Bounce House
//! Cash Shop idempotency + kill-switch containment, RuntimeLifecycleGate flush-before-mark,
//! and RuntimeSweeper anti-thrashing cooldown.

use std::fs::OpenOptions;
use std::io::Write;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tower::ServiceExt;

use heav3ns_server::api::build_router;
use heav3ns_server::build_in_memory_fabric;
use heav3ns_server::core::lifecycle_gate::OperationalMode;
use heav3ns_server::domain::interfaces::{IGameLedger, IJobQueue};
use heav3ns_server::domain::queue::{JobPriority, JobState, QueueJobOptions};
use heav3ns_server::domain::workload::{SideEffectClass, WorkloadLane};
use heav3ns_server::infrastructure::broccoli_queue::BroccoliJobQueue;
use heav3ns_server::infrastructure::ledger::HybridGameLedger;

const ADMIN_KEY: &str = "heav3ns-local-dev-admin-key";

async fn send_req(
    app: &axum::Router,
    method: &str,
    uri: &str,
    headers: &[(&str, &str)],
    body: Option<Value>,
) -> (StatusCode, axum::http::HeaderMap, Value) {
    let mut b = Request::builder().method(method).uri(uri);
    for (k, v) in headers {
        b = b.header(*k, *v);
    }
    let req = if let Some(v) = body {
        b.header("content-type", "application/json")
            .body(Body::from(v.to_string()))
            .unwrap()
    } else {
        b.body(Body::empty()).unwrap()
    };
    let resp = app.clone().oneshot(req).await.unwrap();
    let st = resp.status();
    let hdrs = resp.headers().clone();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let val = serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({}));
    (st, hdrs, val)
}

#[test]
fn wal_torn_tail_recovers_and_middle_corruption_fails_closed() {
    let dir = std::env::temp_dir().join(format!(
        "heav3ns_wal_drill_{}",
        uuid::Uuid::new_v4().simple()
    ));
    {
        let ledger = HybridGameLedger::open_local(&dir).unwrap();
        let acc = ledger.create_account("wal_survivor", "hash_xyz").unwrap();
        let _ch = ledger
            .create_character(
                &acc.account_id,
                "WalHero",
                "elsword",
                "lord_knight",
                1,
                None,
            )
            .unwrap();
        let (lat, _pressure, seq, _comp) = ledger.wal_telemetry();
        assert!(seq >= 2);
        assert!(lat.samples >= 2);
    }

    // 1. Append an incomplete torn trailing line (no newline) — must recover cleanly per REPORT-032
    let wal_path = dir.join("heav3ns_wal.jsonl");
    {
        let mut f = OpenOptions::new().append(true).open(&wal_path).unwrap();
        f.write_all(b"{\"seq\":999,\"crc32\":123,\"op_json\":\"TRUNCATED")
            .unwrap();
    }
    {
        let reopened = HybridGameLedger::open_local(&dir).expect("torn tail must truncate cleanly");
        let acc = reopened
            .find_account_by_username("wal_survivor")
            .expect("account survived WAL replay");
        let prof = reopened.get_or_init_profile(&acc.account_id).unwrap();
        assert_eq!(prof.characters.len(), 1);
        assert_eq!(prof.characters[0].nickname, "WalHero");
    }

    // 2. Inject middle-record corruption (with trailing newline) — must FAIL CLOSED
    {
        let mut f = OpenOptions::new().append(true).open(&wal_path).unwrap();
        f.write_all(b"{\"seq\":1000,\"crc32\":999999,\"op_json\":\"{}\"}\n{\"seq\":1001,\"crc32\":0,\"op_json\":\"{}\"}\n").unwrap();
    }
    let err = HybridGameLedger::open_local(&dir).unwrap_err();
    assert!(err.to_string().contains("CRC32 mismatch"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn broccoli_4heap_priority_fencing_idempotency_and_dlq_replay() {
    let q = BroccoliJobQueue::in_memory();

    // Enqueue Normal then Control — immune Control lane must claim first
    let j_norm = q
        .enqueue(
            json!({"task": "normal"}),
            QueueJobOptions {
                queue_name: "events".to_string(),
                priority: JobPriority::Normal,
                idempotency_key: Some("idem-1".to_string()),
                max_attempts: 1,
                ..Default::default()
            },
        )
        .unwrap();
    // Duplicate idempotency key returns original job without duplicating
    let j_dup = q
        .enqueue(
            json!({"task": "normal"}),
            QueueJobOptions {
                queue_name: "events".to_string(),
                priority: JobPriority::Normal,
                idempotency_key: Some("idem-1".to_string()),
                max_attempts: 1,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(j_norm.job_id, j_dup.job_id);

    let j_ctrl = q
        .enqueue(
            json!({"task": "control_urgent"}),
            QueueJobOptions {
                queue_name: "events".to_string(),
                priority: JobPriority::Control,
                max_attempts: 1,
                ..Default::default()
            },
        )
        .unwrap();

    let first = q.claim_next("events").unwrap().unwrap();
    assert_eq!(first.job.job_id, j_ctrl.job_id);
    // Forged/stale fencing token rejected
    assert!(!q.complete(&first.job.job_id, "wrong_fence").unwrap());
    assert!(q.complete(&first.job.job_id, &first.lease_token).unwrap());

    // Fail normal job -> graduates to DLQ -> replay_dlq re-queues it
    let second = q.claim_next("events").unwrap().unwrap();
    assert_eq!(second.job.job_id, j_norm.job_id);
    let dead = q
        .fail(
            &second.job.job_id,
            &second.lease_token,
            "transient upstream",
        )
        .unwrap();
    assert_eq!(dead.state, JobState::DeadLettered);
    assert_eq!(q.list_dlq(10).len(), 1);

    let replayed = q.replay_dlq(&j_norm.job_id).unwrap().unwrap();
    assert_eq!(replayed.state, JobState::Queued);
    assert_eq!(q.list_dlq(10).len(), 0);
}

#[tokio::test]
async fn workload_isolation_fencing_uncertain_completion_and_streaming_exemption() {
    let fabric = build_in_memory_fabric();
    let wl = fabric.workload();

    // 1. Streaming lane skips RTT sampling even on long-lived high-duration completions
    let stream_lane = wl.lane(WorkloadLane::Streaming);
    let init_stream_limit = stream_lane.current_limit();
    for _ in 0..20 {
        stream_lane.record_outcome(15_000, false, false, false);
    }
    assert_eq!(stream_lane.snapshot().baseline_rtt_ms, 0);
    assert!(stream_lane.current_limit() >= init_stream_limit);

    // 2. Non-streaming lane steps down on Gradient2 RTT inflation (>= 1.8x baseline)
    let shop_lane = wl.lane(WorkloadLane::EconomyCashShop);
    let start_limit = shop_lane.current_limit();
    for _ in 0..10 {
        shop_lane.record_outcome(20, false, false, false);
    }
    for _ in 0..15 {
        shop_lane.record_outcome(200, false, false, false);
    }
    assert!(shop_lane.current_limit() < start_limit);

    // 3. Fenced EndpointWorkCoordinator: stale fencing token rejected + ExternalMutating timeout -> UncertainCompletion
    let coord = wl.coordinator();
    let wk = heav3ns_server::core::workload_isolation::EndpointWorkCoordinator::build_work_key(
        WorkloadLane::EconomyCashShop,
        "cashshop_purchase",
        "acc_1",
        "idem-timeout-1",
    );
    let claim = coord.claim_or_replay(WorkloadLane::EconomyCashShop, &wk);
    let (gen, fence) = match claim {
        heav3ns_server::core::workload_isolation::WorkClaimOutcome::Claimed {
            generation,
            fencing_token,
            ..
        } => (generation, fencing_token),
        _ => panic!("expected Claimed"),
    };
    assert!(coord
        .commit_verified(
            WorkloadLane::EconomyCashShop,
            &wk,
            gen,
            fence + 999,
            200,
            json!({})
        )
        .is_err());

    let _hash = coord.mark_uncertain_on_timeout(
        WorkloadLane::EconomyCashShop,
        SideEffectClass::ExternalMutating,
        &wk,
        gen,
        fence,
    );
    assert!(matches!(
        coord.claim_or_replay(WorkloadLane::EconomyCashShop, &wk),
        heav3ns_server::core::workload_isolation::WorkClaimOutcome::UncertainHold { .. }
    ));

    // Reconcile uncertain hold -> transitions to Verified and audit chain remains cryptographically valid
    coord
        .reconcile_uncertain(&wk, 200, json!({"ok": true, "reconciled": true}), "admin")
        .unwrap();
    assert!(matches!(
        coord.claim_or_replay(WorkloadLane::EconomyCashShop, &wk),
        heav3ns_server::core::workload_isolation::WorkClaimOutcome::ReplayedVerified(_)
    ));
    let (valid, count, _latest) = coord.verify_audit_chain();
    assert!(valid);
    assert!(count >= 4);
}

#[tokio::test]
async fn bounce_house_cashshop_idempotency_containment_lifecycle_and_admin_ops() {
    let fabric = build_in_memory_fabric();
    let app = build_router(fabric);

    let (st, _, reg) = send_req(
        &app,
        "POST",
        "/v1/auth/register",
        &[],
        Some(json!({ "username": "shop_buyer", "password": "StrongPassword!1" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let token = reg["token"].as_str().unwrap().to_string();
    let auth_hdr = format!("Bearer {token}");

    // 1. First purchase with Idempotency-Key deducts 5,000 KC once
    let (st1, h1, b1) = send_req(
        &app,
        "POST",
        "/v1/cashshop/purchase",
        &[
            ("authorization", &auth_hdr),
            ("idempotency-key", "buy-winter-set-01"),
        ],
        Some(json!({ "item_id": "winter_atelier_set", "price_kc": 5000, "quantity": 1 })),
    )
    .await;
    assert_eq!(st1, StatusCode::OK);
    assert_eq!(b1["kching_balance"], 95_000);
    assert_eq!(
        h1.get("x-heav3ns-workload-lane").unwrap(),
        "economy_cashshop"
    );
    assert_eq!(
        h1.get("x-heav3ns-work-status").unwrap(),
        "committed_verified"
    );

    // 2. Retry with identical Idempotency-Key replays verified receipt (zero double-charge!)
    let (st2, h2, b2) = send_req(
        &app,
        "POST",
        "/v1/cashshop/purchase",
        &[
            ("authorization", &auth_hdr),
            ("idempotency-key", "buy-winter-set-01"),
        ],
        Some(json!({ "item_id": "winter_atelier_set", "price_kc": 5000, "quantity": 1 })),
    )
    .await;
    assert_eq!(st2, StatusCode::OK);
    assert_eq!(b2["kching_balance"], 95_000);
    assert_eq!(
        h2.get("x-heav3ns-work-status").unwrap(),
        "replayed_verified"
    );

    // 3. Activate Cash Shop emergency kill-switch via Admin Containment CAS
    let (st_c, _, cur_c) = send_req(
        &app,
        "GET",
        "/v1/admin/security/containment",
        &[("x-heav3ns-admin-key", ADMIN_KEY)],
        None,
    )
    .await;
    assert_eq!(st_c, StatusCode::OK);
    let mut next_pol = cur_c["containment"]["policy"].clone();
    next_pol["cashshop_enabled"] = json!(false);
    let (st_upd, _, _) = send_req(
        &app,
        "PUT",
        "/v1/admin/security/containment",
        &[("x-heav3ns-admin-key", ADMIN_KEY)],
        Some(json!({ "expected_revision": 1, "policy": next_pol })),
    )
    .await;
    assert_eq!(st_upd, StatusCode::OK);

    // New purchase blocked with 503 Service Unavailable while Auth/Admin continue working
    let (st_blocked, _, _) = send_req(
        &app,
        "POST",
        "/v1/cashshop/purchase",
        &[
            ("authorization", &auth_hdr),
            ("idempotency-key", "buy-blocked-02"),
        ],
        Some(json!({ "item_id": "winter_atelier_set", "price_kc": 5000, "quantity": 1 })),
    )
    .await;
    assert_eq!(st_blocked, StatusCode::SERVICE_UNAVAILABLE);

    // 4. Operational Mode Draining sheds new registrations; Admin Infra Telemetry & Sweeper stay live
    let (st_drain, _, _) = send_req(
        &app,
        "POST",
        "/v1/admin/infra/lifecycle",
        &[("x-heav3ns-admin-key", ADMIN_KEY)],
        Some(json!({ "mode": OperationalMode::Draining, "reason": "maintenance_drill" })),
    )
    .await;
    assert_eq!(st_drain, StatusCode::OK);

    let (st_shed, _, _) = send_req(
        &app,
        "POST",
        "/v1/auth/register",
        &[],
        Some(json!({ "username": "blocked_during_drain", "password": "StrongPassword!1" })),
    )
    .await;
    assert_eq!(st_shed, StatusCode::SERVICE_UNAVAILABLE);

    // Trigger manual sweep (force=true) and verify cooldown suppresses immediate non-forced repeat
    let (st_sw1, _, sw1) = send_req(
        &app,
        "POST",
        "/v1/admin/infra/sweep",
        &[("x-heav3ns-admin-key", ADMIN_KEY)],
        Some(json!({ "force": true })),
    )
    .await;
    assert_eq!(st_sw1, StatusCode::OK);
    assert_eq!(sw1["sweep"]["executed"], true);

    let (st_sw2, _, sw2) = send_req(
        &app,
        "POST",
        "/v1/admin/infra/sweep",
        &[("x-heav3ns-admin-key", ADMIN_KEY)],
        Some(json!({ "force": false })),
    )
    .await;
    assert_eq!(st_sw2, StatusCode::OK);
    assert_eq!(sw2["sweep"]["executed"], false);
    assert_eq!(sw2["sweep"]["skipped_reason"], "cooldown_active");

    // Admin Infra Telemetry reports all subsystems
    let (st_tel, _, tel) = send_req(
        &app,
        "GET",
        "/v1/admin/infra/telemetry",
        &[("x-heav3ns-admin-key", ADMIN_KEY)],
        None,
    )
    .await;
    assert_eq!(st_tel, StatusCode::OK);
    assert_eq!(tel["workload"]["lanes"].as_array().unwrap().len(), 9);
    assert_eq!(tel["workload"]["audit_chain_valid"], true);
    assert_eq!(
        tel["economics"]["permits_acquired"],
        tel["economics"]["permits_released"]
    );
}
