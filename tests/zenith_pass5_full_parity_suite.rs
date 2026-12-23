// [LAYER: UI]
//! Pass 5 Full GALXAI Infrastructure Parity Adversarial Proof Suite:
//! 1. `GALX-D1-MIRROR-RELIABILITY`: Fault-injected D1 outage captures batches in bounded dead-letter
//!    ring with zero silent loss (`d1_mirror_lag == 3`), then `replay_unresolved_d1_mirrors()` drains
//!    all 3 in exact FIFO seq order (`d1_mirror_lag == 0`, `replay_count == 3`).
//! 2. `ADR-0004` Immutable Match Event Segments & SHA-256 `MatchResultManifest` with `adaptive_codec`
//!    compression + duplicate-seq `409 Conflict` fail-closed guard.
//! 3. `ADR-0014` `GSTR\x01` DR Snapshot Verification (`GET /v1/admin/persistence/dr/verify`),
//!    explicit compaction (`POST /v1/admin/persistence/compact`), mirror replay endpoint, and
//!    fail-closed Cron `/internal/storage/maintenance`.
//! 4. `REPORT-045` Multi-Lane `PartitionedRealmRouter` deterministic `fnv1a-64-utf8-v1` routing &
//!    single-lane fault containment (failing one lane never disrupts healthy sibling lanes).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use parking_lot::Mutex;
use serde_json::{json, Value};
use tower::ServiceExt;

use heav3ns_server::api::build_router;
use heav3ns_server::domain::interfaces::IGameLedger;
use heav3ns_server::domain::partition_lanes::{
    deterministic_lane_index, LaneHealthStatus, MatchEventSegment, MatchResultManifest,
};
use heav3ns_server::infrastructure::d1_mirror::{
    D1MirrorBatch, D1MirrorDispatcher, D1MirrorTransport,
};
use heav3ns_server::infrastructure::ledger::HybridGameLedger;
use heav3ns_server::plumbing::crypto::sha256_hex;
use heav3ns_server::{build_fabric, build_in_memory_fabric, ServerRuntimeConfig};

struct FaultInjectableD1Transport {
    fail_transient: AtomicBool,
    delivered_seqs: Mutex<Vec<u64>>,
}

impl FaultInjectableD1Transport {
    fn new(fail_initially: bool) -> Self {
        Self {
            fail_transient: AtomicBool::new(fail_initially),
            delivered_seqs: Mutex::new(Vec::new()),
        }
    }
}

impl D1MirrorTransport for FaultInjectableD1Transport {
    fn send_batch(&self, batch: &D1MirrorBatch) -> Result<(), (Option<u16>, String)> {
        if self.fail_transient.load(Ordering::Acquire) {
            return Err((Some(503), "D1 temporary overload".to_string()));
        }
        self.delivered_seqs.lock().push(batch.seq);
        Ok(())
    }
}

async fn send_req(
    app: &axum::Router,
    method: &str,
    uri: &str,
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    let mut b = Request::builder().method(method).uri(uri);
    for (k, v) in headers {
        b = b.header(*k, *v);
    }
    let resp = app
        .clone()
        .oneshot(b.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let parsed: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, parsed)
}

#[test]
fn pass5_d1_mirror_fault_injection_zero_silent_loss_and_ordered_fifo_replay() {
    let transport = Arc::new(FaultInjectableD1Transport::new(true));
    let dispatcher = Arc::new(D1MirrorDispatcher::with_transport(transport.clone()));
    let ledger = HybridGameLedger::in_memory().with_d1_mirror(dispatcher);

    // Commit 3 accounts while D1 mirror is suffering 503 outages
    ledger.create_account("mir_hero_1", "hash1").unwrap();
    ledger.create_account("mir_hero_2", "hash2").unwrap();
    ledger.create_account("mir_hero_3", "hash3").unwrap();

    let tel_during = ledger.d1_mirror_telemetry();
    assert!(tel_during.enabled);
    assert_eq!(tel_during.authoritative_seq, 3);
    assert_eq!(tel_during.mirrored_seq, 0);
    assert_eq!(tel_during.d1_mirror_lag, 3);
    assert_eq!(tel_during.unresolved_mirror_count, 3);
    assert!(tel_during.d1_mirror_failures >= 1);

    // D1 recovers -> ordered FIFO replay drains all 3 batches with zero loss
    transport.fail_transient.store(false, Ordering::Release);
    let replayed = ledger.replay_unresolved_d1_mirrors().unwrap();
    assert_eq!(replayed, 3);

    let tel_after = ledger.d1_mirror_telemetry();
    assert_eq!(tel_after.d1_mirror_lag, 0);
    assert_eq!(tel_after.mirrored_seq, 3);
    assert_eq!(tel_after.unresolved_mirror_count, 0);
    assert_eq!(tel_after.replay_count, 3);
    assert_eq!(*transport.delivered_seqs.lock(), vec![1, 2, 3]);
}

#[test]
fn pass5_adr0004_immutable_match_event_segments_manifest_sha256_and_compression() {
    let fabric = build_in_memory_fabric();
    let store = fabric.assets();

    let mut seg_keys = Vec::new();
    for seq in 1..=3u64 {
        let key = store
            .append_match_event_segment(
                "velder",
                "match_velder_001",
                MatchEventSegment {
                    seq,
                    match_id: "match_velder_001".to_string(),
                    event_type: format!("combat.wave_{seq}"),
                    payload: json!({ "damage": seq * 15_000, "combo": seq * 25 }),
                    created_at: chrono::Utc::now().to_rfc3339(),
                },
            )
            .expect("append unique event segment");
        seg_keys.push(key);
    }

    // Re-appending existing seq=2 MUST fail closed (409 Conflict)
    let dup_err = store
        .append_match_event_segment(
            "velder",
            "match_velder_001",
            MatchEventSegment {
                seq: 2,
                match_id: "match_velder_001".to_string(),
                event_type: "tampered".to_string(),
                payload: json!({}),
                created_at: chrono::Utc::now().to_rfc3339(),
            },
        )
        .expect_err("duplicate immutable event segment must fail closed");
    assert_eq!(dup_err.http_status_code(), 409);

    // Cursor replay after_seq=1 returns strictly [2, 3]
    let replayed = store.list_match_event_segments("velder", "match_velder_001", 1);
    assert_eq!(replayed.len(), 2);
    assert_eq!(replayed[0].seq, 2);
    assert_eq!(replayed[1].seq, 3);

    // Result Manifest SHA-256 verification + adaptive compression roundtrip
    let result_val = json!({
        "rank": "SS",
        "clear_time_secs": 112,
        "loot": ["velder_royal_gem", "velder_royal_gem", "velder_royal_gem", "astral_shard"]
    });
    let result_bytes = serde_json::to_vec(&result_val).unwrap();
    let result_sha = sha256_hex(&result_bytes);
    let manifest = MatchResultManifest {
        match_id: "match_velder_001".to_string(),
        realm: "velder".to_string(),
        input_checksum_sha256: sha256_hex(b"velder_stage_30000"),
        result_checksum_sha256: result_sha.clone(),
        event_segment_keys: seg_keys,
        terminal_status: "cleared".to_string(),
        result: result_val,
        created_at: chrono::Utc::now().to_rfc3339(),
    };
    let man_key = store.store_match_result_and_manifest(manifest).unwrap();
    assert!(man_key.ends_with("/manifest.json"));

    let loaded = store
        .load_match_manifest("velder", "match_velder_001")
        .expect("manifest must load cleanly");
    assert_eq!(loaded.result_checksum_sha256, result_sha);
    assert_eq!(loaded.event_segment_keys.len(), 3);

    let comp_stats = store.compression_stats();
    assert_eq!(comp_stats.conditional_puts_accepted, 3);
    assert_eq!(comp_stats.conditional_puts_conflict, 1);
    assert!(comp_stats.raw_bytes_stored > 0);
}

#[tokio::test]
async fn pass5_partition_fault_isolation_dr_verify_and_internal_maintenance_gate() {
    let tmp = std::env::temp_dir().join(format!(
        "heav3ns_pass5_dr_{}",
        uuid::Uuid::new_v4().simple()
    ));
    let fabric = build_fabric(ServerRuntimeConfig {
        data_dir: Some(tmp.clone()),
        admin_key: "pass5-admin-key".to_string(),
        internal_secret: "pass5-internal-secret-1234".to_string(),
        ..ServerRuntimeConfig::default()
    })
    .unwrap();
    let _ = fabric.register_account("dr_hero_1", "PassDr!2026").unwrap();

    // REPORT-045 Partition Routing & Fault Containment
    let (ctrl_lane, _) = fabric.partitions().route_control_op().unwrap();
    assert_eq!(ctrl_lane, 0, "control ops must always route to lane 0");

    // Pick a non-zero lane and fault-isolate it -> ONLY that lane rejects, sibling lanes stay healthy
    let target_domain = "realm_velder_hot";
    let target_lane = deterministic_lane_index(target_domain, fabric.partitions().lane_count());
    let healthy_lane = (target_lane + 1) % fabric.partitions().lane_count();
    fabric
        .partitions()
        .set_lane_health(target_lane, LaneHealthStatus::Failed)
        .unwrap();
    assert!(fabric.partitions().route_domain_op(target_domain).is_err());

    // Find a domain hashing to healthy_lane and verify uninterrupted service
    let mut healthy_domain = String::new();
    for i in 0..64 {
        let cand = format!("realm_healthy_{i}");
        if deterministic_lane_index(&cand, fabric.partitions().lane_count()) == healthy_lane {
            healthy_domain = cand;
            break;
        }
    }
    assert!(!healthy_domain.is_empty());
    let (routed_idx, _) = fabric
        .partitions()
        .route_domain_op(&healthy_domain)
        .unwrap();
    assert_eq!(routed_idx, healthy_lane);

    let app = build_router(fabric.clone());
    let admin_hdr = [("x-heav3ns-admin-key", "pass5-admin-key")];

    // GET /v1/admin/infra/partitions
    let (st_p, parts) = send_req(&app, "GET", "/v1/admin/infra/partitions", &admin_hdr).await;
    assert_eq!(st_p, StatusCode::OK);
    assert_eq!(parts["partitions"]["routing_version"], "fnv1a-64-utf8-v1");
    assert_eq!(parts["partitions"]["failed_lanes"], 1);
    assert_eq!(parts["partitions"]["active_lanes"], 3);

    // GET /v1/admin/persistence/dr/verify (GSTR\x01 compressed roundtrip + SHA-256 verification)
    let (st_dr, dr) = send_req(&app, "GET", "/v1/admin/persistence/dr/verify", &admin_hdr).await;
    assert_eq!(st_dr, StatusCode::OK);
    assert_eq!(dr["dr"]["verified"], true);
    assert_eq!(dr["dr"]["accounts_count"], 1);
    assert_eq!(dr["dr"]["sha256_hex"].as_str().unwrap().len(), 64);

    // POST /v1/admin/persistence/compact -> rotates WAL Gen 1 -> Gen 2
    let (st_cmp, cmp) = send_req(&app, "POST", "/v1/admin/persistence/compact", &admin_hdr).await;
    assert_eq!(st_cmp, StatusCode::OK);
    assert_eq!(cmp["wal_generation"], 2);

    // POST /internal/storage/maintenance fails closed without secret (403), succeeds with valid secret (200)
    let (st_unauth, _) = send_req(&app, "POST", "/internal/storage/maintenance", &[]).await;
    assert_eq!(st_unauth, StatusCode::FORBIDDEN);

    let (st_ok, maint) = send_req(
        &app,
        "POST",
        "/internal/storage/maintenance",
        &[("x-heav3ns-internal-secret", "pass5-internal-secret-1234")],
    )
    .await;
    assert_eq!(st_ok, StatusCode::OK);
    assert_eq!(maint["sweep"]["executed"], true);

    let _ = std::fs::remove_dir_all(&tmp);
}
