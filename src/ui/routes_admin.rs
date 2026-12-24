// [LAYER: UI]
//! Fail-closed Platform Admin Operations Command Center & Security Forensics routes.
//! Mirrors GALXAI's `admin_security_api.rs` & `storage_dr_api.rs` (`ADR-0011`, `ADR-0014`, `ADR-0015`).

use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::response::Response;
use axum::Json;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::core::lifecycle_gate::OperationalMode;
use crate::core::world_instance::{RealmResourceQuota, RealmStatus};
use crate::core::HeavensGameFabric;
use crate::domain::economics::EconomicContainmentPolicy;
use crate::domain::iap::{normalize_promo_code, PromoCodeRecord};
use crate::domain::observability::ObsSeverity;
use crate::domain::types::AccountStatus;
use crate::ui::http_helpers::{error_response, json_ok, require_platform_admin};

#[derive(Debug, Deserialize)]
pub struct ContainAccountPayload {
    pub status: AccountStatus,
    pub reason: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct LifecycleTransitionPayload {
    pub mode: OperationalMode,
    pub reason: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct SweepTriggerPayload {
    pub force: Option<bool>,
}

#[derive(Debug, Deserialize)]
pub struct ReconcileWorkloadPayload {
    pub work_key: String,
    pub resolved_status: Option<u16>,
    pub resolved_body: Option<Value>,
}

#[derive(Debug, Deserialize)]
pub struct UpdateContainmentPayload {
    pub expected_revision: u64,
    pub policy: EconomicContainmentPolicy,
}

#[derive(Debug, Deserialize)]
pub struct DlqReplayPayload {
    pub job_id: String,
}

#[derive(Debug, Deserialize)]
pub struct RealmQuarantinePayload {
    pub status: RealmStatus,
    pub reason: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct RealmQuotaPayload {
    pub max_players: usize,
    pub max_rooms: usize,
}

#[derive(Debug, Deserialize)]
pub struct UpsertPromoCodePayload {
    pub code: String,
    pub title: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub kching_amount: i64,
    #[serde(default)]
    pub astrals_amount: i64,
    #[serde(default)]
    pub blessing_days: i64,
    pub max_redemptions: Option<u64>,
    pub active: Option<bool>,
    pub expires_at_ms: Option<i64>,
}

pub async fn security_telemetry(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
) -> Response {
    if let Err(e) = require_platform_admin(&fabric, &headers) {
        return error_response(e);
    }
    let snapshot = fabric.telemetry().snapshot(100);
    json_ok(json!({ "ok": true, "telemetry": snapshot }))
}

pub async fn recent_audit(State(fabric): State<HeavensGameFabric>, headers: HeaderMap) -> Response {
    if let Err(e) = require_platform_admin(&fabric, &headers) {
        return error_response(e);
    }
    let events = fabric.ledger().list_recent_audits(100);
    json_ok(json!({ "ok": true, "events": events }))
}

#[derive(Debug, Deserialize)]
pub struct AdminChatLogsQuery {
    pub world_slug: Option<String>,
    pub channel: Option<String>,
    pub limit: Option<usize>,
}

/// Admin-only persisted chat & whisper log inspection (`GET /v1/admin/chat/logs`).
/// Strictly inaccessible to players so chat history stays durable server-side without appearing on relog.
pub async fn recent_chat_logs(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    axum::extract::Query(q): axum::extract::Query<AdminChatLogsQuery>,
) -> Response {
    if let Err(e) = require_platform_admin(&fabric, &headers) {
        return error_response(e);
    }
    let logs = fabric.ledger().list_recent_chat_logs(
        q.world_slug.as_deref(),
        q.channel.as_deref(),
        q.limit.unwrap_or(100),
    );
    json_ok(json!({ "ok": true, "count": logs.len(), "messages": logs }))
}

#[derive(Debug, Deserialize)]
pub struct AdminObsEventsQuery {
    pub severity: Option<String>,
    pub subsystem: Option<String>,
    pub limit: Option<usize>,
}

#[derive(Debug, Deserialize)]
pub struct AdminObsSessionsQuery {
    pub active_only: Option<bool>,
    pub limit: Option<usize>,
}

/// Executive live game observability summary (`GET /v1/admin/observability/summary`).
/// Zero-PII DAU/WAU/MAU, stickiness, D1/D7 retention, CCU, session p50/p95/p99, monetization & 14d trend.
pub async fn observability_summary(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
) -> Response {
    if let Err(e) = require_platform_admin(&fabric, &headers) {
        return error_response(e);
    }
    let summary = fabric.obs().summary(
        fabric.world_hub().total_online(),
        fabric.ledger().list_accounts().len() as u64,
    );
    json_ok(json!({ "ok": true, "observability": summary }))
}

/// Bounded ring-buffer structured observability events (`GET /v1/admin/observability/events`).
pub async fn observability_events(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    axum::extract::Query(q): axum::extract::Query<AdminObsEventsQuery>,
) -> Response {
    if let Err(e) = require_platform_admin(&fabric, &headers) {
        return error_response(e);
    }
    let sev = q.severity.as_deref().and_then(ObsSeverity::parse_label);
    let events = fabric
        .obs()
        .recent_events(sev, q.subsystem.as_deref(), q.limit.unwrap_or(100));
    json_ok(json!({
        "ok": true,
        "summary": fabric.obs().ring_summary(),
        "count": events.len(),
        "events": events,
    }))
}

/// Live & recently completed zero-PII gameplay sessions (`GET /v1/admin/observability/sessions`).
pub async fn observability_sessions(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    axum::extract::Query(q): axum::extract::Query<AdminObsSessionsQuery>,
) -> Response {
    if let Err(e) = require_platform_admin(&fabric, &headers) {
        return error_response(e);
    }
    let sessions = fabric
        .obs()
        .list_sessions(q.active_only.unwrap_or(false), q.limit.unwrap_or(50));
    json_ok(json!({
        "ok": true,
        "count": sessions.len(),
        "sessions": sessions,
    }))
}

pub async fn contain_account(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Path(account_id): Path<String>,
    Json(req): Json<ContainAccountPayload>,
) -> Response {
    let actor = match require_platform_admin(&fabric, &headers) {
        Ok(a) => a,
        Err(e) => return error_response(e),
    };
    match fabric.contain_account(&account_id, req.status, req.reason, &actor) {
        Ok((acc, termination)) => json_ok(json!({
            "ok": true,
            "account": {
                "account_id": acc.account_id,
                "username": acc.username,
                "status": acc.status,
                "session_version": acc.session_version,
                "containment_reason": acc.containment_reason,
            },
            "termination": termination,
        })),
        Err(e) => error_response(e),
    }
}

/// Unified Admin Operations Command Center Telemetry (`GET /v1/admin/infra/telemetry`).
pub async fn infra_telemetry(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
) -> Response {
    if let Err(e) = require_platform_admin(&fabric, &headers) {
        return error_response(e);
    }
    let (wal_latency, wal_pressure, wal_seq, wal_compactions) = fabric.ledger().wal_telemetry();
    let d1_mirror = fabric.ledger().d1_mirror_telemetry();
    let asset_lru = fabric.assets().cache_stats();
    let asset_compression = fabric.assets().compression_stats();
    let queue_overview = fabric.job_queue().overview();
    let workload = fabric.workload().overview();
    let lifecycle = fabric.lifecycle_gate().snapshot();
    let economics = fabric.economics().snapshot();
    let partitions = fabric.partitions().health_report();
    let last_sweep = fabric.sweeper().last_report();
    let (pvp_depth, dungeon_depth) = fabric.matchmaking().queue_depths();

    json_ok(json!({
        "ok": true,
        "ledger": {
            "backend": fabric.ledger().backend_label(),
            "wal_seq": wal_seq,
            "wal_generation": fabric.ledger().wal_generation(),
            "wal_compactions": wal_compactions,
            "wal_latency": wal_latency,
            "wal_pressure": wal_pressure,
            "d1_mirror": d1_mirror,
        },
        "asset_cache": asset_lru,
        "asset_compression": asset_compression,
        "job_queue": queue_overview,
        "workload": workload,
        "lifecycle": lifecycle,
        "economics": economics,
        "partitions": partitions,
        "sweeper": {
            "total_sweeps": fabric.sweeper().total_sweeps(),
            "last_report": last_sweep,
        },
        "game_runtime": {
            "active_presence": fabric.list_presence(None).len(),
            "world_instances_online": fabric.world_hub().total_online(),
            "world_sync": fabric.world_hub().telemetry(),
            "active_udp_peers": fabric.udp_relay().active_peer_count(),
            "stream_topics": fabric.stream_hub().active_topics(),
            "pvp_queue_depth": pvp_depth,
            "dungeon_queue_depth": dungeon_depth,
        },
        "engagement": fabric.obs().summary(
            fabric.world_hub().total_online(),
            fabric.ledger().list_accounts().len() as u64,
        )
    }))
}

pub async fn infra_workload(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
) -> Response {
    if let Err(e) = require_platform_admin(&fabric, &headers) {
        return error_response(e);
    }
    json_ok(json!({ "ok": true, "workload": fabric.workload().overview() }))
}

pub async fn infra_workload_reconcile(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Json(req): Json<ReconcileWorkloadPayload>,
) -> Response {
    let actor = match require_platform_admin(&fabric, &headers) {
        Ok(a) => a,
        Err(e) => return error_response(e),
    };
    match fabric.workload().coordinator().reconcile_uncertain(
        &req.work_key,
        req.resolved_status.unwrap_or(200),
        req.resolved_body
            .unwrap_or_else(|| json!({ "ok": true, "reconciled": true })),
        &actor,
    ) {
        Ok(hash) => json_ok(json!({
            "ok": true,
            "work_key": req.work_key,
            "audit_hash": hash,
        })),
        Err(e) => error_response(e),
    }
}

pub async fn infra_lifecycle(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Json(req): Json<LifecycleTransitionPayload>,
) -> Response {
    if let Err(e) = require_platform_admin(&fabric, &headers) {
        return error_response(e);
    }
    match fabric.transition_operational_mode(
        req.mode,
        req.reason.as_deref().unwrap_or("operator_transition"),
    ) {
        Ok(snap) => json_ok(json!({ "ok": true, "lifecycle": snap })),
        Err(e) => error_response(e),
    }
}

pub async fn infra_sweep(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Json(req): Json<SweepTriggerPayload>,
) -> Response {
    if let Err(e) = require_platform_admin(&fabric, &headers) {
        return error_response(e);
    }
    let report = fabric.run_full_sweep(req.force.unwrap_or(true));
    json_ok(json!({ "ok": true, "sweep": report }))
}

pub async fn queue_dlq_list(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
) -> Response {
    if let Err(e) = require_platform_admin(&fabric, &headers) {
        return error_response(e);
    }
    json_ok(json!({
        "ok": true,
        "overview": fabric.job_queue().overview(),
        "dlq": fabric.job_queue().list_dlq(100),
    }))
}

pub async fn queue_dlq_replay(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Json(req): Json<DlqReplayPayload>,
) -> Response {
    if let Err(e) = require_platform_admin(&fabric, &headers) {
        return error_response(e);
    }
    match fabric.job_queue().replay_dlq(&req.job_id) {
        Ok(Some(job)) => json_ok(json!({ "ok": true, "replayed": true, "job": job })),
        Ok(None) => json_ok(json!({ "ok": false, "replayed": false })),
        Err(e) => error_response(e),
    }
}

pub async fn queue_heal(State(fabric): State<HeavensGameFabric>, headers: HeaderMap) -> Response {
    if let Err(e) = require_platform_admin(&fabric, &headers) {
        return error_response(e);
    }
    let report = fabric.job_queue().audit_and_heal();
    json_ok(json!({ "ok": true, "report": report }))
}

pub async fn get_economic_containment(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
) -> Response {
    if let Err(e) = require_platform_admin(&fabric, &headers) {
        return error_response(e);
    }
    json_ok(json!({ "ok": true, "containment": fabric.economics().snapshot() }))
}

pub async fn put_economic_containment(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Json(req): Json<UpdateContainmentPayload>,
) -> Response {
    let actor = match require_platform_admin(&fabric, &headers) {
        Ok(a) => a,
        Err(e) => return error_response(e),
    };
    match fabric.update_economic_policy_cas(req.expected_revision, req.policy, &actor) {
        Ok(updated) => json_ok(json!({ "ok": true, "policy": updated })),
        Err(e) => error_response(e),
    }
}

pub async fn settlement_audit(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
) -> Response {
    if let Err(e) = require_platform_admin(&fabric, &headers) {
        return error_response(e);
    }
    let report = fabric.settlement().generate_finality_audit(&fabric);
    json_ok(json!({ "ok": true, "report": report }))
}

pub async fn settlement_outcomes(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
) -> Response {
    if let Err(e) = require_platform_admin(&fabric, &headers) {
        return error_response(e);
    }
    let outcomes = fabric.ledger().list_tx_outcomes(200);
    json_ok(json!({ "ok": true, "outcomes": outcomes }))
}

pub async fn session_bridge_status(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
) -> Response {
    if let Err(e) = require_platform_admin(&fabric, &headers) {
        return error_response(e);
    }
    let bridge = fabric.session_bridge_telemetry();
    json_ok(json!({ "ok": true, "session_bridge": bridge }))
}

pub async fn infra_partitions(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
) -> Response {
    if let Err(e) = require_platform_admin(&fabric, &headers) {
        return error_response(e);
    }
    json_ok(json!({ "ok": true, "partitions": fabric.partitions().health_report() }))
}

pub async fn persistence_dr_verify(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
) -> Response {
    if let Err(e) = require_platform_admin(&fabric, &headers) {
        return error_response(e);
    }
    match fabric.ledger().verify_dr_snapshot_roundtrip() {
        Ok(report) => json_ok(json!({ "ok": true, "dr": report })),
        Err(e) => error_response(e),
    }
}

pub async fn persistence_mirror_replay(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
) -> Response {
    if let Err(e) = require_platform_admin(&fabric, &headers) {
        return error_response(e);
    }
    match fabric.ledger().replay_unresolved_d1_mirrors() {
        Ok(replayed) => json_ok(json!({
            "ok": true,
            "replayed": replayed,
            "d1_mirror": fabric.ledger().d1_mirror_telemetry(),
        })),
        Err(e) => error_response(e),
    }
}

pub async fn persistence_compact(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
) -> Response {
    if let Err(e) = require_platform_admin(&fabric, &headers) {
        return error_response(e);
    }
    match fabric.ledger().flush_durable() {
        Ok(()) => json_ok(json!({
            "ok": true,
            "wal_generation": fabric.ledger().wal_generation(),
        })),
        Err(e) => error_response(e),
    }
}

/// Internal Cloudflare Cron maintenance trigger (`POST /internal/storage/maintenance`),
/// fail-closed gated by constant-time `x-heav3ns-internal-secret` (`ADR-0014`).
pub async fn internal_storage_maintenance(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
) -> Response {
    let secret = headers
        .get("x-heav3ns-internal-secret")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !fabric.vault().verify_internal_secret(secret) {
        return error_response(crate::domain::error::ServerError::Forbidden(
            "Invalid internal maintenance secret.".to_string(),
        ));
    }
    let report = fabric.run_full_sweep(false);
    json_ok(json!({ "ok": true, "sweep": report }))
}

/// Multi-tenant Realm Quarantine / Recovery (`POST /v1/admin/realms/:realm_id/quarantine`, `ADR-0009`).
/// Quarantining a single realm bumps its `generation_epoch` and disconnects ONLY that realm's live sockets.
pub async fn set_realm_quarantine(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Path(realm_id): Path<String>,
    Json(req): Json<RealmQuarantinePayload>,
) -> Response {
    if let Err(e) = require_platform_admin(&fabric, &headers) {
        return error_response(e);
    }
    match req.status {
        RealmStatus::Quarantined => {
            let (realm, evicted_peers) = fabric.world_hub().quarantine_realm(
                &realm_id,
                req.reason.as_deref().unwrap_or("operator_quarantine"),
            );
            json_ok(json!({
                "ok": true,
                "realm": realm,
                "evicted_peers": evicted_peers,
            }))
        }
        RealmStatus::Active => {
            let realm = fabric.world_hub().recover_realm(&realm_id);
            json_ok(json!({
                "ok": true,
                "realm": realm,
                "evicted_peers": 0,
            }))
        }
    }
}

/// Multi-tenant Realm Telemetry & Boundary Fault Attribution (`GET /v1/admin/realms/telemetry`).
pub async fn realms_telemetry(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
) -> Response {
    if let Err(e) = require_platform_admin(&fabric, &headers) {
        return error_response(e);
    }
    json_ok(json!({
        "ok": true,
        "telemetry": fabric.world_hub().telemetry(),
        "realms": fabric.world_hub().realm_telemetry(),
        "attribution_events": fabric.world_hub().attribution_events(100),
    }))
}

/// Per-realm Resource Quota configuration (`PUT /v1/admin/realms/:realm_id/quota`, `ADR-0009`).
pub async fn set_realm_quota(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Path(realm_id): Path<String>,
    Json(req): Json<RealmQuotaPayload>,
) -> Response {
    if let Err(e) = require_platform_admin(&fabric, &headers) {
        return error_response(e);
    }
    match fabric.world_hub().set_realm_quota(
        &realm_id,
        RealmResourceQuota {
            max_players: req.max_players,
            max_rooms: req.max_rooms,
        },
    ) {
        Ok(realm) => json_ok(json!({ "ok": true, "realm": realm })),
        Err(e) => error_response(e),
    }
}

/// Lists all promotional coupon codes (`GET /v1/admin/promo-codes`).
pub async fn list_promo_codes(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
) -> Response {
    if let Err(e) = require_platform_admin(&fabric, &headers) {
        return error_response(e);
    }
    let codes = fabric.ledger().list_promo_codes();
    json_ok(json!({
        "ok": true,
        "count": codes.len(),
        "promo_codes": codes,
    }))
}

/// Creates or updates a promotional coupon code (`POST /v1/admin/promo-codes`).
pub async fn upsert_promo_code(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Json(req): Json<UpsertPromoCodePayload>,
) -> Response {
    let actor = match require_platform_admin(&fabric, &headers) {
        Ok(a) => a,
        Err(e) => return error_response(e),
    };
    let code = match normalize_promo_code(&req.code) {
        Ok(c) => c,
        Err(msg) => return error_response(crate::domain::error::ServerError::Validation(msg)),
    };
    let rec = PromoCodeRecord {
        code,
        title: req.title,
        description: req.description,
        kching_amount: req.kching_amount,
        astrals_amount: req.astrals_amount,
        blessing_days: req.blessing_days,
        max_redemptions: req.max_redemptions,
        redemption_count: 0,
        active: req.active.unwrap_or(true),
        expires_at_ms: req.expires_at_ms,
        created_by: actor,
        created_at: String::new(),
        updated_at: String::new(),
    };
    match fabric.ledger().upsert_promo_code(rec) {
        Ok(saved) => json_ok(json!({ "ok": true, "promo_code": saved })),
        Err(e) => error_response(e),
    }
}

/// Immediately deactivates a promotional coupon code (`POST /v1/admin/promo-codes/:code/deactivate`).
pub async fn deactivate_promo_code(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Path(code): Path<String>,
) -> Response {
    if let Err(e) = require_platform_admin(&fabric, &headers) {
        return error_response(e);
    }
    let normalized = match normalize_promo_code(&code) {
        Ok(c) => c,
        Err(msg) => return error_response(crate::domain::error::ServerError::Validation(msg)),
    };
    let Some(mut rec) = fabric.ledger().find_promo_code(&normalized) else {
        return error_response(crate::domain::error::ServerError::NotFound(format!(
            "Promo code '{normalized}' not found."
        )));
    };
    rec.active = false;
    match fabric.ledger().upsert_promo_code(rec) {
        Ok(saved) => json_ok(json!({ "ok": true, "promo_code": saved })),
        Err(e) => error_response(e),
    }
}
