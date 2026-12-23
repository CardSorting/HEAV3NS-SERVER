// [LAYER: UI]
//! Thin Axum adapter for GALXAI's 9-lane `WorkloadIsolationEngine` (`ADR-0015`).
//! Attaches `X-HEAV3NS-Workload-Lane`, `X-HEAV3NS-Lane-Limit`, `X-HEAV3NS-Lane-Circuit`,
//! `X-HEAV3NS-Work-Status`, and `X-HEAV3NS-Work-Sha256` diagnostic headers.

use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::{json, Value};

use crate::core::workload_isolation::{LanePermit, WorkClaimOutcome};
use crate::core::HeavensGameFabric;
use crate::domain::workload::{SideEffectClass, WorkloadLane};
use crate::ui::http_helpers::error_response;

pub async fn acquire_lane_permit(
    fabric: &HeavensGameFabric,
    lane: WorkloadLane,
    wait_ms: u64,
) -> Result<LanePermit, Response> {
    fabric
        .workload()
        .lane(lane)
        .try_acquire(wait_ms)
        .await
        .map_err(error_response)
}

pub fn attach_workload_headers(
    resp: &mut Response,
    permit: &LanePermit,
    work_status: Option<&str>,
    work_sha256: Option<&str>,
) {
    let hdrs = resp.headers_mut();
    hdrs.insert(
        "x-heav3ns-workload-lane",
        HeaderValue::from_static(permit.lane().as_str()),
    );
    if let Ok(v) = HeaderValue::from_str(&permit.current_limit().to_string()) {
        hdrs.insert("x-heav3ns-lane-limit", v);
    }
    hdrs.insert(
        "x-heav3ns-lane-circuit",
        HeaderValue::from_static(permit.circuit_state().as_str()),
    );
    if let Some(st) = work_status {
        if let Ok(v) = HeaderValue::from_str(st) {
            hdrs.insert("x-heav3ns-work-status", v);
        }
    }
    if let Some(h) = work_sha256 {
        if let Ok(v) = HeaderValue::from_str(h) {
            hdrs.insert("x-heav3ns-work-sha256", v);
        }
    }
}

/// Coordinates a fenced, idempotent endpoint mutation under `EndpointWorkCoordinator` (`ADR-0015`).
/// Returns `504` + `uncertain_reconcile_required` if an `ExternalMutating` call is held in
/// `UncertainCompletion`, or replays a verified receipt with `X-HEAV3NS-Work-Status: replayed_verified`.
pub async fn coordinate_fenced_mutation<F>(
    fabric: &HeavensGameFabric,
    lane: WorkloadLane,
    side_effect: SideEffectClass,
    scope: &str,
    caller_id: &str,
    idempotency_key: Option<&str>,
    exec: F,
) -> Response
where
    F: FnOnce() -> Result<(StatusCode, Value), crate::domain::error::ServerError>,
{
    let permit = match acquire_lane_permit(fabric, lane, 200).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };

    let Some(idem) = idempotency_key.map(str::trim).filter(|s| !s.is_empty()) else {
        let mut resp = match exec() {
            Ok((st, val)) => (st, Json(val)).into_response(),
            Err(e) => error_response(e),
        };
        attach_workload_headers(&mut resp, &permit, Some("direct"), None);
        let code = resp.status().as_u16();
        permit.record_http_status(code);
        return resp;
    };

    let coord = fabric.workload().coordinator();
    let work_key = crate::core::workload_isolation::EndpointWorkCoordinator::build_work_key(
        lane, scope, caller_id, idem,
    );

    match coord.claim_or_replay(lane, &work_key) {
        WorkClaimOutcome::ReplayedVerified(rec) => {
            let st = StatusCode::from_u16(rec.status_code).unwrap_or(StatusCode::OK);
            let mut resp = (st, Json(rec.body)).into_response();
            attach_workload_headers(&mut resp, &permit, Some("replayed_verified"), None);
            permit.record_http_status(st.as_u16());
            resp
        }
        WorkClaimOutcome::UncertainHold { work_key, .. } => {
            let mut resp = (
                StatusCode::GATEWAY_TIMEOUT,
                Json(json!({
                    "ok": false,
                    "retryable": false,
                    "error": {
                        "code": "uncertain_reconcile_required",
                        "message": "Previous mutating operation timed out in an uncertain state; operator reconciliation required before retry.",
                        "work_key": work_key,
                    }
                })),
            )
                .into_response();
            attach_workload_headers(
                &mut resp,
                &permit,
                Some("uncertain_reconcile_required"),
                None,
            );
            permit.record_http_status(504);
            resp
        }
        WorkClaimOutcome::Claimed {
            work_key,
            generation,
            fencing_token,
        } => match exec() {
            Ok((st, val)) => {
                let hash = coord
                    .commit_verified(
                        lane,
                        &work_key,
                        generation,
                        fencing_token,
                        st.as_u16(),
                        val.clone(),
                    )
                    .ok();
                let mut resp = (st, Json(val)).into_response();
                attach_workload_headers(
                    &mut resp,
                    &permit,
                    Some("committed_verified"),
                    hash.as_deref(),
                );
                permit.record_http_status(st.as_u16());
                resp
            }
            Err(err) => {
                if matches!(err, crate::domain::error::ServerError::Unavailable(_))
                    && side_effect == SideEffectClass::ExternalMutating
                {
                    let hash = coord.mark_uncertain_on_timeout(
                        lane,
                        side_effect,
                        &work_key,
                        generation,
                        fencing_token,
                    );
                    let mut resp = error_response(err);
                    attach_workload_headers(
                        &mut resp,
                        &permit,
                        Some("uncertain_reconcile_required"),
                        Some(&hash),
                    );
                    let code = resp.status().as_u16();
                    permit.record_http_status(code);
                    return resp;
                }
                let mut resp = error_response(err);
                attach_workload_headers(&mut resp, &permit, Some("failed"), None);
                let code = resp.status().as_u16();
                permit.record_http_status(code);
                resp
            }
        },
    }
}
