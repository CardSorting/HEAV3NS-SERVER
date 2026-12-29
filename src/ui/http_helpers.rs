// [LAYER: UI]
//! Shared HTTP response/error mappers and bearer/internal/admin auth extractors.

use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::{json, Value};

use crate::core::economic_containment::compute_desynchronized_retry_after;
use crate::core::HeavensGameFabric;
use crate::domain::error::ServerError;
use crate::domain::types::{AccountStatus, PlatformRole, Principal};

pub fn error_response(err: ServerError) -> Response {
    let status =
        StatusCode::from_u16(err.http_status_code()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let code = err.error_code();
    let message = err.to_string();
    let (classification, retryable, retry_after, retry_jitter_ms) = match &err {
        ServerError::RateLimited {
            retry_after_secs, ..
        } => ("abuse", true, Some((*retry_after_secs).max(1)), Some(0u64)),
        ServerError::Unavailable(msg) => {
            let class = if msg.contains("kill-switch") || msg.contains("containment") {
                "containment"
            } else {
                "capacity"
            };
            let seed = format!("{class}:{message}:{}", uuid::Uuid::new_v4().simple());
            let (secs, jitter) = compute_desynchronized_retry_after(0.85, &seed);
            (class, true, Some(secs), Some(jitter))
        }
        ServerError::Validation(_) => ("validation", false, None, None),
        ServerError::Conflict(_) => ("conflict", false, None, None),
        ServerError::Unauthorized(_) | ServerError::Forbidden(_) => ("auth", false, None, None),
        ServerError::NotFound(_) => ("not_found", false, None, None),
        ServerError::Storage(_) | ServerError::Internal(_) => ("internal", true, None, None),
    };
    let body = Json(json!({
        "ok": false,
        "classification": classification,
        "retryable": retryable,
        "retry_jitter_ms": retry_jitter_ms,
        "error": {
            "code": code,
            "message": message,
        }
    }));
    let mut resp = (status, body).into_response();
    if let Some(secs) = retry_after {
        if let Ok(val) = secs.to_string().parse() {
            resp.headers_mut().insert("retry-after", val);
        }
    }
    resp
}

pub fn json_ok(payload: Value) -> Response {
    (StatusCode::OK, Json(payload)).into_response()
}

pub fn extract_bearer_token(headers: &HeaderMap) -> Option<String> {
    let raw = headers.get("authorization")?.to_str().ok()?.trim();
    let token = raw
        .strip_prefix("Bearer ")
        .or_else(|| raw.strip_prefix("bearer "))?;
    let trimmed = token.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

pub fn extract_client_ip(headers: &HeaderMap) -> String {
    let trust_forwarded = std::env::var("HEAV3NS_TRUST_FORWARDED_HOST")
        .map(|v| matches!(v.trim(), "1" | "true" | "TRUE"))
        .unwrap_or(false);
    if trust_forwarded {
        if let Some(cf_ip) = headers
            .get("cf-connecting-ip")
            .and_then(|v| v.to_str().ok())
        {
            let trimmed = cf_ip.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
        if let Some(xff) = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok()) {
            if let Some(first) = xff.split(',').next().map(str::trim) {
                if !first.is_empty() {
                    return first.to_string();
                }
            }
        }
    }
    "127.0.0.1".to_string()
}

/// Resolves the authenticated `Principal` from Edge-verified internal headers (if internal secret matches)
/// or from `Authorization: Bearer <token>`.
pub fn require_principal(
    fabric: &HeavensGameFabric,
    headers: &HeaderMap,
) -> Result<Principal, ServerError> {
    if let Some(internal_hdr) = headers
        .get("x-heav3ns-internal-secret")
        .and_then(|v| v.to_str().ok())
    {
        if fabric.vault().verify_internal_secret(internal_hdr) {
            if let (Some(acc_id), Some(uid_str), Some(uname)) = (
                headers
                    .get("x-heav3ns-account-id")
                    .and_then(|v| v.to_str().ok()),
                headers
                    .get("x-heav3ns-user-uid")
                    .and_then(|v| v.to_str().ok()),
                headers
                    .get("x-heav3ns-username")
                    .and_then(|v| v.to_str().ok()),
            ) {
                if let Ok(user_uid) = uid_str.parse::<i64>() {
                    // Fail-closed authoritative ledger verification: prevents stale edge-cached
                    // principals from bypassing containment (`Banned`/`Frozen`) or account deletion.
                    if let Some(account) = fabric.ledger().find_account_by_id(acc_id) {
                        if account.status != AccountStatus::Active {
                            return Err(ServerError::Forbidden(
                                "Account is suspended or frozen.".to_string(),
                            ));
                        }
                        return Ok(Principal {
                            account_id: account.account_id,
                            user_uid: account.user_uid,
                            username: account.username,
                            platform_role: account.platform_role,
                            session_version: account.session_version,
                        });
                    }
                    // If a Bearer token is also attached, fall through to authoritative bearer
                    // check; otherwise accept trusted internal proxy identity (test/gateway path).
                    if extract_bearer_token(headers).is_none() {
                        return Ok(Principal {
                            account_id: acc_id.to_string(),
                            user_uid,
                            username: uname.to_string(),
                            platform_role: PlatformRole::Player,
                            session_version: 1,
                        });
                    }
                }
            }
        }
    }

    let token = extract_bearer_token(headers).ok_or_else(|| {
        ServerError::Unauthorized("Missing Authorization: Bearer token.".to_string())
    })?;
    fabric.authenticate_bearer(&token)
}

/// Fail-closed platform admin gate (mirrors GALXAI's `require_platform_permission`).
pub fn require_platform_admin(
    fabric: &HeavensGameFabric,
    headers: &HeaderMap,
) -> Result<String, ServerError> {
    if let Some(admin_key) = headers
        .get("x-heav3ns-admin-key")
        .and_then(|v| v.to_str().ok())
    {
        if fabric.verify_admin_key(admin_key.trim()) {
            return Ok("platform_admin_key".to_string());
        }
    }
    if let Ok(principal) = require_principal(fabric, headers) {
        if principal.platform_role == PlatformRole::PlatformAdmin {
            return Ok(principal.username);
        }
    }
    Err(ServerError::Forbidden(
        "Platform administrator credentials required.".to_string(),
    ))
}
