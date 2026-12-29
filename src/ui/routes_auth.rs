// [LAYER: UI]
//! Authentication & session management routes (`/v1/login/register`, `/v1/auth/*`).

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Deserialize;
use serde_json::json;

use crate::core::HeavensGameFabric;
use crate::domain::error::ServerError;
use crate::ui::http_helpers::{
    error_response, extract_bearer_token, extract_client_ip, json_ok, require_principal,
};

#[derive(Debug, Deserialize)]
pub struct CredentialsPayload {
    pub username: String,
    pub password: String,
}

#[derive(Debug, Deserialize)]
pub struct DeleteAccountPayload {
    pub confirm_username: String,
    pub reason: Option<String>,
}

/// Idempotent registration endpoint matching `HEAV3NS-CLIENT` `ProductionWsTransport` & `live-server-proof.mjs`.
pub async fn legacy_register(
    State(fabric): State<HeavensGameFabric>,
    Json(req): Json<CredentialsPayload>,
) -> Response {
    let fabric_blocking = fabric.clone();
    let username = req.username;
    let password = req.password;
    let result =
        tokio::task::spawn_blocking(move || fabric_blocking.register_account(&username, &password))
            .await
            .unwrap_or_else(|e| Err(ServerError::Internal(format!("auth worker error: {e}"))));
    match result {
        Ok((acc, token)) => (
            StatusCode::CREATED,
            Json(json!({
                "ok": true,
                "account_id": acc.account_id,
                "user_uid": acc.user_uid,
                "username": acc.username,
                "token": token,
            })),
        )
            .into_response(),
        Err(ServerError::Conflict(msg)) => (
            StatusCode::CONFLICT,
            Json(json!({
                "ok": false,
                "already_exists": true,
                "error": { "code": "conflict", "message": msg }
            })),
        )
            .into_response(),
        Err(err) => error_response(err),
    }
}

pub async fn register(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Json(req): Json<CredentialsPayload>,
) -> Response {
    let client_ip = extract_client_ip(&headers);
    let fabric_blocking = fabric.clone();
    let username = req.username;
    let password = req.password;
    let result = tokio::task::spawn_blocking(move || {
        fabric_blocking.register_account_with_ip(&username, &password, &client_ip)
    })
    .await
    .unwrap_or_else(|e| Err(ServerError::Internal(format!("auth worker error: {e}"))));
    match result {
        Ok((acc, token)) => {
            let profile = fabric.ledger().get_or_init_profile(&acc.account_id).ok();
            (
                StatusCode::CREATED,
                Json(json!({
                    "ok": true,
                    "token": token,
                    "account": {
                        "account_id": acc.account_id,
                        "user_uid": acc.user_uid,
                        "username": acc.username,
                        "status": acc.status,
                        "platform_role": acc.platform_role,
                    },
                    "profile": profile,
                })),
            )
                .into_response()
        }
        Err(err) => error_response(err),
    }
}

pub async fn login(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Json(req): Json<CredentialsPayload>,
) -> Response {
    let client_ip = extract_client_ip(&headers);
    let fabric_blocking = fabric.clone();
    let username = req.username;
    let password = req.password;
    let result = tokio::task::spawn_blocking(move || {
        fabric_blocking.login_account(&username, &password, &client_ip)
    })
    .await
    .unwrap_or_else(|e| Err(ServerError::Internal(format!("auth worker error: {e}"))));
    match result {
        Ok((acc, token)) => {
            let profile = fabric.ledger().get_or_init_profile(&acc.account_id).ok();
            json_ok(json!({
                "ok": true,
                "token": token,
                "account": {
                    "account_id": acc.account_id,
                    "user_uid": acc.user_uid,
                    "username": acc.username,
                    "status": acc.status,
                    "platform_role": acc.platform_role,
                },
                "profile": profile,
            }))
        }
        Err(err) => error_response(err),
    }
}

pub async fn logout(State(fabric): State<HeavensGameFabric>, headers: HeaderMap) -> Response {
    if let Some(tok) = extract_bearer_token(&headers) {
        let _ = fabric.logout_bearer(&tok);
    }
    json_ok(json!({ "ok": true }))
}

pub async fn revoke_all_sessions(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
) -> Response {
    let principal = match require_principal(&fabric, &headers) {
        Ok(p) => p,
        Err(e) => return error_response(e),
    };
    match fabric.revoke_all_account_sessions(&principal.account_id, "user_revoke_all") {
        Ok((revoked_http, termination)) => json_ok(json!({
            "ok": true,
            "revoked_http_sessions": revoked_http,
            "termination": termination,
        })),
        Err(e) => error_response(e),
    }
}

pub async fn me(State(fabric): State<HeavensGameFabric>, headers: HeaderMap) -> Response {
    let principal = match require_principal(&fabric, &headers) {
        Ok(p) => p,
        Err(e) => return error_response(e),
    };
    let profile = match fabric.get_profile(&principal) {
        Ok(p) => p,
        Err(e) => return error_response(e),
    };
    let guild = fabric
        .ledger()
        .find_guild_for_account(&principal.account_id);
    json_ok(json!({
        "ok": true,
        "principal": principal,
        "profile": profile,
        "guild": guild,
    }))
}

/// Apple Guideline 5.1.1(v) & Google Play compliant self-service Account Deletion (`DELETE /v1/auth/account`).
pub async fn delete_account(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Json(req): Json<DeleteAccountPayload>,
) -> Response {
    let principal = match require_principal(&fabric, &headers) {
        Ok(p) => p,
        Err(e) => return error_response(e),
    };
    match fabric.delete_account_self(&principal, &req.confirm_username, req.reason.as_deref()) {
        Ok((acc, termination)) => json_ok(json!({
            "ok": true,
            "deleted": true,
            "account_id": acc.account_id,
            "username": acc.username,
            "termination": termination,
        })),
        Err(e) => error_response(e),
    }
}
