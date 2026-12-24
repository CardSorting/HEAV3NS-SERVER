// [LAYER: UI]
//! Mobile In-App Purchase (Apple StoreKit 2 + Google Play Billing v7), Catalog, Restore,
//! Atomic `K-Ching -> Astrals` Conversion, and Store Refund Webhook routes.

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::core::HeavensGameFabric;
use crate::domain::iap::{build_catalog_for_claimed, IapWebhookEvent};
use crate::domain::interfaces::GooglePlayReceiptRequest;
use crate::domain::workload::WorkloadLane;
use crate::ui::http_helpers::{error_response, extract_bearer_token, json_ok, require_principal};
use crate::ui::workload_guard::{acquire_lane_permit, attach_workload_headers};

#[derive(Debug, Deserialize)]
pub struct AppleVerifyPayload {
    pub signed_transaction_info: String,
}

#[derive(Debug, Deserialize)]
pub struct GoogleVerifyPayload {
    pub package_name: Option<String>,
    pub product_id: String,
    pub purchase_token: String,
    pub order_id: Option<String>,
    pub obfuscated_account_id: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct SandboxVerifyPayload {
    pub product_id: String,
    pub tx_id: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct RestoreReceiptItem {
    pub platform: String,
    pub signed_transaction_info: Option<String>,
    pub package_name: Option<String>,
    pub product_id: Option<String>,
    pub purchase_token: Option<String>,
    pub order_id: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct RestorePurchasesPayload {
    pub receipts: Option<Vec<RestoreReceiptItem>>,
}

#[derive(Debug, Deserialize)]
pub struct ConvertKcPayload {
    pub amount_kc: i64,
}

#[derive(Debug, Deserialize)]
pub struct RedeemPromoPayload {
    pub code: String,
}

#[derive(Debug, Deserialize)]
pub struct AppleNotificationPayload {
    #[serde(rename = "signedPayload")]
    pub signed_payload: String,
}

/// Returns canonical cross-platform IAP catalog + per-account first-time 2x bonus flags & Blessing expiry.
pub async fn get_iap_catalog(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
) -> Response {
    let mut claimed_skus = Vec::new();
    let mut promo_history: Vec<Value> = Vec::new();
    let mut kching_balance = 0i64;
    let mut paid_kching = 0i64;
    let mut bonus_kching = 0i64;
    let mut astrals = 0i64;
    let mut blessing_expires_at_ms: Option<i64> = None;

    if let Some(tok) = extract_bearer_token(&headers) {
        if let Ok(principal) = fabric.authenticate_bearer(&tok) {
            if let Ok(profile) = fabric.get_profile(&principal) {
                kching_balance = profile.kching_balance;
                if let Some(cs) = profile.cashshop_json.as_object() {
                    paid_kching = cs.get("paid_kching").and_then(Value::as_i64).unwrap_or(0);
                    bonus_kching = cs.get("bonus_kching").and_then(Value::as_i64).unwrap_or(0);
                    blessing_expires_at_ms =
                        cs.get("blessing_expires_at_ms").and_then(Value::as_i64);
                    if let Some(arr) = cs.get("first_bonus_claimed_skus").and_then(Value::as_array)
                    {
                        claimed_skus = arr
                            .iter()
                            .filter_map(Value::as_str)
                            .map(str::to_string)
                            .collect();
                    }
                    if let Some(hist) = cs.get("promo_history").and_then(Value::as_array) {
                        promo_history = hist.iter().take(20).cloned().collect();
                    }
                }
                astrals = profile
                    .economy_json
                    .get("wallet")
                    .and_then(|w| w.get("astrals"))
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
            }
        }
    }

    let catalog = build_catalog_for_claimed(&claimed_skus);
    json_ok(json!({
        "ok": true,
        "currency_conversion_rate": { "kching_to_astrals": 1, "astrals_per_wish": 160 },
        "wallet": {
            "kching_balance": kching_balance,
            "paid_kching": paid_kching,
            "bonus_kching": bonus_kching,
            "astrals": astrals,
            "blessing_expires_at_ms": blessing_expires_at_ms,
        },
        "products": catalog,
        "promo_history": promo_history,
    }))
}

pub async fn verify_apple_iap(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Json(req): Json<AppleVerifyPayload>,
) -> Response {
    let principal = match require_principal(&fabric, &headers) {
        Ok(p) => p,
        Err(e) => return error_response(e),
    };
    let permit = match acquire_lane_permit(&fabric, WorkloadLane::EconomyCashShop, 250).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let receipt = match fabric
        .iap_verifier()
        .verify_apple_jws(&req.signed_transaction_info, &principal.account_id)
    {
        Ok(r) => r,
        Err(e) => return error_response(e),
    };
    match fabric
        .settlement()
        .settle_iap_grant(&fabric, &principal, receipt)
        .await
    {
        Ok(res) => {
            let st = StatusCode::from_u16(res.status_code).unwrap_or(StatusCode::OK);
            let mut resp = (st, Json(res.body)).into_response();
            attach_workload_headers(
                &mut resp,
                &permit,
                Some(res.work_status),
                Some(&res.receipt_hash),
            );
            permit.record_http_status(st.as_u16());
            resp
        }
        Err(e) => error_response(e),
    }
}

pub async fn verify_google_iap(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Json(req): Json<GoogleVerifyPayload>,
) -> Response {
    let principal = match require_principal(&fabric, &headers) {
        Ok(p) => p,
        Err(e) => return error_response(e),
    };
    let permit = match acquire_lane_permit(&fabric, WorkloadLane::EconomyCashShop, 250).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let receipt = match fabric
        .iap_verifier()
        .verify_google_purchase(
            GooglePlayReceiptRequest {
                package_name: req
                    .package_name
                    .unwrap_or_else(|| "com.heav3ns.app".to_string()),
                product_id: req.product_id,
                purchase_token: req.purchase_token,
                order_id: req.order_id,
                obfuscated_account_id: req.obfuscated_account_id,
            },
            &principal.account_id,
        )
        .await
    {
        Ok(r) => r,
        Err(e) => return error_response(e),
    };
    match fabric
        .settlement()
        .settle_iap_grant(&fabric, &principal, receipt)
        .await
    {
        Ok(res) => {
            let st = StatusCode::from_u16(res.status_code).unwrap_or(StatusCode::OK);
            let mut resp = (st, Json(res.body)).into_response();
            attach_workload_headers(
                &mut resp,
                &permit,
                Some(res.work_status),
                Some(&res.receipt_hash),
            );
            permit.record_http_status(st.as_u16());
            resp
        }
        Err(e) => error_response(e),
    }
}

pub async fn verify_sandbox_iap(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Json(req): Json<SandboxVerifyPayload>,
) -> Response {
    let principal = match require_principal(&fabric, &headers) {
        Ok(p) => p,
        Err(e) => return error_response(e),
    };
    let receipt = match fabric.iap_verifier().verify_sandbox(
        &req.product_id,
        req.tx_id.as_deref(),
        &principal.account_id,
    ) {
        Ok(r) => r,
        Err(e) => return error_response(e),
    };
    match fabric
        .settlement()
        .settle_iap_grant(&fabric, &principal, receipt)
        .await
    {
        Ok(res) => {
            let st = StatusCode::from_u16(res.status_code).unwrap_or(StatusCode::OK);
            (st, Json(res.body)).into_response()
        }
        Err(e) => error_response(e),
    }
}

/// Apple Guideline 3.1.1 & Google Play Restore Purchases reconciliation endpoint.
pub async fn restore_purchases(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Json(req): Json<RestorePurchasesPayload>,
) -> Response {
    let principal = match require_principal(&fabric, &headers) {
        Ok(p) => p,
        Err(e) => return error_response(e),
    };
    let mut restored_count = 0usize;
    let mut replayed_count = 0usize;
    for item in req.receipts.unwrap_or_default().into_iter().take(25) {
        let verified = match item.platform.trim().to_ascii_lowercase().as_str() {
            "apple" => item.signed_transaction_info.as_deref().and_then(|jws| {
                fabric
                    .iap_verifier()
                    .verify_apple_jws(jws, &principal.account_id)
                    .ok()
            }),
            "google" => match (item.product_id, item.purchase_token) {
                (Some(pid), Some(tok)) => fabric
                    .iap_verifier()
                    .verify_google_purchase(
                        GooglePlayReceiptRequest {
                            package_name: item
                                .package_name
                                .unwrap_or_else(|| "com.heav3ns.app".to_string()),
                            product_id: pid,
                            purchase_token: tok,
                            order_id: item.order_id,
                            obfuscated_account_id: None,
                        },
                        &principal.account_id,
                    )
                    .await
                    .ok(),
                _ => None,
            },
            _ => None,
        };
        if let Some(receipt) = verified {
            if let Ok(res) = fabric
                .settlement()
                .settle_iap_grant(&fabric, &principal, receipt)
                .await
            {
                if res.deduplicated {
                    replayed_count += 1;
                } else {
                    restored_count += 1;
                }
            }
        }
    }
    let profile = match fabric.get_profile(&principal) {
        Ok(p) => p,
        Err(e) => return error_response(e),
    };
    let blessing_expires_at_ms = profile
        .cashshop_json
        .get("blessing_expires_at_ms")
        .and_then(Value::as_i64);
    let astrals = profile
        .economy_json
        .get("wallet")
        .and_then(|w| w.get("astrals"))
        .and_then(Value::as_i64)
        .unwrap_or(0);
    json_ok(json!({
        "ok": true,
        "restored_count": restored_count,
        "already_credited_count": replayed_count,
        "kching_balance": profile.kching_balance,
        "astrals": astrals,
        "blessing_expires_at_ms": blessing_expires_at_ms,
        "revision": profile.revision,
    }))
}

/// Atomic 1:1 `K-Ching -> Astrals` conversion (`POST /v1/economy/convert-kc`).
pub async fn convert_kching_to_astrals(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Json(req): Json<ConvertKcPayload>,
) -> Response {
    let principal = match require_principal(&fabric, &headers) {
        Ok(p) => p,
        Err(e) => return error_response(e),
    };
    let permit = match acquire_lane_permit(&fabric, WorkloadLane::EconomyCashShop, 250).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let idem_key = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    match fabric
        .settlement()
        .settle_kc_to_astrals_conversion(&fabric, &principal, req.amount_kc, idem_key.as_deref())
        .await
    {
        Ok(res) => {
            let st = StatusCode::from_u16(res.status_code).unwrap_or(StatusCode::OK);
            let mut resp = (st, Json(res.body)).into_response();
            attach_workload_headers(
                &mut resp,
                &permit,
                Some(res.work_status),
                Some(&res.receipt_hash),
            );
            permit.record_http_status(st.as_u16());
            resp
        }
        Err(e) => error_response(e),
    }
}

/// Promo Code / Coupon redemption (`POST /v1/iap/promo/redeem`).
pub async fn redeem_promo_code(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Json(req): Json<RedeemPromoPayload>,
) -> Response {
    let principal = match require_principal(&fabric, &headers) {
        Ok(p) => p,
        Err(e) => return error_response(e),
    };
    let rl = fabric.coordination().check_rate_limit(
        &format!("promo_redeem:{}", principal.account_id),
        10,
        60,
        1,
    );
    if !rl.allowed {
        return error_response(crate::domain::error::ServerError::RateLimited {
            message: "Too many promo code attempts. Please wait a moment and try again."
                .to_string(),
            retry_after_secs: rl.retry_after_secs.max(1),
        });
    }
    let permit = match acquire_lane_permit(&fabric, WorkloadLane::EconomyCashShop, 250).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let idem_key = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    match fabric
        .settlement()
        .settle_promo_code_redemption(&fabric, &principal, &req.code, idem_key.as_deref())
        .await
    {
        Ok(res) => {
            let st = StatusCode::from_u16(res.status_code).unwrap_or(StatusCode::OK);
            let mut resp = (st, Json(res.body)).into_response();
            attach_workload_headers(
                &mut resp,
                &permit,
                Some(res.work_status),
                Some(&res.receipt_hash),
            );
            permit.record_http_status(st.as_u16());
            resp
        }
        Err(e) => error_response(e),
    }
}

/// App Store Server Notifications V2 webhook (`POST /v1/webhooks/apple/notifications`).
pub async fn apple_server_notifications_webhook(
    State(fabric): State<HeavensGameFabric>,
    Json(req): Json<AppleNotificationPayload>,
) -> Response {
    let ev = match fabric
        .iap_verifier()
        .parse_apple_notification(&req.signed_payload)
    {
        Ok(e) => e,
        Err(e) => return error_response(e),
    };
    match ev {
        IapWebhookEvent::Refunded {
            platform,
            store_tx_id,
            reason,
        }
        | IapWebhookEvent::Revoked {
            platform,
            store_tx_id,
            reason,
        } => match fabric
            .settlement()
            .settle_iap_refund_clawback(&fabric, platform, &store_tx_id, &reason)
            .await
        {
            Ok(val) => json_ok(val),
            Err(e) => error_response(e),
        },
        IapWebhookEvent::ConsumptionRequested { store_tx_id, .. } => json_ok(json!({
            "ok": true,
            "action": "consumption_logged",
            "store_tx_id": store_tx_id,
        })),
        IapWebhookEvent::Ignored { notification_type } => json_ok(json!({
            "ok": true,
            "ignored": true,
            "notification_type": notification_type,
        })),
    }
}

/// Google Play Real-Time Developer Notifications Pub/Sub webhook (`POST /v1/webhooks/google/rtdn`).
pub async fn google_rtdn_webhook(
    State(fabric): State<HeavensGameFabric>,
    Json(body): Json<Value>,
) -> Response {
    let ev = match fabric.iap_verifier().parse_google_rtdn(&body) {
        Ok(e) => e,
        Err(e) => return error_response(e),
    };
    match ev {
        IapWebhookEvent::Refunded {
            platform,
            store_tx_id,
            reason,
        }
        | IapWebhookEvent::Revoked {
            platform,
            store_tx_id,
            reason,
        } => match fabric
            .settlement()
            .settle_iap_refund_clawback(&fabric, platform, &store_tx_id, &reason)
            .await
        {
            Ok(val) => json_ok(val),
            Err(e) => error_response(e),
        },
        _ => json_ok(json!({ "ok": true, "ignored": true })),
    }
}
