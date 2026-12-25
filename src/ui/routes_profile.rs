// [LAYER: UI]
//! Cloud-authoritative player profile, 16-slot Lv.65 roster, inventory/wardrobe, cash shop,
//! server-authoritative gacha wish settlement, companions, skill loadouts, and idle pose routes.

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::core::HeavensGameFabric;
use crate::domain::error::ServerError;
use crate::domain::settlement::{
    CashShopDeliveryMode, CashShopPurchaseLine, CashShopPurchaseOrder,
};
use crate::domain::workload::WorkloadLane;
use crate::ui::http_helpers::{error_response, json_ok, require_principal};
use crate::ui::workload_guard::{acquire_lane_permit, attach_workload_headers};

#[derive(Debug, Deserialize)]
pub struct PatchProfilePayload {
    pub expected_revision: Option<u64>,
    pub selected_unit_uid: Option<i64>,
    pub selected_client_uid: Option<String>,
    pub kching_balance: Option<i64>,
    pub inventory_json: Option<Value>,
    pub cashshop_json: Option<Value>,
    pub economy_json: Option<Value>,
    pub companions_json: Option<Value>,
    pub skills_json: Option<Value>,
    pub poses_json: Option<Value>,
    pub worlds_favorites: Option<Vec<String>>,
}

#[derive(Debug, Deserialize)]
pub struct CreateCharacterPayload {
    pub nickname: String,
    pub hero_id: String,
    pub second_class_id: String,
    pub client_uid: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct SelectCharacterPayload {
    pub unit_uid: i64,
}

#[derive(Debug, Deserialize)]
pub struct CashShopLineItemPayload {
    pub item_id: String,
    pub product_no: Option<u64>,
    pub product_id: Option<u64>,
    pub name: Option<String>,
    pub category_label: Option<String>,
    pub archetype: Option<String>,
    pub hero_id: Option<String>,
    pub price_kc: i64,
    pub quantity: Option<u32>,
}

#[derive(Debug, Deserialize)]
pub struct CashShopPurchasePayload {
    /// Legacy single-item fields (retained for full backwards compatibility).
    pub item_id: Option<String>,
    pub price_kc: Option<i64>,
    pub quantity: Option<u32>,
    pub product_no: Option<u64>,
    pub product_id: Option<u64>,
    pub name: Option<String>,
    pub category_label: Option<String>,
    pub archetype: Option<String>,
    pub hero_id: Option<String>,
    /// Canonical atomic multi-item checkout line items (Fitting Room Look / Cart / Single).
    pub items: Option<Vec<CashShopLineItemPayload>>,
    pub delivery_mode: Option<CashShopDeliveryMode>,
    pub gift_recipient: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct CashShopLockerClaimPayload {
    pub entry_id: Option<String>,
    pub claim_all: Option<bool>,
}

#[derive(Debug, Deserialize)]
pub struct GachaWishPayload {
    pub banner_id: String,
    pub count: Option<u32>,
}

pub async fn get_profile_state(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
) -> Response {
    let principal = match require_principal(&fabric, &headers) {
        Ok(p) => p,
        Err(e) => return error_response(e),
    };
    match fabric.get_profile(&principal) {
        Ok(profile) => json_ok(json!({ "ok": true, "profile": profile })),
        Err(e) => error_response(e),
    }
}

pub async fn put_profile_state(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Json(req): Json<PatchProfilePayload>,
) -> Response {
    let principal = match require_principal(&fabric, &headers) {
        Ok(p) => p,
        Err(e) => return error_response(e),
    };
    match fabric.patch_profile_state(
        &principal,
        req.expected_revision,
        req.selected_unit_uid,
        req.selected_client_uid,
        req.kching_balance,
        req.inventory_json,
        req.cashshop_json,
        req.economy_json,
        req.companions_json,
        req.skills_json,
        req.poses_json,
        req.worlds_favorites,
    ) {
        Ok(profile) => json_ok(json!({ "ok": true, "profile": profile })),
        Err(ServerError::Conflict(msg)) => {
            let authoritative = fabric.get_profile(&principal).ok();
            (
                StatusCode::CONFLICT,
                Json(json!({
                    "ok": false,
                    "error": { "code": "revision_conflict", "message": msg },
                    "profile": authoritative,
                })),
            )
                .into_response()
        }
        Err(e) => error_response(e),
    }
}

pub async fn list_characters(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
) -> Response {
    let principal = match require_principal(&fabric, &headers) {
        Ok(p) => p,
        Err(e) => return error_response(e),
    };
    match fabric.get_profile(&principal) {
        Ok(profile) => json_ok(json!({
            "ok": true,
            "selected_unit_uid": profile.selected_unit_uid,
            "selected_client_uid": profile.selected_client_uid,
            "characters": profile.characters,
        })),
        Err(e) => error_response(e),
    }
}

pub async fn create_character(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Json(req): Json<CreateCharacterPayload>,
) -> Response {
    let principal = match require_principal(&fabric, &headers) {
        Ok(p) => p,
        Err(e) => return error_response(e),
    };
    match fabric.create_roster_character(
        &principal,
        &req.nickname,
        &req.hero_id,
        &req.second_class_id,
        req.client_uid,
    ) {
        Ok(character) => json_ok(json!({ "ok": true, "character": character })),
        Err(e) => error_response(e),
    }
}

pub async fn delete_character(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Path(unit_uid): Path<i64>,
) -> Response {
    let principal = match require_principal(&fabric, &headers) {
        Ok(p) => p,
        Err(e) => return error_response(e),
    };
    match fabric
        .ledger()
        .delete_character(&principal.account_id, unit_uid)
    {
        Ok(deleted) => json_ok(json!({ "ok": true, "deleted": deleted, "unit_uid": unit_uid })),
        Err(e) => error_response(e),
    }
}

pub async fn select_character(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Json(req): Json<SelectCharacterPayload>,
) -> Response {
    let principal = match require_principal(&fabric, &headers) {
        Ok(p) => p,
        Err(e) => return error_response(e),
    };
    match fabric
        .ledger()
        .select_character(&principal.account_id, req.unit_uid)
    {
        Ok(character) => json_ok(json!({ "ok": true, "character": character })),
        Err(e) => error_response(e),
    }
}

pub async fn cashshop_purchase(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Json(req): Json<CashShopPurchasePayload>,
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

    let items: Vec<CashShopPurchaseLine> = if let Some(batch) = req.items {
        batch
            .into_iter()
            .map(|l| CashShopPurchaseLine {
                item_id: l.item_id,
                product_no: l.product_no,
                product_id: l.product_id,
                name: l.name,
                category_label: l.category_label,
                archetype: l.archetype,
                hero_id: l.hero_id,
                price_kc: l.price_kc,
                quantity: l.quantity.unwrap_or(1),
            })
            .collect()
    } else if let (Some(item_id), Some(price_kc)) = (req.item_id, req.price_kc) {
        vec![CashShopPurchaseLine {
            item_id,
            product_no: req.product_no,
            product_id: req.product_id,
            name: req.name,
            category_label: req.category_label,
            archetype: req.archetype,
            hero_id: req.hero_id,
            price_kc,
            quantity: req.quantity.unwrap_or(1),
        }]
    } else {
        let mut resp = error_response(ServerError::Validation(
            "Provide either `items` array or `item_id` + `price_kc`.".to_string(),
        ));
        attach_workload_headers(&mut resp, &permit, Some("rejected"), None);
        permit.record_http_status(resp.status().as_u16());
        return resp;
    };

    let order = CashShopPurchaseOrder {
        items,
        delivery_mode: req.delivery_mode.unwrap_or(CashShopDeliveryMode::Locker),
        gift_recipient: req.gift_recipient,
    };

    match fabric
        .settlement()
        .settle_cashshop_purchase_order(&fabric, &principal, order, idem_key.as_deref())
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
        Err(e) => {
            let mut resp = error_response(e);
            attach_workload_headers(&mut resp, &permit, Some("rejected"), None);
            let code = resp.status().as_u16();
            permit.record_http_status(code);
            resp
        }
    }
}

pub async fn cashshop_locker_claim(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Json(req): Json<CashShopLockerClaimPayload>,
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
        .settle_cashshop_locker_claim(
            &fabric,
            &principal,
            req.entry_id.as_deref(),
            req.claim_all.unwrap_or(false),
            idem_key.as_deref(),
        )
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
        Err(e) => {
            let mut resp = error_response(e);
            attach_workload_headers(&mut resp, &permit, Some("rejected"), None);
            let code = resp.status().as_u16();
            permit.record_http_status(code);
            resp
        }
    }
}

pub async fn economy_wish(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Json(req): Json<GachaWishPayload>,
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
        .settle_gacha_wish(
            &fabric,
            &principal,
            &req.banner_id,
            req.count.unwrap_or(1),
            idem_key.as_deref(),
        )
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
        Err(e) => {
            let mut resp = error_response(e);
            attach_workload_headers(&mut resp, &permit, Some("rejected"), None);
            let code = resp.status().as_u16();
            permit.record_http_status(code);
            resp
        }
    }
}
