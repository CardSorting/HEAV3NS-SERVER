// [LAYER: UI]
//! Mobile Packaging & Dual-Store IAP Compliance Integration Suite:
//! Proves Apple StoreKit 2 JWS verification, Google Play Billing v7 verification & PENDING state,
//! First-Time 2x Bonus + Blessing Pass 30d stacking, atomic 1:1 `K-Ching -> Astrals` conversion +
//! Wish spend, Apple V2 & Google RTDN refund clawback + negative-balance freeze, Apple 5.1.1(v)
//! in-app Account Deletion (`DELETE /v1/auth/account`), and Capacitor native CORS preflight.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tower::ServiceExt;

use heav3ns_server::api::build_router;
use heav3ns_server::build_in_memory_fabric;

async fn json_body(resp: axum::response::Response) -> Value {
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({}))
}

fn make_mock_apple_jws(payload: Value) -> String {
    let header = URL_SAFE_NO_PAD.encode(
        json!({ "alg": "ES256", "x5c": ["cert_leaf", "cert_root"] })
            .to_string()
            .as_bytes(),
    );
    let body = URL_SAFE_NO_PAD.encode(payload.to_string().as_bytes());
    let sig = URL_SAFE_NO_PAD.encode([0xABu8; 64]);
    format!("{header}.{body}.{sig}")
}

#[tokio::test]
async fn apple_and_google_iap_convert_kc_refund_clawback_and_account_deletion() {
    let fabric = build_in_memory_fabric();
    let (acc, tok) = fabric
        .register_account("iap_mobile_hero", "MobilePass!1")
        .unwrap();
    let app = build_router(fabric.clone());
    let auth_hdr = format!("Bearer {tok}");

    // 1. Capacitor iOS CORS preflight works cleanly
    let cors_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::OPTIONS)
                .uri("/v1/iap/catalog")
                .header("origin", "capacitor://localhost")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cors_resp.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        cors_resp
            .headers()
            .get("access-control-allow-origin")
            .unwrap(),
        "capacitor://localhost"
    );

    // 2. Fetch catalog: 7 SKUs, pack_980 has first_time_bonus_available = true (980 + 980 = 1960)
    let cat1 = json_body(
        app.clone()
            .oneshot(
                Request::builder()
                    .uri("/v1/iap/catalog")
                    .header("authorization", &auth_hdr)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(cat1["ok"], true);
    let products = cat1["products"].as_array().unwrap();
    assert_eq!(products.len(), 7);
    let pack_980 = products
        .iter()
        .find(|p| p["product_id"] == "com.heav3ns.kc.pack_980")
        .unwrap();
    assert_eq!(pack_980["first_time_bonus_available"], true);
    assert_eq!(pack_980["total_kching"], 1960);

    // 3. Apple StoreKit 2 JWS verify -> credits 980 paid + 980 first-time bonus = 1960 KC
    let apple_tx_jws = make_mock_apple_jws(json!({
        "transactionId": "2000000999888",
        "originalTransactionId": "2000000999888",
        "bundleId": "com.heav3ns.app",
        "productId": "com.heav3ns.kc.pack_980",
        "environment": "Sandbox",
        "appAccountToken": acc.account_id,
        "purchaseDate": 1766440000000i64
    }));
    let verify_apple = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/iap/apple/verify")
                .header("authorization", &auth_hdr)
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "signed_transaction_info": apple_tx_jws }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(verify_apple.status(), StatusCode::OK);
    let apple_body = json_body(verify_apple).await;
    assert_eq!(apple_body["ok"], true);
    assert_eq!(apple_body["finish_allowed"], true);
    assert_eq!(apple_body["first_time_bonus_applied"], true);
    assert_eq!(apple_body["paid_kching_granted"], 980);
    assert_eq!(apple_body["bonus_kching_granted"], 980);
    assert_eq!(apple_body["total_kching_granted"], 1960);
    let balance_after_apple = apple_body["kching_balance"].as_i64().unwrap();

    // Duplicate retry of SAME Apple JWS (e.g. app crashed before transaction.finish()) -> ZERO double-credit!
    let replay_apple = json_body(
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/iap/apple/verify")
                    .header("authorization", &auth_hdr)
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({ "signed_transaction_info": apple_tx_jws }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(replay_apple["deduplicated"], true);
    assert_eq!(replay_apple["kching_balance"], balance_after_apple);

    // Wrong bundleId rejected fail-closed with 403
    let bad_bundle_jws = make_mock_apple_jws(json!({
        "transactionId": "2000000999999",
        "bundleId": "com.evil.clone",
        "productId": "com.heav3ns.kc.pack_60",
        "environment": "Sandbox"
    }));
    let bad_apple_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/iap/apple/verify")
                .header("authorization", &auth_hdr)
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "signed_transaction_info": bad_bundle_jws }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_apple_resp.status(), StatusCode::FORBIDDEN);

    // 4. Google Play Billing v7: Pending payment returns 202 without crediting; Purchased Blessing Pass grants +300 KC & +30d!
    let gp_pending = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/iap/google/verify")
                .header("authorization", &auth_hdr)
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "package_name": "com.heav3ns.app",
                        "product_id": "com.heav3ns.kc.pack_300",
                        "purchase_token": "gp_pending_test_token_12345"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(gp_pending.status(), StatusCode::ACCEPTED);
    assert_eq!(json_body(gp_pending).await["finish_allowed"], false);

    let gp_pass = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/iap/google/verify")
                .header("authorization", &auth_hdr)
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "package_name": "com.heav3ns.app",
                        "product_id": "com.heav3ns.pass.astral_blessing_30d",
                        "purchase_token": "gp_live_blessing_token_98765",
                        "order_id": "GPA.3311-2222-3333-44444"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(gp_pass.status(), StatusCode::OK);
    let pass_body = json_body(gp_pass).await;
    assert_eq!(pass_body["paid_kching_granted"], 300);
    assert!(pass_body["blessing_expires_at_ms"].as_i64().unwrap() > 0);

    // 5. Atomic 1:1 `K-Ching -> Astrals` conversion + Idempotency-Key replay + Wish spend!
    let conv_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/economy/convert-kc")
                .header("authorization", &auth_hdr)
                .header("idempotency-key", "idem-conv-1600")
                .header("content-type", "application/json")
                .body(Body::from(json!({ "amount_kc": 1600 }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(conv_resp.status(), StatusCode::OK);
    let conv_body = json_body(conv_resp).await;
    assert_eq!(conv_body["converted_kc"], 1600);
    assert_eq!(conv_body["granted_astrals"], 1600);
    let astrals_after_conv = conv_body["astrals"].as_i64().unwrap();
    assert!(astrals_after_conv >= 3200);

    // Replay same Idempotency-Key -> deduplicated, zero double conversion!
    let conv_replay = json_body(
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/economy/convert-kc")
                    .header("authorization", &auth_hdr)
                    .header("idempotency-key", "idem-conv-1600")
                    .header("content-type", "application/json")
                    .body(Body::from(json!({ "amount_kc": 1600 }).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(conv_replay["deduplicated"], true);
    assert_eq!(conv_replay["astrals"], astrals_after_conv);

    // Spend newly converted Astrals on a 10x Wish!
    let wish_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/economy/wish")
                .header("authorization", &auth_hdr)
                .header("idempotency-key", "idem-wish-post-conv")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "banner_id": "ib_limited_starlight", "count": 10 }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(wish_resp.status(), StatusCode::OK);
    assert_eq!(
        json_body(wish_resp).await["drops"]
            .as_array()
            .unwrap()
            .len(),
        10
    );

    // 6. Apple V2 REFUND webhook claws back 1960 KC idempotently & Google RTDN voided purchase claws back 300 KC!
    let apple_refund_notif = make_mock_apple_jws(json!({
        "notificationType": "REFUND",
        "data": { "signedTransactionInfo": apple_tx_jws }
    }));
    let refund_resp = json_body(
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/webhooks/apple/notifications")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({ "signedPayload": apple_refund_notif }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(refund_resp["clawed_back"], true);
    assert_eq!(refund_resp["deducted_kc"], 1960);

    let gp_rtdn_data = STANDARD.encode(
        json!({
            "voidedPurchaseNotification": {
                "orderId": "GPA.3311-2222-3333-44444"
            }
        })
        .to_string()
        .as_bytes(),
    );
    let rtdn_resp = json_body(
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/webhooks/google/rtdn")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({ "message": { "data": gp_rtdn_data } }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(rtdn_resp["clawed_back"], true);
    assert_eq!(rtdn_resp["deducted_kc"], 300);

    // 7. Apple Guideline 5.1.1(v) Self-Service In-App Account Deletion (`DELETE /v1/auth/account`)
    let bad_del = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/v1/auth/account")
                .header("authorization", &auth_hdr)
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "confirm_username": "wrong_name" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_del.status(), StatusCode::BAD_REQUEST);

    let ok_del = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/v1/auth/account")
                .header("authorization", &auth_hdr)
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "confirm_username": "iap_mobile_hero", "reason": "testing" })
                        .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_del.status(), StatusCode::OK);
    assert_eq!(json_body(ok_del).await["deleted"], true);

    // Subsequent login & /v1/auth/me MUST fail closed after deletion!
    let me_after_del = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/auth/me")
                .header("authorization", &auth_hdr)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(
        me_after_del.status() == StatusCode::UNAUTHORIZED
            || me_after_del.status() == StatusCode::FORBIDDEN
    );
}

#[tokio::test]
async fn production_mode_iap_verifier_rejects_sandbox_receipts_and_endpoint_fail_closed() {
    let prod_cfg = heav3ns_server::ServerRuntimeConfig {
        allow_sandbox_iap: false,
        ..heav3ns_server::ServerRuntimeConfig::default()
    };
    let fabric = heav3ns_server::build_fabric(prod_cfg).unwrap();
    let (acc, tok) = fabric
        .register_account("prod_iap_guard", "ProdPass!1")
        .unwrap();
    let app = build_router(fabric);
    let auth_hdr = format!("Bearer {tok}");

    let sandbox_apple_jws = make_mock_apple_jws(json!({
        "transactionId": "2000000777666",
        "bundleId": "com.heav3ns.app",
        "productId": "com.heav3ns.kc.pack_60",
        "environment": "Sandbox",
        "appAccountToken": acc.account_id
    }));
    let apple_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/iap/apple/verify")
                .header("authorization", &auth_hdr)
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "signed_transaction_info": sandbox_apple_jws }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(apple_resp.status(), StatusCode::FORBIDDEN);

    let sandbox_resp = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/iap/sandbox/verify")
                .header("authorization", &auth_hdr)
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "product_id": "com.heav3ns.kc.pack_60" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sandbox_resp.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn refund_clawback_driving_balance_negative_freezes_account_and_revokes_session() {
    let fabric = build_in_memory_fabric();
    let (acc, tok) = fabric
        .register_account("refund_abuse_acc", "RefundPass!1")
        .unwrap();
    let app = build_router(fabric.clone());
    let auth_hdr = format!("Bearer {tok}");

    // Purchase the largest pack (6480 + 6480 = 12960 KC)
    let big_jws = make_mock_apple_jws(json!({
        "transactionId": "2000000888555",
        "bundleId": "com.heav3ns.app",
        "productId": "com.heav3ns.kc.pack_6480",
        "environment": "Sandbox",
        "appAccountToken": acc.account_id
    }));
    let buy = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/iap/apple/verify")
                .header("authorization", &auth_hdr)
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "signed_transaction_info": big_jws }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(buy.status(), StatusCode::OK);
    let balance = json_body(buy).await["kching_balance"].as_i64().unwrap();

    // Spend K-Ching in bounded chunks until remaining balance is below the 12,960 KC pack grant
    let mut rem = balance;
    let mut chunk_idx = 0usize;
    while rem > 500 {
        let spend_kc = (rem - 500).min(10_000);
        let conv = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/economy/convert-kc")
                    .header("authorization", &auth_hdr)
                    .header("idempotency-key", format!("idem-drain-{chunk_idx}"))
                    .header("content-type", "application/json")
                    .body(Body::from(json!({ "amount_kc": spend_kc }).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(conv.status(), StatusCode::OK);
        rem = json_body(conv).await["kching_balance"].as_i64().unwrap();
        chunk_idx += 1;
    }

    // Apple REFUND webhook drives balance to -12960 -> freezes account & evicts session!
    let refund_notif = make_mock_apple_jws(json!({
        "notificationType": "REFUND",
        "data": { "signedTransactionInfo": big_jws }
    }));
    let refund_body = json_body(
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/webhooks/apple/notifications")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({ "signedPayload": refund_notif }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(refund_body["clawed_back"], true);
    assert_eq!(refund_body["account_frozen"], true);
    assert!(refund_body["kching_balance"].as_i64().unwrap() < 0);

    let me_frozen = app
        .oneshot(
            Request::builder()
                .uri("/v1/auth/me")
                .header("authorization", &auth_hdr)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(
        me_frozen.status() == StatusCode::UNAUTHORIZED
            || me_frozen.status() == StatusCode::FORBIDDEN
    );
}

#[tokio::test]
async fn promo_code_admin_crud_redemption_idempotency_caps_and_wal_restart_durability() {
    let data_dir = std::env::temp_dir().join(format!(
        "heav3ns_promo_test_{}",
        uuid::Uuid::new_v4().simple()
    ));
    let _ = std::fs::remove_dir_all(&data_dir);
    let cfg = || heav3ns_server::ServerRuntimeConfig {
        data_dir: Some(data_dir.clone()),
        ..heav3ns_server::ServerRuntimeConfig::default()
    };

    let (token1, token2, balance1_after_welcome);
    {
        let fabric = heav3ns_server::build_fabric(cfg()).unwrap();
        let (_acc1, tok1) = fabric
            .register_account("promo_hero_one", "PromoPass!1")
            .unwrap();
        let (_acc2, tok2) = fabric
            .register_account("promo_hero_two", "PromoPass!2")
            .unwrap();
        token1 = tok1;
        token2 = tok2;
        let app = build_router(fabric.clone());
        let auth1 = format!("Bearer {token1}");
        let auth2 = format!("Bearer {token2}");
        let admin_key = "heav3ns-local-dev-admin-key";

        // 1. Fail-closed admin check on /v1/admin/promo-codes
        let unauth_admin = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/v1/admin/promo-codes")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unauth_admin.status(), StatusCode::FORBIDDEN);

        // 2. Seeded starter promo codes are present for admins
        let list_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/v1/admin/promo-codes")
                    .header("x-heav3ns-admin-key", admin_key)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(list_resp.status(), StatusCode::OK);
        let list_json = json_body(list_resp).await;
        assert!(list_json["count"].as_u64().unwrap() >= 2);

        // 3. Account 1 redeems starter code case-insensitively with whitespace + Idempotency-Key
        let cat_before = json_body(
            app.clone()
                .oneshot(
                    Request::builder()
                        .uri("/v1/iap/catalog")
                        .header("authorization", &auth1)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap(),
        )
        .await;
        let kc_before = cat_before["wallet"]["kching_balance"].as_i64().unwrap();

        let redeem1 = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/iap/promo/redeem")
                    .header("authorization", &auth1)
                    .header("idempotency-key", "idem-promo-welcome-1")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({ "code": "  astralwelcome  " }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(redeem1.status(), StatusCode::OK);
        let r1 = json_body(redeem1).await;
        assert_eq!(r1["ok"], true);
        assert_eq!(r1["code"], "ASTRALWELCOME");
        assert_eq!(r1["kching_granted"], 500);
        assert_eq!(r1["kching_balance"], kc_before + 500);
        balance1_after_welcome = r1["kching_balance"].as_i64().unwrap();

        // 4. Replay with SAME Idempotency-Key deduplicates cleanly (zero double credit!)
        let replay = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/iap/promo/redeem")
                    .header("authorization", &auth1)
                    .header("idempotency-key", "idem-promo-welcome-1")
                    .header("content-type", "application/json")
                    .body(Body::from(json!({ "code": "ASTRALWELCOME" }).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(replay.status(), StatusCode::OK);
        let replay_body = json_body(replay).await;
        assert_eq!(replay_body["deduplicated"], true);
        assert_eq!(replay_body["kching_balance"], balance1_after_welcome);

        // 5. Same account trying to redeem same code again with a NEW request -> 409 Conflict
        let dup = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/iap/promo/redeem")
                    .header("authorization", &auth1)
                    .header("idempotency-key", "idem-promo-welcome-2")
                    .header("content-type", "application/json")
                    .body(Body::from(json!({ "code": "ASTRALWELCOME" }).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(dup.status(), StatusCode::CONFLICT);

        // 6. Admin creates a single-use (max_redemptions = 1) VIP coupon granting KC + Astrals
        let create_vip = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/admin/promo-codes")
                    .header("x-heav3ns-admin-key", admin_key)
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "code": "vip-once-777",
                            "title": "VIP One-Shot Coupon",
                            "description": "Single global claim",
                            "kching_amount": 1200,
                            "astrals_amount": 480,
                            "max_redemptions": 1
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(create_vip.status(), StatusCode::OK);
        let vip_created = json_body(create_vip).await;
        assert_eq!(vip_created["promo_code"]["code"], "VIP-ONCE-777");

        // Account 2 claims VIP-ONCE-777 -> succeeds with +1200 KC & +480 Astrals
        let vip_claim = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/iap/promo/redeem")
                    .header("authorization", &auth2)
                    .header("idempotency-key", "idem-vip-acc2")
                    .header("content-type", "application/json")
                    .body(Body::from(json!({ "code": "VIP-ONCE-777" }).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(vip_claim.status(), StatusCode::OK);
        let vip_body = json_body(vip_claim).await;
        assert_eq!(vip_body["kching_granted"], 1200);
        assert_eq!(vip_body["astrals_granted"], 480);

        // Account 1 attempts exhausted VIP-ONCE-777 -> 409 Conflict
        let vip_exhausted = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/iap/promo/redeem")
                    .header("authorization", &auth1)
                    .header("content-type", "application/json")
                    .body(Body::from(json!({ "code": "VIP-ONCE-777" }).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(vip_exhausted.status(), StatusCode::CONFLICT);

        // 7. Expired code & deactivated code & unknown code are rejected cleanly
        let _ = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/admin/promo-codes")
                    .header("x-heav3ns-admin-key", admin_key)
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "code": "OLDEXPIRED",
                            "title": "Expired Coupon",
                            "kching_amount": 100,
                            "expires_at_ms": 1_000_000i64
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        let exp_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/iap/promo/redeem")
                    .header("authorization", &auth1)
                    .header("content-type", "application/json")
                    .body(Body::from(json!({ "code": "OLDEXPIRED" }).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(exp_resp.status(), StatusCode::BAD_REQUEST);

        let deact_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/admin/promo-codes/HEAV3NS2026/deactivate")
                    .header("x-heav3ns-admin-key", admin_key)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(deact_resp.status(), StatusCode::OK);
        let use_deact = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/iap/promo/redeem")
                    .header("authorization", &auth1)
                    .header("content-type", "application/json")
                    .body(Body::from(json!({ "code": "HEAV3NS2026" }).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(use_deact.status(), StatusCode::BAD_REQUEST);

        let unknown_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/iap/promo/redeem")
                    .header("authorization", &auth1)
                    .header("content-type", "application/json")
                    .body(Body::from(json!({ "code": "NO_SUCH_CODE" }).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unknown_resp.status(), StatusCode::NOT_FOUND);
    }

    // 8. Reopen WAL ledger after simulated restart -> balance, promo_history, deactivation, & once-only lock persist!
    {
        let fabric2 = heav3ns_server::build_fabric(cfg()).unwrap();
        let app2 = build_router(fabric2);
        let auth1 = format!("Bearer {token1}");

        let cat_after = json_body(
            app2.clone()
                .oneshot(
                    Request::builder()
                        .uri("/v1/iap/catalog")
                        .header("authorization", &auth1)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(
            cat_after["wallet"]["kching_balance"],
            balance1_after_welcome
        );
        let hist = cat_after["promo_history"].as_array().unwrap();
        assert_eq!(hist.len(), 1);
        assert_eq!(hist[0]["code"], "ASTRALWELCOME");
        assert_eq!(hist[0]["kching_granted"], 500);

        // Cannot re-redeem ASTRALWELCOME after restart
        let dup_after_restart = app2
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/iap/promo/redeem")
                    .header("authorization", &auth1)
                    .header("content-type", "application/json")
                    .body(Body::from(json!({ "code": "ASTRALWELCOME" }).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(dup_after_restart.status(), StatusCode::CONFLICT);

        // Deactivated HEAV3NS2026 stays deactivated after restart
        let still_inactive = app2
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/iap/promo/redeem")
                    .header("authorization", &format!("Bearer {token2}"))
                    .header("content-type", "application/json")
                    .body(Body::from(json!({ "code": "HEAV3NS2026" }).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(still_inactive.status(), StatusCode::BAD_REQUEST);
    }
    let _ = std::fs::remove_dir_all(&data_dir);
}
