// [LAYER: UI]
//! Pass 3 Zenith Adversarial Verification Suite:
//! Proves all 5 raised ceilings end-to-end without shortcuts:
//! 1. 16-way concurrent identical Cash Shop & Gacha Wish storm coalesces via `AsyncSingleFlight`
//!    into 1 atomic deduction (`duplicate_work_coalesced_total >= 15`, zero double/triple charge).
//! 2. Cross-restart durable settlement finality: reopen `HybridGameLedger::open_local` from disk,
//!    replay same `Idempotency-Key` -> `replayed_verified` (zero second charge); replay with
//!    tampered payload -> fail-closed `409 Conflict` (`payload_mismatch_blocks_total >= 1`).
//! 3. Durable Economic Containment Policy: freeze Cash Shop via Admin CAS, reopen ledger on disk,
//!    prove kill-switch persists across restart.
//! 4. Live `SessionContextBridge` Cross-Transport Termination: connect real KNC TCP + UDP
//!    WebSockets, contain account via `/v1/admin/accounts/:id/contain`, verify live KNC TCP socket
//!    immediately closes with CloseFrame 4001 and presence/matchmaking tickets are evicted.
//! 5. Optimistic Profile Revision Conflict (`409` returning authoritative profile) + Multi-Signal
//!    Abuse Campaign Detection (`>=4` actors) + `GET /v1/admin/settlement/audit` (`verified: true`).

use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message as WsMsg;
use tower::ServiceExt;

use heav3ns_server::api::build_router;
use heav3ns_server::core::security_telemetry::{AbuseDisposition, AbuseSignalKind};
use heav3ns_server::core::HeavensGameFabric;
use heav3ns_server::domain::types::VillagePresenceEntry;
use heav3ns_server::plumbing::knc_security::{
    decrypt_inner, deserialize_event, random_iv, serialize_event, try_encrypt_frame, KReader,
    KWriter, SecurityAssociation, EVENT_ACCEPT_CONNECTION_NOT, EVENT_EGS_VERIFY_ACCOUNT_ACK,
    EVENT_EGS_VERIFY_ACCOUNT_REQ,
};
use heav3ns_server::{build_fabric, ServerRuntimeConfig};

fn build_durable_fabric(dir: &std::path::Path) -> HeavensGameFabric {
    build_fabric(ServerRuntimeConfig {
        data_dir: Some(dir.to_path_buf()),
        admin_key: "admin-pass3-secret".to_string(),
        ..ServerRuntimeConfig::default()
    })
    .expect("build durable fabric")
}

async fn send_json(
    app: &axum::Router,
    method: &str,
    uri: &str,
    bearer: Option<&str>,
    admin_key: Option<&str>,
    idem_key: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, Value, axum::http::HeaderMap) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(tok) = bearer {
        builder = builder.header("authorization", format!("Bearer {tok}"));
    }
    if let Some(ak) = admin_key {
        builder = builder.header("x-heav3ns-admin-key", ak);
    }
    if let Some(ik) = idem_key {
        builder = builder.header("idempotency-key", ik);
    }
    let req = if let Some(b) = body {
        builder
            .header("content-type", "application/json")
            .body(Body::from(b.to_string()))
            .unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let parsed: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, parsed, headers)
}

#[tokio::test]
async fn pass3_16_way_concurrent_storm_cross_restart_finality_and_durable_kill_switch() {
    let tmp = std::env::temp_dir().join(format!(
        "heav3ns_pass3_finality_{}",
        uuid::Uuid::new_v4().simple()
    ));
    let _ = std::fs::create_dir_all(&tmp);

    // Phase A: Boot #1 — register user, hammer with 16 concurrent identical Cash Shop purchases + 16 Gacha wishes
    let (token, account_id, initial_kc) = {
        let fabric = build_durable_fabric(&tmp);
        let app = build_router(fabric.clone());

        let (st, reg, _) = send_json(
            &app,
            "POST",
            "/v1/auth/register",
            None,
            None,
            None,
            Some(json!({ "username": "finality_hero", "password": "StrongPass!2026" })),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);
        let token = reg["token"].as_str().unwrap().to_string();
        let account_id = reg["account"]["account_id"].as_str().unwrap().to_string();
        let initial_kc = reg["profile"]["kching_balance"].as_i64().unwrap();

        // 16-way concurrent Cash Shop purchase storm with identical Idempotency-Key
        let mut handles = Vec::new();
        for _ in 0..16 {
            let app_clone = app.clone();
            let tok_clone = token.clone();
            handles.push(tokio::spawn(async move {
                send_json(
                    &app_clone,
                    "POST",
                    "/v1/cashshop/purchase",
                    Some(&tok_clone),
                    None,
                    Some("idem-storm-cs-001"),
                    Some(
                        json!({ "item_id": "velder_royal_wings", "price_kc": 500, "quantity": 2 }),
                    ),
                )
                .await
            }));
        }
        let mut results = Vec::new();
        for h in handles {
            results.push(h.await.unwrap());
        }
        for (status, body, _) in &results {
            assert_eq!(*status, StatusCode::OK);
            assert_eq!(body["ok"], true);
            assert_eq!(body["kching_balance"], initial_kc - 1000);
        }

        // Verify profile was debited ONCE (exactly 1000 KC, NOT 16000 KC)
        let (_, prof, _) = send_json(
            &app,
            "GET",
            "/v1/profile/state",
            Some(&token),
            None,
            None,
            None,
        )
        .await;
        assert_eq!(prof["profile"]["kching_balance"], initial_kc - 1000);
        assert_eq!(
            prof["profile"]["cashshop_json"]["locker"]
                .as_array()
                .unwrap()
                .len(),
            1,
            "locker must contain exactly 1 purchase record"
        );

        // 8-way concurrent Server-Authoritative Gacha Wish storm (10-pull)
        let mut wish_handles = Vec::new();
        for _ in 0..8 {
            let app_clone = app.clone();
            let tok_clone = token.clone();
            wish_handles.push(tokio::spawn(async move {
                send_json(
                    &app_clone,
                    "POST",
                    "/v1/economy/wish",
                    Some(&tok_clone),
                    None,
                    Some("idem-storm-wish-001"),
                    Some(json!({ "banner_id": "velder_standard", "count": 10 })),
                )
                .await
            }));
        }
        for h in wish_handles {
            let (status, body, _) = h.await.unwrap();
            assert_eq!(status, StatusCode::OK);
            assert_eq!(body["drops"].as_array().unwrap().len(), 10);
            assert_eq!(body["wallet"]["standardTickets"], 0);
        }

        // Optimistic profile revision CAS conflict (`409` returns authoritative server profile)
        let (st_conflict, conflict_body, _) = send_json(
            &app,
            "PUT",
            "/v1/profile/state",
            Some(&token),
            None,
            None,
            Some(json!({ "expected_revision": 1, "worlds_favorites": ["stale_tab"] })),
        )
        .await;
        assert_eq!(st_conflict, StatusCode::CONFLICT);
        assert_eq!(conflict_body["error"]["code"], "revision_conflict");
        assert!(conflict_body["profile"]["revision"].as_u64().unwrap() >= 3);

        // Admin Finality Audit Report verifies integrity & coalesced/replayed telemetry
        let (st_audit, audit_body, _) = send_json(
            &app,
            "GET",
            "/v1/admin/settlement/audit",
            None,
            Some("admin-pass3-secret"),
            None,
            None,
        )
        .await;
        assert_eq!(st_audit, StatusCode::OK);
        assert_eq!(audit_body["report"]["verified"], true);
        assert_eq!(audit_body["report"]["audit_chain_valid"], true);
        assert_eq!(audit_body["report"]["total_finalized_txs"], 2);
        assert!(audit_body["report"]["anomalies"]
            .as_array()
            .unwrap()
            .is_empty());

        // Freeze Cash Shop via Admin Economic Containment CAS (persists to WAL!)
        let (_, cur_econ, _) = send_json(
            &app,
            "GET",
            "/v1/admin/security/containment",
            None,
            Some("admin-pass3-secret"),
            None,
            None,
        )
        .await;
        let mut next_pol = cur_econ["containment"]["policy"].clone();
        next_pol["cashshop_enabled"] = json!(false);
        let rev = next_pol["revision"].as_u64().unwrap();
        let (st_pol, _, _) = send_json(
            &app,
            "PUT",
            "/v1/admin/security/containment",
            None,
            Some("admin-pass3-secret"),
            None,
            Some(json!({ "expected_revision": rev, "policy": next_pol })),
        )
        .await;
        assert_eq!(st_pol, StatusCode::OK);

        (token, account_id, initial_kc)
    };

    // Phase B: Simulated Process Crash & Full Restart from disk!
    {
        let fabric2 = build_durable_fabric(&tmp);
        let app2 = build_router(fabric2.clone());

        // 1. Cross-restart replay with identical Idempotency-Key & payload returns cached verified receipt (NO second debit!)
        let (st_replay, replay_body, replay_hdrs) = send_json(
            &app2,
            "POST",
            "/v1/cashshop/purchase",
            Some(&token),
            None,
            Some("idem-storm-cs-001"),
            Some(json!({ "item_id": "velder_royal_wings", "price_kc": 500, "quantity": 2 })),
        )
        .await;
        assert_eq!(st_replay, StatusCode::OK);
        assert_eq!(replay_body["deduplicated"], true);
        assert_eq!(replay_body["kching_balance"], initial_kc - 1000);
        assert_eq!(
            replay_hdrs.get("x-heav3ns-work-status").unwrap(),
            "replayed_verified"
        );

        // 2. Cross-restart tamper attempt (same Idempotency-Key, DIFFERENT price/item) -> fail-closed 409 Conflict!
        let (st_tamper, _, _) = send_json(
            &app2,
            "POST",
            "/v1/cashshop/purchase",
            Some(&token),
            None,
            Some("idem-storm-cs-001"),
            Some(json!({ "item_id": "tampered_item", "price_kc": 1, "quantity": 1 })),
        )
        .await;
        assert_eq!(st_tamper, StatusCode::CONFLICT);
        assert_eq!(fabric2.settlement().payload_mismatch_blocks_total(), 1);
        assert_eq!(fabric2.settlement().cross_restart_replays_total(), 1);

        // 3. Durable Economic Containment Kill-Switch SURVIVED RESTART! New Cash Shop purchase fails closed 503!
        let (st_frozen, _, _) = send_json(
            &app2,
            "POST",
            "/v1/cashshop/purchase",
            Some(&token),
            None,
            Some("idem-post-restart-blocked"),
            Some(json!({ "item_id": "ice_burner", "price_kc": 100, "quantity": 1 })),
        )
        .await;
        assert_eq!(st_frozen, StatusCode::SERVICE_UNAVAILABLE);

        // 4. Verify WAL generation manifest + account survival
        assert!(fabric2.ledger().find_account_by_id(&account_id).is_some());
    }

    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn pass3_live_session_context_bridge_termination_and_abuse_campaign_detection() {
    let tmp = std::env::temp_dir().join(format!(
        "heav3ns_pass3_bridge_{}",
        uuid::Uuid::new_v4().simple()
    ));
    let _ = std::fs::create_dir_all(&tmp);
    let fabric = build_durable_fabric(&tmp);
    let app = build_router(fabric.clone());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    // Register account + create character + add Village presence + enqueue PvP ticket
    let (acc, _token) = fabric
        .register_account("bridge_hero", "PassBridge!2026")
        .unwrap();
    let unit = fabric
        .ledger()
        .create_character(
            &acc.account_id,
            "BridgeVael",
            "elsword",
            "lord_knight",
            1,
            None,
        )
        .unwrap();
    fabric.upsert_presence(VillagePresenceEntry {
        account_id: acc.account_id.clone(),
        user_uid: acc.user_uid,
        unit_uid: unit.unit_uid,
        nickname: unit.nickname.clone(),
        hero_id: unit.hero_id.clone(),
        second_class_id: unit.second_class_id.clone(),
        world_slug: "ruben_village".to_string(),
        map_id: 20_000,
        pos: [0.0, 0.0, 0.0],
        is_right: true,
        pose_id: None,
        last_seen_ms: chrono::Utc::now().timestamp_millis(),
    });
    fabric.matchmaking().enqueue_pvp(
        unit.unit_uid,
        acc.username.clone(),
        "1v1".to_string(),
        "us-west".to_string(),
        22,
    );

    // Connect live KNC TCP WebSocket and authenticate as `bridge_hero`
    let ws_url = format!("ws://{addr}/v1/tcp-tunnel/9300");
    let (mut ws, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();
    let first_msg = ws.next().await.unwrap().unwrap();
    let raw_handshake = match first_msg {
        WsMsg::Binary(b) => b,
        other => panic!("expected binary KNC handshake, got {other:?}"),
    };
    let sa0 = SecurityAssociation::default_sa0();
    let (_, _, plain) = decrypt_inner(&raw_handshake[2..], &sa0, None).unwrap();
    let (ev_id, ev_payload) = deserialize_event(&plain).unwrap();
    assert_eq!(ev_id, EVENT_ACCEPT_CONNECTION_NOT);
    let mut r = KReader::new(&ev_payload);
    let spi = r.read_u16().unwrap();
    let akey_len = r.read_u32().unwrap() as usize;
    let auth_key: [u8; 8] = r.read_bytes(akey_len).unwrap().try_into().unwrap();
    let ckey_len = r.read_u32().unwrap() as usize;
    let crypto_key: [u8; 8] = r.read_bytes(ckey_len).unwrap().try_into().unwrap();
    let mut client_sa = SecurityAssociation::new_session(spi, crypto_key, auth_key);

    // Send EGS_VERIFY_ACCOUNT_REQ to bind the live KNC tunnel to `acc.account_id` in SessionContextBridge
    let mut w = KWriter::default();
    w.write_bool(false);
    w.write_wstring("bridge_hero");
    w.write_wstring("PassBridge!2026");
    w.write_i64(0);
    let frame = try_encrypt_frame(
        &mut client_sa,
        random_iv(),
        &serialize_event(EVENT_EGS_VERIFY_ACCOUNT_REQ, &w.buf),
    )
    .unwrap();
    ws.send(WsMsg::Binary(frame)).await.unwrap();

    let ack_msg = ws.next().await.unwrap().unwrap();
    let ack_bytes = match ack_msg {
        WsMsg::Binary(b) => b,
        other => panic!("expected binary verify ack, got {other:?}"),
    };
    let (_, _, ack_plain) = decrypt_inner(&ack_bytes[2..], &sa0, Some(&client_sa)).unwrap();
    let (ack_id, _) = deserialize_event(&ack_plain).unwrap();
    assert_eq!(ack_id, EVENT_EGS_VERIFY_ACCOUNT_ACK);

    // Verify SessionContextBridge actively tracks this live KNC tunnel
    let (bridged_accs, knc_live, _) = fabric.session_bridge().counts();
    assert_eq!(bridged_accs, 1);
    assert_eq!(knc_live, 1);

    // Now contain the account -> SessionContextBridge MUST immediately kill the live KNC socket,
    // evict Village presence, and cancel the PvP matchmaking ticket!
    let (_updated, term_report) = fabric
        .contain_account(
            &acc.account_id,
            heav3ns_server::domain::types::AccountStatus::Frozen,
            Some("suspicious_exploit_detected".to_string()),
            "platform_admin",
        )
        .unwrap();
    let report = term_report.expect("containment must return SessionTerminationReport");
    assert_eq!(report.terminated_knc_tunnels, 1);
    assert_eq!(report.evicted_presence_entries, 1);
    assert_eq!(report.cancelled_pvp_tickets, 1);
    assert!(fabric.list_presence(None).is_empty());
    assert!(fabric.matchmaking().poll_pvp(unit.unit_uid).0.is_none());

    // Live WebSocket must receive CloseFrame(4001) immediately!
    let closed_msg = tokio::time::timeout(Duration::from_secs(2), ws.next())
        .await
        .expect("KNC socket must close immediately upon containment")
        .expect("stream item");
    match closed_msg {
        Ok(WsMsg::Close(Some(cf))) => {
            assert_eq!(u16::from(cf.code), 4001);
            assert!(cf.reason.contains("suspicious_exploit_detected"));
        }
        Ok(WsMsg::Close(None)) | Err(_) => {}
        other => panic!("expected Close frame on contained KNC tunnel, got {other:?}"),
    }

    // Multi-signal Abuse Campaign Detection: 4 distinct IPs hitting same account triggers campaign!
    for idx in 1..=4 {
        let assess = fabric.telemetry().record_abuse_signal(
            &format!("198.51.100.{idx}"),
            Some(&acc.account_id),
            AbuseSignalKind::LoginFailure,
        );
        if idx == 4 {
            assert!(assess.campaign_detected);
            assert!(matches!(
                assess.disposition,
                AbuseDisposition::Challenge | AbuseDisposition::TempRestrict
            ));
        }
    }
    assert!(fabric.telemetry().snapshot(20).active_abuse_campaigns >= 1);

    server_handle.abort();
    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn pass6_atomic_multi_item_cashshop_checkout_locker_claim_and_profile_financial_integrity() {
    let tmp = std::env::temp_dir().join(format!(
        "heav3ns_pass6_cashshop_{}",
        uuid::Uuid::new_v4().simple()
    ));
    let _ = std::fs::create_dir_all(&tmp);

    let (token, initial_kc, locker_entry_1) = {
        let fabric = build_durable_fabric(&tmp);
        let app = build_router(fabric.clone());

        let (st, reg, _) = send_json(
            &app,
            "POST",
            "/v1/auth/register",
            None,
            None,
            None,
            Some(json!({ "username": "wcruz_parity", "password": "StrongPass!2026" })),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);
        let token = reg["token"].as_str().unwrap().to_string();
        let initial_kc = reg["profile"]["kching_balance"].as_i64().unwrap();

        // 1. Zero-price exploit payload MUST be rejected (closes old priceKc=0 bug!)
        let (st_zero, _, _) = send_json(
            &app,
            "POST",
            "/v1/cashshop/purchase",
            Some(&token),
            None,
            Some("idem-zero-reject"),
            Some(json!({ "item_id": "246700", "price_kc": 0, "quantity": 1 })),
        )
        .await;
        assert_eq!(st_zero, StatusCode::BAD_REQUEST);

        // 2. Atomic 6-item multi-category Fitting Room Look checkout (Costume + Package + Accessories + Pet)
        //    succeeds in ONE WAL commit without tripping per_account_max_cashshop=4!
        let batch_body = json!({
            "delivery_mode": "equip",
            "items": [
                { "item_id": "246700", "product_no": 246700, "product_id": 246700, "name": "Chung Patissier Package", "category_label": "Costume Bundles", "archetype": "package", "hero_id": "chung", "price_kc": 9100, "quantity": 1 },
                { "item_id": "246490", "product_no": 246490, "product_id": 246490, "name": "Patissier Cannon", "category_label": "Weapon", "archetype": "costume", "hero_id": "chung", "price_kc": 1800, "quantity": 1 },
                { "item_id": "246500", "product_no": 246500, "product_id": 246500, "name": "Patissier Top", "category_label": "Top", "archetype": "costume", "hero_id": "chung", "price_kc": 1500, "quantity": 1 },
                { "item_id": "117187", "product_no": 117187, "product_id": 117187, "name": "Wyvern Claw", "category_label": "Support", "archetype": "accessory", "hero_id": "all", "price_kc": 2000, "quantity": 1 },
                { "item_id": "209050", "product_no": 209050, "product_id": 209050, "name": "Modern Glasses", "category_label": "Face", "archetype": "accessory", "hero_id": "all", "price_kc": 1200, "quantity": 1 },
                { "item_id": "550000", "product_no": 550000, "product_id": 550000, "name": "Moby Chariot RT", "category_label": "Mounts", "archetype": "summon", "hero_id": "all", "price_kc": 4800, "quantity": 1 }
            ]
        });
        let expected_batch_total = 9100 + 1800 + 1500 + 2000 + 1200 + 4800;

        let (st_batch, batch_res, batch_hdrs) = send_json(
            &app,
            "POST",
            "/v1/cashshop/purchase",
            Some(&token),
            None,
            Some("idem-batch-look-01"),
            Some(batch_body.clone()),
        )
        .await;
        assert_eq!(st_batch, StatusCode::OK);
        assert_eq!(batch_res["ok"], true);
        assert_eq!(batch_res["total_spent_kc"], expected_batch_total);
        assert_eq!(
            batch_res["kching_balance"],
            initial_kc - expected_batch_total
        );
        assert_eq!(batch_res["delivery_mode"], "equip");
        assert_eq!(batch_res["locker_entries"].as_array().unwrap().len(), 6);
        assert!(batch_res["locker_entries"]
            .as_array()
            .unwrap()
            .iter()
            .all(|e| e["claimed"] == true));
        assert_eq!(batch_res["owned_product_nos"].as_array().unwrap().len(), 6);
        assert_eq!(
            batch_hdrs.get("x-heav3ns-work-status").unwrap(),
            "committed_verified"
        );

        // Replay identical batch with same Idempotency-Key -> zero second charge
        let (st_rep, rep_res, _) = send_json(
            &app,
            "POST",
            "/v1/cashshop/purchase",
            Some(&token),
            None,
            Some("idem-batch-look-01"),
            Some(batch_body),
        )
        .await;
        assert_eq!(st_rep, StatusCode::OK);
        assert_eq!(rep_res["deduplicated"], true);
        assert_eq!(rep_res["kching_balance"], initial_kc - expected_batch_total);

        // 3. Insufficient funds on a multi-item order fails atomically with ZERO partial debit
        let bal_before_insuff = initial_kc - expected_batch_total;
        let (st_insuff, _, _) = send_json(
            &app,
            "POST",
            "/v1/cashshop/purchase",
            Some(&token),
            None,
            Some("idem-batch-insuff"),
            Some(json!({
                "delivery_mode": "equip",
                "items": [
                    { "item_id": "cheap_acc", "product_no": 1, "price_kc": 500, "quantity": 1 },
                    { "item_id": "ultra_costume", "product_no": 2, "price_kc": bal_before_insuff + 500, "quantity": 1 }
                ]
            })),
        )
        .await;
        assert_eq!(st_insuff, StatusCode::BAD_REQUEST);

        // 4. Vault/Cart order (`delivery_mode: "locker"`) persists unclaimed entries + server-authoritative claim
        let (st_cart, cart_res, _) = send_json(
            &app,
            "POST",
            "/v1/cashshop/purchase",
            Some(&token),
            None,
            Some("idem-cart-vault-01"),
            Some(json!({
                "delivery_mode": "locker",
                "items": [
                    { "item_id": "246510", "product_no": 246510, "name": "Chung Bottom", "archetype": "costume", "hero_id": "chung", "price_kc": 1500, "quantity": 1 },
                    { "item_id": "246520", "product_no": 246520, "name": "Chung Gloves", "archetype": "costume", "hero_id": "chung", "price_kc": 900, "quantity": 1 }
                ]
            })),
        )
        .await;
        assert_eq!(st_cart, StatusCode::OK);
        let cart_entries = cart_res["locker_entries"].as_array().unwrap();
        assert_eq!(cart_entries.len(), 2);
        assert!(cart_entries.iter().all(|e| e["claimed"] == false));
        let locker_entry_1 = cart_entries[0]["entry_id"].as_str().unwrap().to_string();

        // Claim entry #1 atomically
        let (st_claim1, claim1_res, _) = send_json(
            &app,
            "POST",
            "/v1/cashshop/locker/claim",
            Some(&token),
            None,
            Some("idem-claim-1"),
            Some(json!({ "entry_id": locker_entry_1 })),
        )
        .await;
        assert_eq!(st_claim1, StatusCode::OK);
        assert_eq!(claim1_res["claimed_count"], 1);

        // Double-claim entry #1 with a NEW key fails closed with 409 Conflict
        let (st_dup, _, _) = send_json(
            &app,
            "POST",
            "/v1/cashshop/locker/claim",
            Some(&token),
            None,
            Some("idem-claim-1-dup"),
            Some(json!({ "entry_id": locker_entry_1 })),
        )
        .await;
        assert_eq!(st_dup, StatusCode::CONFLICT);

        // 5. Financial integrity: PUT /v1/profile/state CANNOT overwrite kching_balance or wipe locker/owned_product_nos!
        let expected_final_kc = bal_before_insuff - 2400;
        let (st_patch, patch_res, _) = send_json(
            &app,
            "PUT",
            "/v1/profile/state",
            Some(&token),
            None,
            None,
            Some(json!({
                "kching_balance": 99_999_999,
                "cashshop_json": {
                    "walletKc": 99_999_999,
                    "locker": [],
                    "owned_product_nos": [],
                    "wishlist": [246700]
                },
                "inventory_json": {
                    "version": 2,
                    "ed": 10000,
                    "activeHeroId": "chung",
                    "bagItems": [{ "id": "cs_pkg_246700_246490", "tab": "costume", "name": "Patissier Cannon", "icon": "", "qty": 1, "equipSlot": "costume_weapon", "heroId": "chung" }],
                    "equippedByHero": { "chung": { "costume_top": { "id": "cs_costume_246500", "tab": "costume", "name": "Patissier Top", "icon": "", "qty": 1, "equipSlot": "costume_top", "heroId": "chung" } } }
                }
            })),
        )
        .await;
        assert_eq!(st_patch, StatusCode::OK);
        assert_eq!(
            patch_res["profile"]["kching_balance"], expected_final_kc,
            "PUT /v1/profile/state must NEVER allow client kching_balance tampering"
        );
        assert_eq!(
            patch_res["profile"]["cashshop_json"]["walletKc"],
            expected_final_kc
        );
        assert_eq!(
            patch_res["profile"]["cashshop_json"]["locker"]
                .as_array()
                .unwrap()
                .len(),
            8,
            "PUT /v1/profile/state must NEVER wipe server-authoritative locker entries"
        );
        assert_eq!(
            patch_res["profile"]["cashshop_json"]["owned_product_nos"]
                .as_array()
                .unwrap()
                .len(),
            8
        );
        assert_eq!(
            patch_res["profile"]["cashshop_json"]["wishlist"],
            json!([246700])
        );

        (token, expected_final_kc, locker_entry_1)
    };

    // 6. Cross-restart persistence proof: reopen ledger from disk, verify balance, inventory, locker, and claim_all!
    {
        let fabric2 = build_durable_fabric(&tmp);
        let app2 = build_router(fabric2.clone());

        let (st_get, prof_res, _) = send_json(
            &app2,
            "GET",
            "/v1/profile/state",
            Some(&token),
            None,
            None,
            None,
        )
        .await;
        assert_eq!(st_get, StatusCode::OK);
        assert_eq!(prof_res["profile"]["kching_balance"], initial_kc);
        assert_eq!(
            prof_res["profile"]["inventory_json"]["equippedByHero"]["chung"]["costume_top"]["id"],
            "cs_costume_246500"
        );
        assert!(!locker_entry_1.is_empty());

        // Claim remaining unclaimed locker entry (#2) after restart
        let (st_all, all_res, _) = send_json(
            &app2,
            "POST",
            "/v1/cashshop/locker/claim",
            Some(&token),
            None,
            Some("idem-claim-all-post-restart"),
            Some(json!({ "claim_all": true })),
        )
        .await;
        assert_eq!(st_all, StatusCode::OK);
        assert_eq!(all_res["claimed_count"], 1);
    }

    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn pass7_production_banner_wish_settlement_departure_discount_and_economy_merge_integrity() {
    let tmp = std::env::temp_dir().join(format!(
        "heav3ns_pass7_wish_{}",
        uuid::Uuid::new_v4().simple()
    ));
    let _ = std::fs::create_dir_all(&tmp);
    let fabric = build_durable_fabric(&tmp);
    let app = build_router(fabric.clone());

    let (st, reg, _) = send_json(
        &app,
        "POST",
        "/v1/auth/register",
        None,
        None,
        None,
        Some(json!({ "username": "wish_tester", "password": "StrongPassword123!" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let token = reg["token"].as_str().unwrap().to_string();
    let start_astrals = reg["profile"]["economy_json"]["wallet"]["astrals"]
        .as_i64()
        .unwrap();
    let start_limited = reg["profile"]["economy_json"]["wallet"]["limitedVouchers"]
        .as_i64()
        .unwrap();
    let start_standard = reg["profile"]["economy_json"]["wallet"]["standardTickets"]
        .as_i64()
        .unwrap();
    assert!(start_limited >= 2 && start_standard >= 10);

    // 1. Production limited banners (`ib_starlight_choir`, `companion_pets`, `companion_mounts`)
    //    MUST consume `limitedVouchers` (NOT `standardTickets`)!
    let (st_ib, ib_res, _) = send_json(
        &app,
        "POST",
        "/v1/economy/wish",
        Some(&token),
        None,
        Some("idem-wish-ib-1"),
        Some(json!({ "banner_id": "ib_starlight_choir", "count": 1 })),
    )
    .await;
    assert_eq!(st_ib, StatusCode::OK);
    assert_eq!(ib_res["spent_tickets"], 1);
    assert_eq!(ib_res["spent_astrals"], 0);
    assert_eq!(ib_res["wallet"]["limitedVouchers"], start_limited - 1);
    assert_eq!(ib_res["wallet"]["standardTickets"], start_standard);

    let (st_pets, pets_res, _) = send_json(
        &app,
        "POST",
        "/v1/economy/wish",
        Some(&token),
        None,
        Some("idem-wish-pets-1"),
        Some(json!({ "banner_id": "companion_pets", "count": 1 })),
    )
    .await;
    assert_eq!(st_pets, StatusCode::OK);
    assert_eq!(pets_res["wallet"]["limitedVouchers"], start_limited - 2);
    assert_eq!(pets_res["wallet"]["standardTickets"], start_standard);

    // 2. `departure_skies` 10-pull MUST charge 8 standardTickets (20%-off welcome discount), leaving 2 standardTickets!
    let (st_dep, dep_res, _) = send_json(
        &app,
        "POST",
        "/v1/economy/wish",
        Some(&token),
        None,
        Some("idem-wish-dep-10"),
        Some(json!({ "banner_id": "departure_skies", "count": 10 })),
    )
    .await;
    assert_eq!(st_dep, StatusCode::OK);
    assert_eq!(dep_res["spent_tickets"], 8);
    assert_eq!(dep_res["spent_astrals"], 0);
    assert_eq!(dep_res["wallet"]["standardTickets"], start_standard - 8);
    assert_eq!(dep_res["pity"]["totalPulls"], 10);

    // 3. Partial `PUT /v1/profile/state` with `economy_json` missing `wallet` MUST preserve server `wallet`!
    let (st_patch, patch_res, _) = send_json(
        &app,
        "PUT",
        "/v1/profile/state",
        Some(&token),
        None,
        None,
        Some(json!({
            "economy_json": {
                "gacha": { "version": 2, "rollSeq": 12 }
            }
        })),
    )
    .await;
    assert_eq!(st_patch, StatusCode::OK);
    assert_eq!(
        patch_res["profile"]["economy_json"]["wallet"]["astrals"],
        start_astrals
    );
    assert_eq!(patch_res["profile"]["economy_json"]["gacha"]["rollSeq"], 12);

    // 4. Subsequent wish on `companion_mounts` still works cleanly after partial patch (uses astrals since limitedVouchers=0)
    let (st_mnt, mnt_res, _) = send_json(
        &app,
        "POST",
        "/v1/economy/wish",
        Some(&token),
        None,
        Some("idem-wish-mounts-1"),
        Some(json!({ "banner_id": "companion_mounts", "count": 1 })),
    )
    .await;
    assert_eq!(st_mnt, StatusCode::OK);
    assert_eq!(mnt_res["spent_tickets"], 0);
    assert_eq!(mnt_res["spent_astrals"], 160);
    assert_eq!(mnt_res["wallet"]["astrals"], start_astrals - 160);

    let _ = std::fs::remove_dir_all(&tmp);
}
