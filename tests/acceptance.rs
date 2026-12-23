// [LAYER: UI]
//! End-to-end acceptance suite validating auth, cloud profile persistence, guilds, sparring/RP,
//! matchmaking (PvP & Dungeon), KNC TCP WebSocket handshake/login/chat/battlefield,
//! CKTDNUDP WebSocket relay, public CDN asset ETag caching, and fail-closed admin containment.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use futures_util::{SinkExt, StreamExt};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tower::ServiceExt;

use heav3ns_server::api::build_router;
use heav3ns_server::domain::types::AssetBucketClass;
use heav3ns_server::plumbing::knc_security::{
    decrypt_inner, deserialize_event, serialize_event, try_encrypt_frame, KReader, KWriter,
    SecurityAssociation, EVENT_ACCEPT_CONNECTION_NOT, EVENT_EGS_CHAT_ACK, EVENT_EGS_CHAT_NOT,
    EVENT_EGS_CHAT_REQ, EVENT_EGS_CONNECT_ACK, EVENT_EGS_CONNECT_REQ, EVENT_EGS_CREATE_UNIT_ACK,
    EVENT_EGS_CREATE_UNIT_REQ, EVENT_EGS_FIELD_LOADING_COMPLETE_ACK,
    EVENT_EGS_FIELD_LOADING_COMPLETE_REQ, EVENT_EGS_JOIN_BATTLE_FIELD_ACK,
    EVENT_EGS_JOIN_BATTLE_FIELD_REQ, EVENT_EGS_MY_UNIT_AND_INVENTORY_INFO_LIST_ACK,
    EVENT_EGS_MY_UNIT_AND_INVENTORY_INFO_LIST_REQ, EVENT_EGS_SELECT_UNIT_1_NOT,
    EVENT_EGS_SELECT_UNIT_ACK, EVENT_EGS_SELECT_UNIT_REQ, EVENT_EGS_STATE_CHANGE_FIELD_ACK,
    EVENT_EGS_STATE_CHANGE_FIELD_REQ, EVENT_EGS_VERIFY_ACCOUNT_ACK, EVENT_EGS_VERIFY_ACCOUNT_REQ,
};
use heav3ns_server::plumbing::udp_protocol::{UDP_OP_NAT_ECHO_ACK, UDP_OP_NAT_ECHO_REQ};
use heav3ns_server::{build_fabric, build_in_memory_fabric, ServerRuntimeConfig};

async fn send_json(
    app: &axum::Router,
    method: &str,
    uri: &str,
    token: Option<&str>,
    extra_header: Option<(&str, &str)>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(tok) = token {
        builder = builder.header("authorization", format!("Bearer {tok}"));
    }
    if let Some((k, v)) = extra_header {
        builder = builder.header(k, v);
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
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json_val = serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({}));
    (status, json_val)
}

#[tokio::test]
async fn full_online_game_service_http_lifecycle() {
    let fabric = build_in_memory_fabric();
    let _ = fabric.assets().put_bytes(
        AssetBucketClass::PublicAssets,
        "manifest.json",
        br#"{"version":"1.0","heroes":8}"#,
        "application/json",
    );
    let app = build_router(fabric);

    // 1. Health & bootstrap
    let (st, health) = send_json(&app, "GET", "/health", None, None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(health["ok"], true);

    let (st, boot) = send_json(&app, "GET", "/v1/bootstrap", None, None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(boot["online_mode"], true);

    // 2. Register + login + profile hydration
    let (st, reg) = send_json(
        &app,
        "POST",
        "/v1/auth/register",
        None,
        None,
        Some(json!({ "username": "astrid_hero", "password": "StrongPassword!1" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let token = reg["token"].as_str().unwrap().to_string();
    let account_id = reg["account"]["account_id"].as_str().unwrap().to_string();

    // 3. Create Lv.65 character in 16-slot roster & persist cloud profile
    let (st, created) = send_json(
        &app,
        "POST",
        "/v1/roster/characters",
        Some(&token),
        None,
        Some(json!({
            "nickname": "AstridGM",
            "hero_id": "elesis",
            "second_class_id": "grand_master"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let unit_uid = created["character"]["unit_uid"].as_i64().unwrap();
    assert_eq!(created["character"]["level"], 65);

    let (st, patched) = send_json(
        &app,
        "PUT",
        "/v1/profile/state",
        Some(&token),
        None,
        Some(json!({
            "economy_json": { "wallet": { "astrals": 2400 } },
            "poses_json": { "equippedByKey": { "elesis:grand_master": "heroic_stance" } }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        patched["profile"]["economy_json"]["wallet"]["astrals"],
        2400
    );

    // 4. Guild creation & Sparring RP room creation + chronicle
    let (st, gld) = send_json(
        &app,
        "POST",
        "/v1/guilds",
        Some(&token),
        None,
        Some(json!({
            "name": "Crimson Knights",
            "emblem": "🔥",
            "tagline": "Online parity guild",
            "nickname": "AstridGM",
            "hero_id": "elesis",
            "second_class_id": "grand_master"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(gld["guild"]["name"], "Crimson Knights");

    let (st, room) = send_json(
        &app,
        "POST",
        "/v1/sparring/rooms",
        Some(&token),
        None,
        Some(json!({
            "host_nickname": "AstridGM",
            "host_hero_id": "elesis",
            "title": "Velder Rooftop Council"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let room_id = room["room"]["room_id"].as_str().unwrap();

    let (st, chr) = send_json(
        &app,
        "POST",
        &format!("/v1/sparring/rooms/{room_id}/chronicle"),
        Some(&token),
        None,
        Some(json!({ "sender": "AstridGM", "kind": "dialogue", "text": "The council begins." })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(chr["entry"]["sender"], "AstridGM");

    // 5. Matchmaking: PvP Arena & Singular-Difficulty Dungeon Queue
    let (st, pvp) = send_json(
        &app,
        "POST",
        "/v1/pvp/arena/enqueue",
        None,
        None,
        Some(json!({
            "username": "astrid_hero",
            "unit_uid": unit_uid,
            "match_type": "1v1"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(pvp["queued"], true);

    let (st, dg) = send_json(
        &app,
        "POST",
        "/api/dungeon/queue",
        None,
        None,
        Some(json!({
            "dungeon_id": 30000,
            "difficulty": 0,
            "mode": 1,
            "unit_uid": unit_uid,
            "username": "astrid_hero"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(dg["room_uid"].as_i64().unwrap() > 0);

    // 6. Public CDN asset delivery with ETag
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/assets/manifest.json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let etag = resp
        .headers()
        .get("etag")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let resp_304 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/assets/manifest.json")
                .header("if-none-match", etag)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_304.status(), StatusCode::NOT_MODIFIED);

    // 7. Fail-closed Admin containment revokes active sessions
    let (st_denied, _) = send_json(
        &app,
        "GET",
        "/v1/admin/security/telemetry",
        None,
        None,
        None,
    )
    .await;
    assert_eq!(st_denied, StatusCode::FORBIDDEN);

    let (st_contain, _) = send_json(
        &app,
        "POST",
        &format!("/v1/admin/accounts/{account_id}/contain"),
        None,
        Some(("x-heav3ns-admin-key", "heav3ns-local-dev-admin-key")),
        Some(json!({ "status": "frozen", "reason": "automated audit test" })),
    )
    .await;
    assert_eq!(st_contain, StatusCode::OK);

    let (st_revoked, _) = send_json(&app, "GET", "/v1/auth/me", Some(&token), None, None).await;
    assert_eq!(st_revoked, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn live_knc_tcp_and_udp_websocket_tunnels_parity() {
    let dir = std::env::temp_dir().join(format!(
        "heav3ns_srv_test_{}",
        uuid::Uuid::new_v4().simple()
    ));
    let cfg = ServerRuntimeConfig {
        data_dir: Some(dir.clone()),
        ..ServerRuntimeConfig::default()
    };
    let fabric = build_fabric(cfg).unwrap();
    let app = build_router(fabric);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    // Connect KNC TCP WebSocket
    let tcp_url = format!("ws://{addr}/v1/tcp-tunnel/9300");
    let (mut ws, _) = tokio_tungstenite::connect_async(&tcp_url).await.unwrap();
    let sa0 = SecurityAssociation::default_sa0();

    // 1. Receive 0x0001 SA0 handshake
    let first = ws.next().await.unwrap().unwrap().into_data();
    let (_spi, _seq, plain) = decrypt_inner(&first[2..], &sa0, None).unwrap();
    let (ev_id, payload) = deserialize_event(&plain).unwrap();
    assert_eq!(ev_id, EVENT_ACCEPT_CONNECTION_NOT);
    let mut r = KReader::new(&payload);
    let spi = r.read_u16().unwrap();
    let auth_len = r.read_u32().unwrap() as usize;
    let auth: [u8; 8] = r.read_bytes(auth_len).unwrap().try_into().unwrap();
    let crypto_len = r.read_u32().unwrap() as usize;
    let crypto: [u8; 8] = r.read_bytes(crypto_len).unwrap().try_into().unwrap();
    let mut client_sa = SecurityAssociation::new_session(spi, crypto, auth);
    let iv = [1, 2, 3, 4, 5, 6, 7, 8];

    // 2. EgsConnect + VerifyAccount
    let mut w = KWriter::default();
    w.write_i32(0);
    let f1 = try_encrypt_frame(
        &mut client_sa,
        iv,
        &serialize_event(EVENT_EGS_CONNECT_REQ, &w.buf),
    )
    .unwrap();
    ws.send(tokio_tungstenite::tungstenite::Message::Binary(f1))
        .await
        .unwrap();

    let mut wa = KWriter::default();
    wa.write_bool(false);
    wa.write_wstring("knc_live_tester");
    wa.write_wstring("Phase1Proof!2026");
    wa.write_i64(0);
    let f2 = try_encrypt_frame(
        &mut client_sa,
        iv,
        &serialize_event(EVENT_EGS_VERIFY_ACCOUNT_REQ, &wa.buf),
    )
    .unwrap();
    ws.send(tokio_tungstenite::tungstenite::Message::Binary(f2))
        .await
        .unwrap();

    let b1 = ws.next().await.unwrap().unwrap().into_data();
    let (_, _, p1) = decrypt_inner(&b1[2..], &sa0, Some(&client_sa)).unwrap();
    assert_eq!(deserialize_event(&p1).unwrap().0, EVENT_EGS_CONNECT_ACK);

    let b2 = ws.next().await.unwrap().unwrap().into_data();
    let (_, _, p2) = decrypt_inner(&b2[2..], &sa0, Some(&client_sa)).unwrap();
    let (ev2, pay2) = deserialize_event(&p2).unwrap();
    assert_eq!(ev2, EVENT_EGS_VERIFY_ACCOUNT_ACK);
    let mut r2 = KReader::new(&pay2);
    assert_eq!(r2.read_i32().unwrap(), 0);
    let user_uid = r2.read_i64().unwrap();
    assert!(user_uid > 0);

    // 3. ListUnits -> CreateUnit -> SelectUnit -> EnterVillage -> Chat -> BattleField
    let f_list = try_encrypt_frame(
        &mut client_sa,
        iv,
        &serialize_event(EVENT_EGS_MY_UNIT_AND_INVENTORY_INFO_LIST_REQ, &[]),
    )
    .unwrap();
    ws.send(tokio_tungstenite::tungstenite::Message::Binary(f_list))
        .await
        .unwrap();
    let b_list = ws.next().await.unwrap().unwrap().into_data();
    let (_, _, p_list) = decrypt_inner(&b_list[2..], &sa0, Some(&client_sa)).unwrap();
    assert_eq!(
        deserialize_event(&p_list).unwrap().0,
        EVENT_EGS_MY_UNIT_AND_INVENTORY_INFO_LIST_ACK
    );

    let mut wc = KWriter::default();
    wc.write_wstring("Heav3nsHero");
    wc.write_i32(1);
    let f_create = try_encrypt_frame(
        &mut client_sa,
        iv,
        &serialize_event(EVENT_EGS_CREATE_UNIT_REQ, &wc.buf),
    )
    .unwrap();
    ws.send(tokio_tungstenite::tungstenite::Message::Binary(f_create))
        .await
        .unwrap();
    let b_create = ws.next().await.unwrap().unwrap().into_data();
    let (_, _, p_create) = decrypt_inner(&b_create[2..], &sa0, Some(&client_sa)).unwrap();
    let (ev_c, pay_c) = deserialize_event(&p_create).unwrap();
    assert_eq!(ev_c, EVENT_EGS_CREATE_UNIT_ACK);
    let mut rc = KReader::new(&pay_c);
    assert_eq!(rc.read_i32().unwrap(), 0);
    let _owner = rc.read_i64().unwrap();
    let unit_uid = rc.read_i64().unwrap();

    let mut ws_sel = KWriter::default();
    ws_sel.write_i64(unit_uid);
    let f_sel = try_encrypt_frame(
        &mut client_sa,
        iv,
        &serialize_event(EVENT_EGS_SELECT_UNIT_REQ, &ws_sel.buf),
    )
    .unwrap();
    ws.send(tokio_tungstenite::tungstenite::Message::Binary(f_sel))
        .await
        .unwrap();
    // Expect 0x002a, 0x002d, 0x0029
    let mut saw_info = false;
    let mut saw_ack = false;
    for _ in 0..3 {
        let bx = ws.next().await.unwrap().unwrap().into_data();
        let (_, _, px) = decrypt_inner(&bx[2..], &sa0, Some(&client_sa)).unwrap();
        let (evx, _) = deserialize_event(&px).unwrap();
        if evx == EVENT_EGS_SELECT_UNIT_1_NOT {
            saw_info = true;
        }
        if evx == EVENT_EGS_SELECT_UNIT_ACK {
            saw_ack = true;
        }
    }
    assert!(saw_info && saw_ack);

    let mut wv = KWriter::default();
    wv.write_i32(20_000);
    let f_v = try_encrypt_frame(
        &mut client_sa,
        iv,
        &serialize_event(EVENT_EGS_STATE_CHANGE_FIELD_REQ, &wv.buf),
    )
    .unwrap();
    ws.send(tokio_tungstenite::tungstenite::Message::Binary(f_v))
        .await
        .unwrap();
    let bv = ws.next().await.unwrap().unwrap().into_data();
    let (_, _, pv) = decrypt_inner(&bv[2..], &sa0, Some(&client_sa)).unwrap();
    assert_eq!(
        deserialize_event(&pv).unwrap().0,
        EVENT_EGS_STATE_CHANGE_FIELD_ACK
    );

    let f_flc = try_encrypt_frame(
        &mut client_sa,
        iv,
        &serialize_event(EVENT_EGS_FIELD_LOADING_COMPLETE_REQ, &[]),
    )
    .unwrap();
    ws.send(tokio_tungstenite::tungstenite::Message::Binary(f_flc))
        .await
        .unwrap();
    let bflc = ws.next().await.unwrap().unwrap().into_data();
    let (_, _, pflc) = decrypt_inner(&bflc[2..], &sa0, Some(&client_sa)).unwrap();
    assert_eq!(
        deserialize_event(&pflc).unwrap().0,
        EVENT_EGS_FIELD_LOADING_COMPLETE_ACK
    );

    // Chat roundtrip
    let mut wchat = KWriter::default();
    wchat.write_u8(1);
    wchat.write_u8(0);
    wchat.write_i64(-1);
    wchat.write_wstring("");
    wchat.write_wstring("Hello online Elrios!");
    let f_chat = try_encrypt_frame(
        &mut client_sa,
        iv,
        &serialize_event(EVENT_EGS_CHAT_REQ, &wchat.buf),
    )
    .unwrap();
    ws.send(tokio_tungstenite::tungstenite::Message::Binary(f_chat))
        .await
        .unwrap();
    let mut saw_chat_ack = false;
    let mut saw_chat_not = false;
    for _ in 0..2 {
        let bc = ws.next().await.unwrap().unwrap().into_data();
        let (_, _, pc) = decrypt_inner(&bc[2..], &sa0, Some(&client_sa)).unwrap();
        let (evc, _) = deserialize_event(&pc).unwrap();
        if evc == EVENT_EGS_CHAT_ACK {
            saw_chat_ack = true;
        }
        if evc == EVENT_EGS_CHAT_NOT {
            saw_chat_not = true;
        }
    }
    assert!(saw_chat_ack && saw_chat_not);

    // BattleField join
    let mut wbf = KWriter::default();
    wbf.write_i32(100_001);
    let f_bf = try_encrypt_frame(
        &mut client_sa,
        iv,
        &serialize_event(EVENT_EGS_JOIN_BATTLE_FIELD_REQ, &wbf.buf),
    )
    .unwrap();
    ws.send(tokio_tungstenite::tungstenite::Message::Binary(f_bf))
        .await
        .unwrap();
    let bbf = ws.next().await.unwrap().unwrap().into_data();
    let (_, _, pbf) = decrypt_inner(&bbf[2..], &sa0, Some(&client_sa)).unwrap();
    assert_eq!(
        deserialize_event(&pbf).unwrap().0,
        EVENT_EGS_JOIN_BATTLE_FIELD_ACK
    );

    // UDP tunnel NAT echo
    let udp_url = format!("ws://{addr}/v1/udp-tunnel/9401");
    let (mut uws, _) = tokio_tungstenite::connect_async(&udp_url).await.unwrap();
    let mut nat_req = Vec::with_capacity(15);
    nat_req.push(UDP_OP_NAT_ECHO_REQ);
    nat_req.extend_from_slice(&user_uid.to_le_bytes());
    nat_req.extend_from_slice(&[127, 0, 0, 1]);
    nat_req.extend_from_slice(&9401u16.to_le_bytes());
    uws.send(tokio_tungstenite::tungstenite::Message::Binary(nat_req))
        .await
        .unwrap();
    let u_resp = uws.next().await.unwrap().unwrap().into_data();
    assert_eq!(u_resp.len(), 9);
    assert_eq!(u_resp[0], UDP_OP_NAT_ECHO_ACK);

    server.abort();
    let _ = std::fs::remove_dir_all(&dir);
}
