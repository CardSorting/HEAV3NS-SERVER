// [LAYER: UI]
//! Shared-World MMORPG Town Multiplayer & Multi-Tenant Real-Time Sync Suite
//! (`WS /v1/world/ws/:world_slug`, `GET /v1/worlds/instances`, `POST /v1/admin/realms/:realm_id/quarantine`):
//! Proves live multi-player co-presence, 20 Hz coalesced `world_delta_batch`, spatial AOI + guild
//! visibility, cross-realm tenant isolation & quarantine (`ADR-0009`), O(1) private whisper redaction
//! (`ADR-0008`), monotonic `resume_from_seq` replay + `stream_gap` recovery (`REPORT-043`),
//! inbound move flood throttling, atomic `zone_transfer`, and `CloseFrame 4001` containment eviction.

use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message as WsMsg;

use heav3ns_server::api::build_router;
use heav3ns_server::build_in_memory_fabric;
use heav3ns_server::core::world_instance::{
    RealmResourceQuota, SyncBoundaryFaultKind, WorldAvatarState, WorldReplayOutcome,
    MAX_SPEED_CM_PER_SEC,
};
use heav3ns_server::domain::types::AccountStatus;

type WsStream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn recv_json(ws: &mut WsStream) -> Value {
    let msg = tokio::time::timeout(Duration::from_secs(3), ws.next())
        .await
        .expect("ws recv timeout")
        .expect("ws open")
        .expect("ws frame");
    match msg {
        WsMsg::Text(t) => serde_json::from_str(&t).expect("valid json"),
        other => panic!("expected text JSON frame, got {other:?}"),
    }
}

async fn recv_until_type(ws: &mut WsStream, expected_type: &str) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        let msg = tokio::time::timeout(rem, ws.next())
            .await
            .unwrap_or_else(|_| panic!("timeout waiting for frame type '{expected_type}'"))
            .expect("ws open")
            .expect("ws frame");
        if let WsMsg::Text(t) = msg {
            let val: Value = serde_json::from_str(&t).expect("valid json");
            if val["type"] == expected_type {
                return val;
            }
        }
    }
}

#[tokio::test]
async fn shared_world_two_players_town_presence_batched_move_chat_zone_transfer_and_containment() {
    let fabric = build_in_memory_fabric();
    let (acc_a, tok_a) = fabric.register_account("town_vael", "TownPass!1").unwrap();
    let (_acc_b, tok_b) = fabric
        .register_account("town_astrid", "TownPass!2")
        .unwrap();

    let app = build_router(fabric.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    // 1. Both players enter `ruben_village` in default realm `elrios-main`
    let url_ruben = format!("ws://{addr}/v1/world/ws/ruben_village");
    let (mut ws_a, _) = tokio_tungstenite::connect_async(&url_ruben).await.unwrap();
    let (mut ws_b, _) = tokio_tungstenite::connect_async(&url_ruben).await.unwrap();

    ws_a.send(WsMsg::Text(
        json!({
            "type": "hello",
            "token": tok_a,
            "nickname": "Vael",
            "hero_id": "elsword",
            "second_class_id": "lord_knight",
            "unit_uid": 100001,
            "pos": [120.0, 0.0, 0.0],
            "is_right": true
        })
        .to_string(),
    ))
    .await
    .unwrap();
    let snap_a = recv_json(&mut ws_a).await;
    assert_eq!(snap_a["type"], "world_snapshot");
    assert_eq!(snap_a["realm_id"], "elrios-main");
    assert_eq!(snap_a["world_slug"], "ruben_village");
    assert_eq!(snap_a["online_count"], 1);
    let peer_a = snap_a["self_peer_id"].as_str().unwrap().to_string();

    ws_b.send(WsMsg::Text(
        json!({
            "type": "hello",
            "token": tok_b,
            "nickname": "Astrid",
            "hero_id": "elesis",
            "second_class_id": "grand_master",
            "unit_uid": 100002,
            "pos": [260.0, 0.0, 0.0],
            "is_right": false
        })
        .to_string(),
    ))
    .await
    .unwrap();
    let snap_b = recv_json(&mut ws_b).await;
    assert_eq!(snap_b["type"], "world_snapshot");
    assert_eq!(snap_b["online_count"], 2);
    assert_eq!(snap_b["players"].as_array().unwrap().len(), 2);

    // Vael receives Astrid's player_join with monotonic seq & realm_id
    let join_ev = recv_json(&mut ws_a).await;
    assert_eq!(join_ev["type"], "player_join");
    assert_eq!(join_ev["avatar"]["nickname"], "Astrid");
    assert!(join_ev["seq"].as_u64().unwrap() >= 2);

    // 2. Vael bursts 8 rapid moves -> server coalesces them into a compact 20 Hz `world_delta_batch`!
    for step in 1..=8 {
        ws_a.send(WsMsg::Text(
            json!({
                "type": "move",
                "pos": [120.0 + (step as f64) * 10.0, 0.0, 0.0],
                "vel": [240.0, 0.0, 0.0],
                "is_right": true,
                "anim_state": "run"
            })
            .to_string(),
        ))
        .await
        .unwrap();
    }
    let batch_ev = recv_until_type(&mut ws_b, "world_delta_batch").await;
    let deltas = batch_ev["deltas"].as_array().unwrap();
    assert_eq!(deltas.len(), 1);
    assert_eq!(deltas[0]["peer_id"], peer_a);
    assert_eq!(deltas[0]["anim_state"], "run");
    assert!(deltas[0]["pos"][0].as_f64().unwrap() >= 130.0);

    // Town chat fanout
    ws_a.send(WsMsg::Text(
        json!({ "type": "chat", "message": "Meet at Velder Fountain!" }).to_string(),
    ))
    .await
    .unwrap();
    let chat_ev = recv_until_type(&mut ws_b, "world_chat").await;
    assert_eq!(chat_ev["sender_nick"], "Vael");
    assert_eq!(chat_ev["message"], "Meet at Velder Fountain!");
    let _self_chat = recv_until_type(&mut ws_a, "world_chat").await;

    // 3. Vael executes atomic zero-reconnect zone_transfer -> velder_village
    ws_a.send(WsMsg::Text(
        json!({
            "type": "zone_transfer",
            "target_world_slug": "velder_village",
            "pos": [500.0, 10.0, 0.0]
        })
        .to_string(),
    ))
    .await
    .unwrap();
    let snap_velder = recv_until_type(&mut ws_a, "world_snapshot").await;
    assert_eq!(snap_velder["world_slug"], "velder_village");
    assert_eq!(snap_velder["online_count"], 1);

    // Astrid receives immediate player_leave for Vael in ruben_village!
    let leave_ev = recv_until_type(&mut ws_b, "player_leave").await;
    assert_eq!(leave_ev["peer_id"], peer_a);
    assert_eq!(leave_ev["online_count"], 1);

    // Live population directory accurately reports both towns
    let (total, instances) = fabric.world_hub().list_instances();
    assert_eq!(total, 2);
    assert_eq!(instances.len(), 2);

    // 4. Account containment immediately terminates Vael's live town socket with CloseFrame 4001!
    let _ = fabric
        .contain_account(
            &acc_a.account_id,
            AccountStatus::Frozen,
            Some("town_exploit".to_string()),
            "admin",
        )
        .unwrap();
    let closed = tokio::time::timeout(Duration::from_secs(2), ws_a.next())
        .await
        .expect("town socket must close immediately on containment")
        .expect("close item");
    match closed {
        Ok(WsMsg::Close(Some(cf))) => assert_eq!(u16::from(cf.code), 4001),
        Ok(WsMsg::Close(None)) | Err(_) => {}
        other => panic!("expected CloseFrame 4001, got {other:?}"),
    }
    assert_eq!(fabric.world_hub().total_online(), 1);

    server.abort();
}

#[tokio::test]
async fn multi_tenant_realm_isolation_quarantine_whisper_redaction_and_replay_gap_recovery() {
    let fabric = build_in_memory_fabric();
    let app = build_router(fabric.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    // 1. ADR-0009 Cross-Realm Isolation:
    //    Vael & Astrid in realm `elrios-main`, plus Eve in `elrios-main` (for whisper test),
    //    and Shadow in realm `rp-private` inside the EXACT SAME town `ruben_village`.
    let url = format!("ws://{addr}/v1/world/ws/ruben_village");
    let (mut ws_vael, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    let (mut ws_astrid, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    let (mut ws_eve, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    let (mut ws_shadow, _) = tokio_tungstenite::connect_async(&url).await.unwrap();

    ws_vael
        .send(WsMsg::Text(
            json!({ "type": "hello", "realm_id": "elrios-main", "nickname": "Vael", "pos": [0.0, 0.0, 0.0] })
                .to_string(),
        ))
        .await
        .unwrap();
    let s_vael = recv_json(&mut ws_vael).await;
    let peer_vael = s_vael["self_peer_id"].as_str().unwrap().to_string();

    ws_astrid
        .send(WsMsg::Text(
            json!({ "type": "hello", "realm_id": "elrios-main", "nickname": "Astrid", "pos": [100.0, 0.0, 0.0] })
                .to_string(),
        ))
        .await
        .unwrap();
    let s_astrid = recv_json(&mut ws_astrid).await;
    let peer_astrid = s_astrid["self_peer_id"].as_str().unwrap().to_string();
    let _ = recv_until_type(&mut ws_vael, "player_join").await;

    ws_eve
        .send(WsMsg::Text(
            json!({ "type": "hello", "realm_id": "elrios-main", "nickname": "Eve", "pos": [200.0, 0.0, 0.0] })
                .to_string(),
        ))
        .await
        .unwrap();
    let s_eve = recv_json(&mut ws_eve).await;
    assert_eq!(s_eve["online_count"], 3);
    let _ = recv_until_type(&mut ws_vael, "player_join").await;
    let _ = recv_until_type(&mut ws_astrid, "player_join").await;

    ws_shadow
        .send(WsMsg::Text(
            json!({ "type": "hello", "realm_id": "rp-private", "nickname": "Shadow", "pos": [50.0, 0.0, 0.0] })
                .to_string(),
        ))
        .await
        .unwrap();
    let s_shadow = recv_json(&mut ws_shadow).await;
    assert_eq!(s_shadow["realm_id"], "rp-private");
    assert_eq!(
        s_shadow["online_count"], 1,
        "rp-private MUST NOT see elrios-main players in ruben_village"
    );

    // 2. ADR-0008 Private Whisper Redaction: Vael whispers to Astrid -> Eve MUST NOT receive it!
    ws_vael
        .send(WsMsg::Text(
            json!({
                "type": "whisper",
                "to_peer_id": peer_astrid,
                "message": "Top-secret raid password: 777"
            })
            .to_string(),
        ))
        .await
        .unwrap();
    let whisper_astrid = recv_until_type(&mut ws_astrid, "world_whisper").await;
    assert_eq!(whisper_astrid["from_peer_id"], peer_vael);
    assert_eq!(whisper_astrid["message"], "Top-secret raid password: 777");
    // Drain sender echo on Vael
    let _ = recv_until_type(&mut ws_vael, "world_whisper").await;

    // Now Vael sends public chat -> Eve's VERY NEXT frame must be `world_chat`, proving Eve NEVER saw the whisper!
    ws_vael
        .send(WsMsg::Text(
            json!({ "type": "chat", "message": "Public town greeting!" }).to_string(),
        ))
        .await
        .unwrap();
    let eve_next = recv_json(&mut ws_eve).await;
    assert_eq!(
        eve_next["type"], "world_chat",
        "Eve must NOT receive Vael->Astrid whisper; got {eve_next:?}"
    );
    let _ = recv_until_type(&mut ws_vael, "world_chat").await;
    let _ = recv_until_type(&mut ws_astrid, "world_chat").await;
    let after_chat_seq = eve_next["seq"].as_u64().unwrap();

    // 3. ADR-0009 Per-Realm Quarantine: Quarantining `rp-private` disconnects ONLY Shadow (`CloseFrame 4001`),
    //    while `elrios-main` continues operating with 3 live players!
    let (q_state, evicted) = fabric
        .world_hub()
        .quarantine_realm("rp-private", "abuse_spike");
    assert_eq!(evicted, 1);
    assert_eq!(q_state.generation_epoch, 2);

    let shadow_closed = tokio::time::timeout(Duration::from_secs(2), ws_shadow.next())
        .await
        .expect("quarantined realm socket must close immediately")
        .expect("close item");
    match shadow_closed {
        Ok(WsMsg::Close(Some(cf))) => assert_eq!(u16::from(cf.code), 4001),
        Ok(WsMsg::Close(None)) | Err(_) => {}
        other => panic!("expected CloseFrame 4001 on quarantined realm, got {other:?}"),
    }

    // Sibling realm `elrios-main` is 100% unaffected!
    ws_vael
        .send(WsMsg::Text(
            json!({ "type": "ping", "ts": 999 }).to_string(),
        ))
        .await
        .unwrap();
    let pong = recv_until_type(&mut ws_vael, "pong").await;
    assert_eq!(pong["ts"], 999);

    // 4. REPORT-043 Monotonic `resume_from_seq` Replay:
    //    Emit 2 chat events after `after_chat_seq`, then reconnect a peer requesting `resume_from_seq = after_chat_seq`!
    ws_vael
        .send(WsMsg::Text(
            json!({ "type": "chat", "message": "Missed msg 1" }).to_string(),
        ))
        .await
        .unwrap();
    let _ = recv_until_type(&mut ws_astrid, "world_chat").await;
    ws_vael
        .send(WsMsg::Text(
            json!({ "type": "chat", "message": "Missed msg 2" }).to_string(),
        ))
        .await
        .unwrap();
    let _ = recv_until_type(&mut ws_astrid, "world_chat").await;

    let (mut ws_rejoin, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    ws_rejoin
        .send(WsMsg::Text(
            json!({
                "type": "hello",
                "realm_id": "elrios-main",
                "nickname": "Rejoiner",
                "resume_from_seq": after_chat_seq
            })
            .to_string(),
        ))
        .await
        .unwrap();
    let rejoin_snap = recv_json(&mut ws_rejoin).await;
    assert_eq!(rejoin_snap["type"], "world_snapshot");
    let replay1 = recv_until_type(&mut ws_rejoin, "world_chat").await;
    assert_eq!(replay1["message"], "Missed msg 1");
    let replay2 = recv_until_type(&mut ws_rejoin, "world_chat").await;
    assert_eq!(replay2["message"], "Missed msg 2");
    assert!(replay2["seq"].as_u64().unwrap() > replay1["seq"].as_u64().unwrap());

    // 5. Verify ring eviction triggers deterministic `WorldReplayOutcome::Gap` & AOI filtering works!
    let hub = fabric.world_hub();
    for i in 0..270u32 {
        let _ = hub.broadcast_chat(&peer_vael, &format!("ring-fill-{i}"));
    }
    let gap_join = hub
        .join_or_transfer(
            WorldAvatarState {
                peer_id: "peer_gap_probe".to_string(),
                account_id: None,
                user_uid: 0,
                unit_uid: 0,
                nickname: "GapProbe".to_string(),
                hero_id: "elsword".to_string(),
                second_class_id: "lord_knight".to_string(),
                level: 65,
                guild_name: None,
                guild_emblem: None,
                realm_id: "elrios-main".to_string(),
                world_slug: "ruben_village".to_string(),
                channel_id: String::new(),
                pos: [0.0, 0.0, 0.0],
                vel: [0.0, 0.0, 0.0],
                is_right: true,
                anim_state: "wait".to_string(),
                pose_id: None,
                mount_id: None,
                pet_id: None,
                updated_at_ms: 0,
            },
            Some("ch-1"),
            Some(1),
        )
        .unwrap();
    assert!(
        matches!(
            gap_join.replay,
            WorldReplayOutcome::Gap {
                requested_after: 1,
                ..
            }
        ),
        "stale resume_from_seq=1 behind 256-entry ring MUST emit Gap"
    );

    let telemetry = hub.telemetry();
    assert!(telemetry.whispers_delivered >= 1);
    assert!(telemetry.replays_served >= 1);
    assert!(telemetry.gaps_signaled >= 1);
    assert_eq!(telemetry.quarantined_realms, 1);

    // Recover realm -> joins allowed again with bumped epoch (3)
    let recovered = hub.recover_realm("rp-private");
    assert_eq!(recovered.generation_epoch, 3);

    server.abort();
}

#[tokio::test]
async fn adversarial_quotas_oversized_frame_supersede_velocity_clamp_aoi_and_zero_rewind() {
    let fabric = build_in_memory_fabric();
    let (_acc, tok_vael) = fabric
        .register_account("adv_vael_sync", "AdvPass!1")
        .unwrap();

    let app = build_router(fabric.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let url = format!("ws://{addr}/v1/world/ws/ruben_village");

    // 1. Per-Realm Quota Enforcement (max_players = 2): 3rd player rejected with CloseFrame 4001!
    fabric
        .world_hub()
        .set_realm_quota(
            "quota-realm",
            RealmResourceQuota {
                max_players: 2,
                max_rooms: 2,
            },
        )
        .unwrap();
    let (mut q1, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    let (mut q2, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    let (mut q3, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    q1.send(WsMsg::Text(
        json!({ "type": "hello", "realm_id": "quota-realm", "nickname": "Q1" }).to_string(),
    ))
    .await
    .unwrap();
    let _ = recv_json(&mut q1).await;
    q2.send(WsMsg::Text(
        json!({ "type": "hello", "realm_id": "quota-realm", "nickname": "Q2" }).to_string(),
    ))
    .await
    .unwrap();
    let _ = recv_json(&mut q2).await;
    q3.send(WsMsg::Text(
        json!({ "type": "hello", "realm_id": "quota-realm", "nickname": "Q3" }).to_string(),
    ))
    .await
    .unwrap();
    let q3_closed = tokio::time::timeout(Duration::from_secs(2), q3.next())
        .await
        .expect("q3 must be rejected")
        .expect("close item");
    match q3_closed {
        Ok(WsMsg::Close(Some(cf))) => assert_eq!(u16::from(cf.code), 4001),
        Ok(WsMsg::Close(None)) | Err(_) => {}
        other => panic!("expected CloseFrame 4001 on realm quota exceeded, got {other:?}"),
    }

    // 2. Oversized WS Frame Bomb (> 8192 bytes) -> rejected with CloseFrame 1009!
    let (mut ws_bomb, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    ws_bomb
        .send(WsMsg::Text(format!(
            "{{\"type\":\"chat\",\"message\":\"{}\"}}",
            "A".repeat(9_000)
        )))
        .await
        .unwrap();
    let bomb_closed = tokio::time::timeout(Duration::from_secs(2), ws_bomb.next())
        .await
        .expect("oversized frame must close socket")
        .expect("close item");
    match bomb_closed {
        Ok(WsMsg::Close(Some(cf))) => assert_eq!(u16::from(cf.code), 1009),
        Ok(WsMsg::Close(None)) | Err(_) => {}
        other => panic!("expected CloseFrame 1009 on oversized frame, got {other:?}"),
    }

    // 3. Duplicate Authenticated Account Supersede (zero ghost clone!)
    let (mut ws_old, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    ws_old
        .send(WsMsg::Text(
            json!({
                "type": "hello",
                "token": tok_vael,
                "realm_id": "elrios-main",
                "nickname": "Vael",
                "guild_name": "RedKnights",
                "pos": [0.0, 0.0, 0.0]
            })
            .to_string(),
        ))
        .await
        .unwrap();
    let s_old = recv_json(&mut ws_old).await;
    assert_eq!(s_old["online_count"], 1);

    let (mut ws_new, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    ws_new
        .send(WsMsg::Text(
            json!({
                "type": "hello",
                "token": tok_vael,
                "realm_id": "elrios-main",
                "nickname": "Vael",
                "guild_name": "RedKnights",
                "pos": [0.0, 0.0, 0.0]
            })
            .to_string(),
        ))
        .await
        .unwrap();
    let s_new = recv_json(&mut ws_new).await;
    assert_eq!(
        s_new["online_count"], 1,
        "reconnecting same account MUST supersede old ghost peer so online_count stays 1"
    );
    let old_closed = tokio::time::timeout(Duration::from_secs(2), ws_old.next())
        .await
        .expect("superseded socket must close immediately")
        .expect("close item");
    match old_closed {
        Ok(WsMsg::Close(Some(cf))) => assert_eq!(u16::from(cf.code), 4001),
        Ok(WsMsg::Close(None)) | Err(_) => {}
        other => panic!("expected CloseFrame 4001 on superseded socket, got {other:?}"),
    }

    // 4. Velocity Clamp Anti-Cheat + AOI Hysteresis & Guild Override + sync_request
    let (mut ws_far_stranger, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    let (mut ws_far_guildie, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    ws_far_stranger
        .send(WsMsg::Text(
            json!({
                "type": "hello",
                "realm_id": "elrios-main",
                "nickname": "FarStranger",
                "pos": [6000.0, 0.0, 0.0]
            })
            .to_string(),
        ))
        .await
        .unwrap();
    let _ = recv_json(&mut ws_far_stranger).await;
    let _ = recv_until_type(&mut ws_new, "player_join").await;

    ws_far_guildie
        .send(WsMsg::Text(
            json!({
                "type": "hello",
                "realm_id": "elrios-main",
                "nickname": "FarGuildie",
                "guild_name": "RedKnights",
                "pos": [6000.0, 0.0, 0.0]
            })
            .to_string(),
        ))
        .await
        .unwrap();
    let _ = recv_json(&mut ws_far_guildie).await;
    let _ = recv_until_type(&mut ws_new, "player_join").await;
    let _ = recv_until_type(&mut ws_far_stranger, "player_join").await;

    // Vael moves with spoofed 1,000,000 cm/s velocity!
    ws_new
        .send(WsMsg::Text(
            json!({
                "type": "move",
                "pos": [50.0, 0.0, 0.0],
                "vel": [1_000_000.0, 0.0, 0.0],
                "is_right": true,
                "anim_state": "run"
            })
            .to_string(),
        ))
        .await
        .unwrap();

    // FarGuildie (same guild!) STILL receives Vael's batch with clamped velocity <= MAX_SPEED_CM_PER_SEC!
    let guild_batch = recv_until_type(&mut ws_far_guildie, "world_delta_batch").await;
    let vx = guild_batch["deltas"][0]["vel"][0].as_f64().unwrap();
    assert!(
        vx <= (MAX_SPEED_CM_PER_SEC as f64) + 0.5,
        "velocity must be clamped to MAX_SPEED_CM_PER_SEC, got {vx}"
    );

    // Cross-realm whisper attempt denied & logged in attribution audit!
    let q1_peer = fabric
        .world_hub()
        .list_instances_filtered(Some("quota-realm"))
        .1[0]
        .room_seq;
    assert!(q1_peer >= 1);
    let _ = fabric.world_hub().send_whisper(
        s_new["self_peer_id"].as_str().unwrap(),
        "nonexistent",
        "hi",
    );
    // Grab an actual peer_id from quota-realm via sync_request on q1
    q1.send(WsMsg::Text(json!({ "type": "sync_request" }).to_string()))
        .await
        .unwrap();
    let q1_snap = recv_until_type(&mut q1, "world_snapshot").await;
    let q1_pid = q1_snap["self_peer_id"].as_str().unwrap();
    let denied = fabric.world_hub().send_whisper(
        s_new["self_peer_id"].as_str().unwrap(),
        q1_pid,
        "cross-realm leak attempt",
    );
    assert!(denied.is_none(), "cross-realm whisper MUST be denied");

    // 5. Zero-Rewind Resume Proof: Vael moves to x=100 -> flush -> moves to x=420 -> flush -> sends chat.
    //    Rejoiner requesting resume_from_seq BEFORE x=100 gets authoritative x=420 in snapshot + missed chat ONLY
    //    and NEVER receives obsolete x=100 world_delta_batch!
    let seq_before = guild_batch["seq"].as_u64().unwrap();
    ws_new
        .send(WsMsg::Text(
            json!({ "type": "move", "pos": [100.0, 0.0, 0.0], "anim_state": "run" }).to_string(),
        ))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(75)).await;
    ws_new
        .send(WsMsg::Text(
            json!({ "type": "move", "pos": [420.0, 0.0, 0.0], "anim_state": "wait" }).to_string(),
        ))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(75)).await;
    ws_new
        .send(WsMsg::Text(
            json!({ "type": "chat", "message": "Zero-rewind chat!" }).to_string(),
        ))
        .await
        .unwrap();
    let _ = recv_until_type(&mut ws_new, "world_chat").await;

    let (mut ws_resume, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    ws_resume
        .send(WsMsg::Text(
            json!({
                "type": "hello",
                "realm_id": "elrios-main",
                "nickname": "ZeroRewindPeer",
                "resume_from_seq": seq_before
            })
            .to_string(),
        ))
        .await
        .unwrap();
    let r_snap = recv_json(&mut ws_resume).await;
    assert_eq!(r_snap["type"], "world_snapshot");
    let vael_in_snap = r_snap["players"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["nickname"] == "Vael")
        .unwrap();
    assert!((vael_in_snap["pos"][0].as_f64().unwrap() - 420.0).abs() < 0.1);
    // Next frame MUST be the missed world_chat — NOT an obsolete x=100 world_delta_batch!
    let r_next = recv_json(&mut ws_resume).await;
    assert_eq!(
        r_next["type"], "world_chat",
        "zero-rewind resume must NOT replay stale delta batches behind snapshot; got {r_next:?}"
    );
    assert_eq!(r_next["message"], "Zero-rewind chat!");

    let tel = fabric.world_hub().telemetry();
    assert!(tel.quota_rejections_total >= 1);
    assert!(tel.oversized_frames_rejected >= 1);
    assert!(tel.duplicate_peers_superseded >= 1);
    assert!(tel.cross_realm_violations_denied >= 1);
    assert!(tel.aoi_deltas_filtered >= 1);

    let attrs = fabric.world_hub().attribution_events(50);
    assert!(attrs
        .iter()
        .any(|e| e.fault == SyncBoundaryFaultKind::RealmQuotaExceeded));
    assert!(attrs
        .iter()
        .any(|e| e.fault == SyncBoundaryFaultKind::OversizedFrameRejected));
    assert!(attrs
        .iter()
        .any(|e| e.fault == SyncBoundaryFaultKind::DuplicateAccountSuperseded));
    assert!(attrs
        .iter()
        .any(|e| e.fault == SyncBoundaryFaultKind::CrossRealmWhisperDenied));

    // Verify town chat was durably persisted in the ledger (accessible to backend/admin),
    // while a fresh relogging user receives ZERO historical chat replay!
    let persisted = fabric
        .ledger()
        .list_recent_chat_logs(Some("ruben_village"), Some("town"), 20);
    assert!(
        persisted.iter().any(|m| m.message == "Zero-rewind chat!"),
        "backend ledger must persist town chat durably"
    );

    let (mut ws_relog, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    ws_relog
        .send(WsMsg::Text(
            json!({
                "type": "hello",
                "realm_id": "elrios-main",
                "nickname": "FreshRelogUser"
            })
            .to_string(),
        ))
        .await
        .unwrap();
    let relog_snap = recv_json(&mut ws_relog).await;
    assert_eq!(relog_snap["type"], "world_snapshot");
    let maybe_old_chat = tokio::time::timeout(Duration::from_millis(120), ws_relog.next()).await;
    if let Ok(Some(Ok(WsMsg::Text(raw)))) = maybe_old_chat {
        let parsed: Value = serde_json::from_str(&raw).unwrap_or_default();
        assert_ne!(
            parsed["type"], "world_chat",
            "fresh relog user MUST NOT receive historical persisted chat!"
        );
    }

    server.abort();
}

#[tokio::test]
async fn town_wide_visibility_stationary_aoi_entry_and_partial_appearance_preserve_companions() {
    let fabric = build_in_memory_fabric();
    let app = build_router(fabric.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let url = format!("ws://{addr}/v1/world/ws/ruben_village");
    let (mut ws_west, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    let (mut ws_east, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    let (mut ws_far, _) = tokio_tungstenite::connect_async(&url).await.unwrap();

    // 1. Friends on opposite ends of Ruben Village (x=500 vs x=5500 -> 5000cm apart) MUST see each other!
    ws_west
        .send(WsMsg::Text(
            json!({
                "type": "hello",
                "realm_id": "elrios-main",
                "nickname": "WestFriend",
                "hero_id": "elsword",
                "mount_id": "mount_kousika",
                "pet_id": "pet_miho",
                "pos": [500.0, 68.0, 0.0]
            })
            .to_string(),
        ))
        .await
        .unwrap();
    let snap_west = recv_json(&mut ws_west).await;
    let peer_west = snap_west["self_peer_id"].as_str().unwrap().to_string();

    ws_east
        .send(WsMsg::Text(
            json!({
                "type": "hello",
                "realm_id": "elrios-main",
                "nickname": "EastFriend",
                "hero_id": "rena",
                "pos": [5500.0, 68.0, 0.0]
            })
            .to_string(),
        ))
        .await
        .unwrap();
    let _ = recv_json(&mut ws_east).await;
    let _ = recv_until_type(&mut ws_west, "player_join").await;

    // Far stationary friend at x=7500 (7000cm from WestFriend -> initially outside AOI)
    ws_far
        .send(WsMsg::Text(
            json!({
                "type": "hello",
                "realm_id": "elrios-main",
                "nickname": "FarStationary",
                "hero_id": "ara",
                "pos": [7500.0, 68.0, 0.0]
            })
            .to_string(),
        ))
        .await
        .unwrap();
    let snap_far = recv_json(&mut ws_far).await;
    let peer_far = snap_far["self_peer_id"].as_str().unwrap().to_string();
    let _ = recv_until_type(&mut ws_west, "player_join").await;
    let _ = recv_until_type(&mut ws_east, "player_join").await;

    // WestFriend moves slightly -> EastFriend (5000cm away across Ruben Village!) receives delta immediately!
    ws_west
        .send(WsMsg::Text(
            json!({
                "type": "move",
                "pos": [540.0, 68.0, 0.0],
                "vel": [180.0, 0.0, 0.0],
                "is_right": true,
                "anim_state": "run"
            })
            .to_string(),
        ))
        .await
        .unwrap();
    let east_batch = recv_until_type(&mut ws_east, "world_delta_batch").await;
    assert!(
        east_batch["deltas"]
            .as_array()
            .unwrap()
            .iter()
            .any(|d| d["peer_id"] == peer_west),
        "Friends across Ruben Village (5000cm) must receive each other's movement deltas"
    );

    // 2. WestFriend walks into AOI of stationary FarStationary (x=3000 -> 4500cm <= 5200cm):
    //    WestFriend immediately receives FarStationary's position delta without FarStationary moving!
    ws_west
        .send(WsMsg::Text(
            json!({
                "type": "move",
                "pos": [3000.0, 68.0, 0.0],
                "vel": [260.0, 0.0, 0.0],
                "is_right": true,
                "anim_state": "run"
            })
            .to_string(),
        ))
        .await
        .unwrap();
    let west_batch = recv_until_type(&mut ws_west, "world_delta_batch").await;
    assert!(
        west_batch["deltas"]
            .as_array()
            .unwrap()
            .iter()
            .any(|d| d["peer_id"] == peer_far),
        "Entering AOI of a stationary friend must materialize their current delta immediately"
    );

    // 3. Partial Appearance update (nickname only) MUST preserve existing mount_id & pet_id!
    ws_west
        .send(WsMsg::Text(
            json!({
                "type": "appearance",
                "nickname": "WestRenamed"
            })
            .to_string(),
        ))
        .await
        .unwrap();
    let app_ev = recv_until_type(&mut ws_east, "player_appearance").await;
    assert_eq!(app_ev["avatar"]["nickname"], "WestRenamed");
    assert_eq!(app_ev["avatar"]["mount_id"], "mount_kousika");
    assert_eq!(app_ev["avatar"]["pet_id"], "pet_miho");

    server.abort();
}
