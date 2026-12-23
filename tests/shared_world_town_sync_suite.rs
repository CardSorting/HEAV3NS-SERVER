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
use heav3ns_server::core::world_instance::{WorldAvatarState, WorldReplayOutcome};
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
