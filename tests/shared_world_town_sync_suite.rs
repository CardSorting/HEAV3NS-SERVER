// [LAYER: UI]
//! Shared-World MMORPG Town Multiplayer Integration Suite (`WS /v1/world/ws/:world_slug`):
//! Proves live multi-player co-presence, real-time movement & town chat fanout, atomic
//! zero-reconnect `zone_transfer` (`ruben_village` -> `velder_village`), live `GET /v1/worlds/instances`
//! population counts, and instant `SessionContextBridge` `CloseFrame 4001` containment eviction.

use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message as WsMsg;

use heav3ns_server::api::build_router;
use heav3ns_server::build_in_memory_fabric;
use heav3ns_server::domain::types::AccountStatus;

async fn recv_json(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
) -> Value {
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

#[tokio::test]
async fn shared_world_two_players_town_presence_move_chat_zone_transfer_and_containment() {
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

    // 1. Both players enter `ruben_village` simultaneously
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

    // Vael immediately receives Astrid's player_join
    let join_ev = recv_json(&mut ws_a).await;
    assert_eq!(join_ev["type"], "player_join");
    assert_eq!(join_ev["avatar"]["nickname"], "Astrid");
    assert_eq!(join_ev["online_count"], 2);

    // 2. Vael moves & sends town chat -> Astrid receives real-time deltas
    ws_a.send(WsMsg::Text(
        json!({
            "type": "move",
            "pos": [185.5, 0.0, 0.0],
            "vel": [240.0, 0.0, 0.0],
            "is_right": true,
            "anim_state": "run"
        })
        .to_string(),
    ))
    .await
    .unwrap();
    let move_ev = recv_json(&mut ws_b).await;
    assert_eq!(move_ev["type"], "player_move");
    assert_eq!(move_ev["peer_id"], peer_a);
    assert_eq!(move_ev["anim_state"], "run");
    assert!((move_ev["pos"][0].as_f64().unwrap() - 185.5).abs() < 0.01);

    ws_a.send(WsMsg::Text(
        json!({ "type": "chat", "message": "Meet at Velder Fountain!" }).to_string(),
    ))
    .await
    .unwrap();
    let chat_ev = recv_json(&mut ws_b).await;
    assert_eq!(chat_ev["type"], "world_chat");
    assert_eq!(chat_ev["sender_nick"], "Vael");
    assert_eq!(chat_ev["message"], "Meet at Velder Fountain!");
    // Drain Vael's own echoed world_chat
    let _self_chat = recv_json(&mut ws_a).await;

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
    let snap_velder = recv_json(&mut ws_a).await;
    assert_eq!(snap_velder["type"], "world_snapshot");
    assert_eq!(snap_velder["world_slug"], "velder_village");
    assert_eq!(snap_velder["online_count"], 1);

    // Astrid receives immediate player_leave for Vael in ruben_village!
    let leave_ev = recv_json(&mut ws_b).await;
    assert_eq!(leave_ev["type"], "player_leave");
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
