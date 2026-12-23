// [LAYER: UI]
//! Live WebSocket tunnels for KNC TCP (`/v1/tcp-tunnel/:port`) and `CKTDNUDP` (`/v1/udp-tunnel/:port`).
//! Wired into `SessionContextBridge` so account containment, `revoke-all`, or duplicate-unit
//! superseding immediately terminates live sockets with zero ghost/context leaks.

use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, State};
use axum::response::Response;
use futures_util::{SinkExt, StreamExt};
use tokio::sync::mpsc;

use crate::core::knc_session::KncSessionState;
use crate::core::HeavensGameFabric;

pub async fn tcp_tunnel_ws(
    State(fabric): State<HeavensGameFabric>,
    Path(_port): Path<u16>,
    ws: WebSocketUpgrade,
) -> Response {
    ws.on_upgrade(move |socket| handle_knc_tcp_socket(socket, fabric))
}

async fn handle_knc_tcp_socket(socket: WebSocket, fabric: HeavensGameFabric) {
    fabric.telemetry().inc_knc_session();
    let (tunnel_id, mut cancel_rx) = fabric.session_bridge().register_knc_tunnel();
    let (mut ws_tx, mut ws_rx) = socket.split();
    let (mut session, handshake_frame) = KncSessionState::new();
    let mut chat_rx = fabric.subscribe_knc_chat();
    let mut last_bound: (Option<String>, Option<i64>) = (None, None);

    if !handshake_frame.is_empty() && ws_tx.send(Message::Binary(handshake_frame)).await.is_err() {
        fabric.session_bridge().unregister_knc_tunnel(&tunnel_id);
        return;
    }

    loop {
        tokio::select! {
            changed = cancel_rx.changed() => {
                if changed.is_ok() {
                    let reason_opt = cancel_rx.borrow().clone();
                    if let Some(reason) = reason_opt {
                        let _ = ws_tx
                            .send(Message::Close(Some(CloseFrame {
                                code: 4001,
                                reason: reason.into(),
                            })))
                            .await;
                        break;
                    }
                } else {
                    break;
                }
            }
            maybe_msg = ws_rx.next() => {
                let Some(Ok(msg)) = maybe_msg else {
                    break;
                };
                match msg {
                    Message::Binary(bytes) => {
                        let (frames, _chat) = session.feed_bytes(&fabric, &bytes);
                        let cur_uid = session.active_unit.as_ref().map(|u| u.unit_uid);
                        if session.account_id != last_bound.0 || cur_uid != last_bound.1 {
                            if let Some(ref acc_id) = session.account_id {
                                let world = session
                                    .active_unit
                                    .as_ref()
                                    .map(|u| u.last_world_slug.clone());
                                fabric.session_bridge().bind_knc_identity(
                                    &tunnel_id,
                                    acc_id,
                                    cur_uid,
                                    world,
                                );
                            }
                            last_bound = (session.account_id.clone(), cur_uid);
                        }
                        for frame in frames {
                            if ws_tx.send(Message::Binary(frame)).await.is_err() {
                                fabric.session_bridge().unregister_knc_tunnel(&tunnel_id);
                                return;
                            }
                        }
                    }
                    Message::Close(_) => break,
                    Message::Ping(p) => {
                        let _ = ws_tx.send(Message::Pong(p)).await;
                    }
                    _ => {}
                }
            }
            Ok(chat_msg) = chat_rx.recv() => {
                if session.user_uid > 0 {
                    if let Some(frame) = session.encode_chat_not(&chat_msg) {
                        if ws_tx.send(Message::Binary(frame)).await.is_err() {
                            break;
                        }
                    }
                }
            }
        }
    }

    fabric.session_bridge().unregister_knc_tunnel(&tunnel_id);
}

pub async fn udp_tunnel_ws(
    State(fabric): State<HeavensGameFabric>,
    Path(port): Path<u16>,
    ws: WebSocketUpgrade,
) -> Response {
    ws.on_upgrade(move |socket| handle_udp_relay_socket(socket, fabric, port))
}

async fn handle_udp_relay_socket(socket: WebSocket, fabric: HeavensGameFabric, port: u16) {
    let (tunnel_id, mut cancel_rx) = fabric.session_bridge().register_udp_tunnel();
    let (mut ws_tx, mut ws_rx) = socket.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<Vec<u8>>();
    let mut bound_unit_uid = 0i64;

    loop {
        tokio::select! {
            changed = cancel_rx.changed() => {
                if changed.is_ok() {
                    let reason_opt = cancel_rx.borrow().clone();
                    if let Some(reason) = reason_opt {
                        let _ = ws_tx
                            .send(Message::Close(Some(CloseFrame {
                                code: 4001,
                                reason: reason.into(),
                            })))
                            .await;
                        break;
                    }
                } else {
                    break;
                }
            }
            maybe_msg = ws_rx.next() => {
                let Some(Ok(msg)) = maybe_msg else {
                    break;
                };
                match msg {
                    Message::Binary(bytes) => {
                        fabric.telemetry().inc_udp_datagram();
                        let (reply_opt, maybe_uid) = fabric.udp_relay().handle_datagram(&bytes, port, &tx);
                        if let Some(uid) = maybe_uid {
                            if uid != bound_unit_uid {
                                bound_unit_uid = uid;
                                fabric.session_bridge().bind_udp_unit(&tunnel_id, uid, None);
                            }
                        }
                        if let Some(reply) = reply_opt {
                            if ws_tx.send(Message::Binary(reply)).await.is_err() {
                                break;
                            }
                        }
                    }
                    Message::Close(_) => break,
                    Message::Ping(p) => {
                        let _ = ws_tx.send(Message::Pong(p)).await;
                    }
                    _ => {}
                }
            }
            Some(outbound) = rx.recv() => {
                if ws_tx.send(Message::Binary(outbound)).await.is_err() {
                    break;
                }
            }
        }
    }

    if bound_unit_uid > 0 {
        fabric.udp_relay().unregister(bound_unit_uid);
    }
    fabric.session_bridge().unregister_udp_tunnel(&tunnel_id);
}
