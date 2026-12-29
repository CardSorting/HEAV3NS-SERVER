// [LAYER: INFRASTRUCTURE]
//! Dedicated HTTP/2 pooled Cloudflare R2 durable snapshot & D1 chat/telemetry bridge.
//! - Compresses R2 snapshots with gzip (transparently gunzipping on cold boot while staying
//!   100% backward-compatible with legacy plain-JSON snapshots).
//! - Distinguishes genuine `404 NotFound` from transient R2 errors so cold container boots
//!   fail closed instead of overwriting existing player accounts with an empty ledger.
//! - Coalesces burst snapshot PUTs onto a single persistent background worker thread and
//!   debounces non-critical telemetry/chat snapshot pushes.

use std::io::{Read, Write};
use std::sync::Arc;
use std::time::{Duration, Instant};

use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use flate2::Compression;
use parking_lot::Mutex;

use crate::domain::error::ServerError;
use crate::domain::observability::TelemetrySinkEvent;
use crate::domain::types::ChatMessageRecord;

pub(crate) fn gzip_compress_snapshot(raw: &[u8]) -> Option<Vec<u8>> {
    let mut encoder = GzEncoder::new(Vec::with_capacity(raw.len() / 4), Compression::fast());
    encoder.write_all(raw).ok()?;
    encoder.finish().ok()
}

pub(crate) fn maybe_gunzip_snapshot(raw: Vec<u8>) -> Result<Vec<u8>, ServerError> {
    if raw.len() >= 2 && raw[0] == 0x1f && raw[1] == 0x8b {
        let mut decoder = GzDecoder::new(&raw[..]);
        let mut out = Vec::new();
        // Bound decompressed snapshot size at 128 MiB to prevent memory exhaustion
        decoder
            .by_ref()
            .take(128 * 1024 * 1024)
            .read_to_end(&mut out)
            .map_err(|e| ServerError::Storage(format!("corrupt gzip R2 snapshot: {e}")))?;
        return Ok(out);
    }
    Ok(raw)
}

pub(crate) enum RemoteFetchOutcome {
    Found(Vec<u8>),
    NotFound,
    TransientError(String),
}

enum RemoteSyncCommand {
    Snapshot {
        bytes: Vec<u8>,
        wal_seq: u64,
        ack: Option<std::sync::mpsc::SyncSender<bool>>,
    },
    ChatLog(ChatMessageRecord),
    Telemetry(TelemetrySinkEvent),
}

#[derive(Clone)]
pub(crate) struct RemoteSnapshotBridge {
    snapshot_url: String,
    internal_secret: String,
    tx: std::sync::mpsc::SyncSender<RemoteSyncCommand>,
    last_async_snapshot_at: Arc<Mutex<Option<Instant>>>,
}

impl RemoteSnapshotBridge {
    pub(crate) fn from_env() -> Option<Self> {
        let cf_mode = std::env::var("HEAV3NS_CLOUDFLARE")
            .map(|v| matches!(v.trim(), "1" | "true" | "TRUE"))
            .unwrap_or(false);
        let force_url = std::env::var("HEAV3NS_SNAPSHOT_SYNC_URL")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let snapshot_url = force_url.or_else(|| {
            if !cf_mode {
                return None;
            }
            std::env::var("HEAV3NS_CF_COORDINATION_URL")
                .or_else(|_| std::env::var("HEAV3NS_PUBLIC_BASE_URL"))
                .ok()
                .map(|s| s.trim().trim_end_matches('/').to_string())
                .filter(|s| s.starts_with("http://") || s.starts_with("https://"))
                .map(|b| format!("{b}/internal/persistence/snapshot"))
        })?;
        let chat_log_url = if let Some(prefix) = snapshot_url.strip_suffix("/snapshot") {
            format!("{prefix}/chat-log")
        } else {
            format!("{}/chat-log", snapshot_url.trim_end_matches('/'))
        };
        let telemetry_url = if let Some(prefix) = snapshot_url.strip_suffix("/snapshot") {
            format!("{prefix}/telemetry")
        } else {
            format!("{}/telemetry", snapshot_url.trim_end_matches('/'))
        };
        let internal_secret = std::env::var("HEAV3NS_INTERNAL_SECRET")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())?;

        // Single dedicated pooled HTTP/2 persistence worker (eliminates per-mutation OS thread
        // & Tokio runtime churn, coalesces burst snapshot PUTs, and retries transient R2 blips).
        let (tx, rx) = std::sync::mpsc::sync_channel::<RemoteSyncCommand>(256);
        let worker_snap_url = snapshot_url.clone();
        let worker_chat_url = chat_log_url;
        let worker_tel_url = telemetry_url;
        let worker_secret = internal_secret.clone();
        let _ = std::thread::Builder::new()
            .name("heav3ns-r2-sync".to_string())
            .spawn(move || {
                let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                else {
                    return;
                };
                let Ok(client) = reqwest::Client::builder()
                    .pool_max_idle_per_host(4)
                    .tcp_keepalive(Duration::from_secs(30))
                    .timeout(Duration::from_secs(8))
                    .build()
                else {
                    return;
                };
                rt.block_on(async move {
                    while let Ok(first_cmd) = rx.recv() {
                        let mut latest_snap: Option<(Vec<u8>, u64)> = None;
                        let mut snap_acks: Vec<std::sync::mpsc::SyncSender<bool>> = Vec::new();
                        let mut chats: Vec<ChatMessageRecord> = Vec::new();
                        let mut tels: Vec<TelemetrySinkEvent> = Vec::new();

                        let mut absorb = |cmd: RemoteSyncCommand| match cmd {
                            RemoteSyncCommand::Snapshot {
                                bytes,
                                wal_seq,
                                ack,
                            } => {
                                if latest_snap
                                    .as_ref()
                                    .map(|(_, prev)| wal_seq >= *prev)
                                    .unwrap_or(true)
                                {
                                    latest_snap = Some((bytes, wal_seq));
                                }
                                if let Some(a) = ack {
                                    snap_acks.push(a);
                                }
                            }
                            RemoteSyncCommand::ChatLog(rec) => chats.push(rec),
                            RemoteSyncCommand::Telemetry(ev) => tels.push(ev),
                        };

                        absorb(first_cmd);
                        while let Ok(more) = rx.try_recv() {
                            absorb(more);
                        }

                        if let Some((bytes, wal_seq)) = latest_snap {
                            let (wire_body, encoding) = match gzip_compress_snapshot(&bytes) {
                                Some(gz) if gz.len() < bytes.len() => (gz, Some("gzip")),
                                _ => (bytes, None),
                            };
                            let mut ok = false;
                            for attempt in 0..3u32 {
                                let mut req = client
                                    .put(&worker_snap_url)
                                    .header("x-heav3ns-internal-secret", &worker_secret)
                                    .header("x-heav3ns-snapshot-wal-seq", wal_seq.to_string())
                                    .header(
                                        "content-type",
                                        if encoding.is_some() {
                                            "application/gzip"
                                        } else {
                                            "application/json"
                                        },
                                    );
                                if let Some(enc) = encoding {
                                    req = req.header("x-heav3ns-snapshot-encoding", enc);
                                }
                                let res = req.body(wire_body.clone()).send().await;
                                match res {
                                    Ok(resp) if resp.status().is_success() => {
                                        ok = true;
                                        break;
                                    }
                                    Ok(resp) if resp.status().as_u16() == 409 => {
                                        break;
                                    }
                                    _ if attempt < 2 => {
                                        tokio::time::sleep(Duration::from_millis(
                                            150 * u64::from(attempt + 1),
                                        ))
                                        .await;
                                    }
                                    _ => break,
                                }
                            }
                            for a in snap_acks {
                                let _ = a.try_send(ok);
                            }
                        }

                        for rec in chats {
                            let _ = client
                                .post(&worker_chat_url)
                                .header("x-heav3ns-internal-secret", &worker_secret)
                                .json(&rec)
                                .send()
                                .await;
                        }
                        for ev in tels {
                            let _ = client
                                .post(&worker_tel_url)
                                .header("x-heav3ns-internal-secret", &worker_secret)
                                .json(&ev)
                                .send()
                                .await;
                        }
                    }
                });
            });

        Some(Self {
            snapshot_url,
            internal_secret,
            tx,
            last_async_snapshot_at: Arc::new(Mutex::new(None)),
        })
    }

    pub(crate) fn fetch_snapshot_bytes(&self) -> RemoteFetchOutcome {
        let url = self.snapshot_url.clone();
        let secret = self.internal_secret.clone();
        std::thread::spawn(move || {
            let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                return RemoteFetchOutcome::TransientError(
                    "failed to build snapshot hydration runtime".to_string(),
                );
            };
            rt.block_on(async move {
                let Ok(client) = reqwest::Client::builder()
                    .timeout(Duration::from_secs(10))
                    .build()
                else {
                    return RemoteFetchOutcome::TransientError(
                        "failed to build snapshot hydration client".to_string(),
                    );
                };
                let mut last_err = "unknown snapshot fetch error".to_string();
                for attempt in 0..4u32 {
                    match client
                        .get(&url)
                        .header("x-heav3ns-internal-secret", &secret)
                        .send()
                        .await
                    {
                        Ok(resp) if resp.status().is_success() => match resp.bytes().await {
                            Ok(b) => return RemoteFetchOutcome::Found(b.to_vec()),
                            Err(e) => last_err = format!("body read failed: {e}"),
                        },
                        Ok(resp) if resp.status().as_u16() == 404 => {
                            return RemoteFetchOutcome::NotFound;
                        }
                        Ok(resp) => {
                            last_err = format!("HTTP {}", resp.status());
                        }
                        Err(e) => {
                            last_err = format!("network error: {e}");
                        }
                    }
                    if attempt < 3 {
                        tokio::time::sleep(Duration::from_millis(200 * (1u64 << attempt))).await;
                    }
                }
                RemoteFetchOutcome::TransientError(last_err)
            })
        })
        .join()
        .unwrap_or_else(|_| {
            RemoteFetchOutcome::TransientError("snapshot fetch thread panicked".to_string())
        })
    }

    pub(crate) fn push_snapshot_bytes(&self, bytes: Vec<u8>, wal_seq: u64, await_durable: bool) {
        if !await_durable {
            let mut last = self.last_async_snapshot_at.lock();
            if last
                .map(|t| t.elapsed() < Duration::from_secs(15))
                .unwrap_or(false)
            {
                return;
            }
            *last = Some(Instant::now());
            let _ = self.tx.try_send(RemoteSyncCommand::Snapshot {
                bytes,
                wal_seq,
                ack: None,
            });
            return;
        }
        let (ack_tx, ack_rx) = std::sync::mpsc::sync_channel::<bool>(1);
        if self
            .tx
            .send(RemoteSyncCommand::Snapshot {
                bytes,
                wal_seq,
                ack: Some(ack_tx),
            })
            .is_ok()
        {
            let _ = ack_rx.recv_timeout(Duration::from_secs(6));
            *self.last_async_snapshot_at.lock() = Some(Instant::now());
        }
    }

    pub(crate) fn push_chat_log(&self, record: ChatMessageRecord) {
        let _ = self.tx.try_send(RemoteSyncCommand::ChatLog(record));
    }

    pub(crate) fn push_telemetry_event(&self, event: TelemetrySinkEvent) {
        let _ = self.tx.try_send(RemoteSyncCommand::Telemetry(event));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gzip_snapshot_roundtrip_and_plain_json_compat() {
        let sample = "{\"version\":2,\"payload\":\"heav3ns_resilience_test\"}".repeat(64);
        let compressed = gzip_compress_snapshot(sample.as_bytes()).expect("gzip compress");
        assert!(compressed.len() < sample.len() / 4);
        assert_eq!(&compressed[..2], &[0x1f, 0x8b]);
        let restored = maybe_gunzip_snapshot(compressed).expect("gunzip");
        assert_eq!(restored, sample.as_bytes());
        let passthrough = maybe_gunzip_snapshot(sample.as_bytes().to_vec()).expect("plain json");
        assert_eq!(passthrough, sample.as_bytes());
    }
}
