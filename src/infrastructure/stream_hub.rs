// [LAYER: INFRASTRUCTURE]
//! Real-time `IStreamHub` adapter providing bounded per-topic Tokio broadcast channels,
//! replay rings (`Last-Event-ID`), and optional outbound HTTP forwarding to Cloudflare
//! `GameStreamHubDO` (`/internal/stream/:topic/publish` authenticated via `x-heav3ns-internal-secret`).

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use chrono::Utc;
use serde_json::{json, Value};
use tokio::sync::broadcast;

use crate::domain::interfaces::IStreamHub;
use crate::domain::types::StreamEventEnvelope;
use crate::plumbing::sync::SharedState;

const MAX_TOPICS: usize = 4_096;
const MAX_BACKLOG_PER_TOPIC: usize = 512;
const BROADCAST_CAPACITY: usize = 256;

struct TopicState {
    tx: broadcast::Sender<StreamEventEnvelope>,
    backlog: VecDeque<StreamEventEnvelope>,
}

pub struct HybridStreamHub {
    topics: SharedState<HashMap<String, TopicState>>,
    seq: AtomicU64,
    cf_stream_hub_url: Option<String>,
    internal_secret: Option<String>,
    http_client: reqwest::Client,
}

impl std::fmt::Debug for HybridStreamHub {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HybridStreamHub")
            .field("cf_stream_hub_url", &self.cf_stream_hub_url)
            .finish()
    }
}

impl HybridStreamHub {
    pub fn new(cf_stream_hub_url: Option<String>) -> Self {
        let internal_secret = std::env::var("HEAV3NS_INTERNAL_SECRET")
            .ok()
            .filter(|s| !s.trim().is_empty());
        let http_client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(3))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            topics: SharedState::default(),
            seq: AtomicU64::new(0),
            cf_stream_hub_url,
            internal_secret,
            http_client,
        }
    }

    fn forward_to_cf_edge(&self, topic: &str, event: &str, data: &Value) {
        let Some(ref base_url) = self.cf_stream_hub_url else {
            return;
        };
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let url = format!(
            "{}/internal/stream/{}/publish",
            base_url.trim_end_matches('/'),
            topic
        );
        let client = self.http_client.clone();
        let secret = self.internal_secret.clone();
        let body = json!({ "event": event, "data": data });
        handle.spawn(async move {
            let mut req = client.post(&url).json(&body);
            if let Some(sec) = secret {
                req = req.header("x-heav3ns-internal-secret", sec);
            }
            let _ = req.send().await;
        });
    }
}

impl IStreamHub for HybridStreamHub {
    fn publish(&self, topic: &str, event: &str, data: Value) -> StreamEventEnvelope {
        let id = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
        let env = StreamEventEnvelope {
            id,
            topic: topic.to_string(),
            event: event.to_string(),
            data: data.clone(),
            created_at: Utc::now().to_rfc3339(),
        };
        {
            let mut guard = self.topics.write();
            if guard.len() >= MAX_TOPICS && !guard.contains_key(topic) {
                if let Some(evict_key) = guard
                    .iter()
                    .find(|(_, st)| st.tx.receiver_count() == 0)
                    .map(|(k, _)| k.clone())
                {
                    guard.remove(&evict_key);
                }
            }
            let entry = guard.entry(topic.to_string()).or_insert_with(|| {
                let (tx, _) = broadcast::channel(BROADCAST_CAPACITY);
                TopicState {
                    tx,
                    backlog: VecDeque::with_capacity(64),
                }
            });
            entry.backlog.push_back(env.clone());
            while entry.backlog.len() > MAX_BACKLOG_PER_TOPIC {
                entry.backlog.pop_front();
            }
            let _ = entry.tx.send(env.clone());
        }
        self.forward_to_cf_edge(topic, event, &data);
        env
    }

    fn subscribe(&self, topic: &str) -> broadcast::Receiver<StreamEventEnvelope> {
        let mut guard = self.topics.write();
        let entry = guard.entry(topic.to_string()).or_insert_with(|| {
            let (tx, _) = broadcast::channel(BROADCAST_CAPACITY);
            TopicState {
                tx,
                backlog: VecDeque::with_capacity(64),
            }
        });
        entry.tx.subscribe()
    }

    fn backlog_since(&self, topic: &str, since_id: u64) -> Vec<StreamEventEnvelope> {
        let guard = self.topics.read();
        let Some(entry) = guard.get(topic) else {
            return Vec::new();
        };
        entry
            .backlog
            .iter()
            .filter(|ev| ev.id > since_id)
            .cloned()
            .collect()
    }

    fn active_topics(&self) -> usize {
        self.topics.read().len()
    }

    fn sweep_zombies(&self) -> usize {
        let mut guard = self.topics.write();
        let before = guard.len();
        guard.retain(|_, st| st.tx.receiver_count() > 0 || !st.backlog.is_empty());
        before.saturating_sub(guard.len())
    }
}
