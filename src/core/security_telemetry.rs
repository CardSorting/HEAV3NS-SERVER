// [LAYER: CORE]
//! Security telemetry, abuse intelligence, and runtime counters (mirrors GALXAI's `SecurityTelemetryHub`).

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::Utc;
use serde::Serialize;
use uuid::Uuid;

use crate::domain::types::SecurityAuditEvent;
use crate::plumbing::secret_redactor::redact_secret_text;
use crate::plumbing::sync::SharedState;

const MAX_TELEMETRY_EVENTS: usize = 2_000;
const CAMPAIGN_WINDOW_MS: i64 = 600_000; // 10 minutes
const CAMPAIGN_DISTINCT_ACTORS_THRESHOLD: usize = 4;
const MAX_SINGLE_SIGNAL_CATEGORY_POINTS: u32 = 45;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AbuseSignalKind {
    LoginFailure,
    RateLimitHit,
    IdempotencyPayloadTamper,
    DisposableHandlePattern,
    CrossAccountCampaign,
}

impl AbuseSignalKind {
    pub fn weight(self) -> u32 {
        match self {
            Self::LoginFailure => 12,
            Self::RateLimitHit => 15,
            Self::IdempotencyPayloadTamper => 30,
            Self::DisposableHandlePattern => 10,
            Self::CrossAccountCampaign => 40,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AbuseDisposition {
    Allow,
    Observe,
    Challenge,
    TempRestrict,
}

#[derive(Debug, Clone, Serialize)]
pub struct AbuseScoreAssessment {
    pub actor_key: String,
    pub score: u32,
    pub disposition: AbuseDisposition,
    pub campaign_detected: bool,
    pub known_good_dampened: bool,
}

#[derive(Debug, Default)]
struct AbuseState {
    category_points: HashMap<String, HashMap<AbuseSignalKind, u32>>,
    clean_auths: HashMap<String, u32>,
    target_actors: HashMap<String, Vec<(String, i64)>>,
    active_campaigns: HashSet<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SecurityTelemetrySnapshot {
    pub auth_success_total: u64,
    pub auth_failure_total: u64,
    pub rate_limit_blocks_total: u64,
    pub knc_sessions_total: u64,
    pub udp_datagrams_total: u64,
    pub active_abuse_campaigns: usize,
    pub tracked_abuse_actors: usize,
    pub recent_events: Vec<SecurityAuditEvent>,
}

pub struct SecurityTelemetryHub {
    events: SharedState<VecDeque<SecurityAuditEvent>>,
    abuse: SharedState<AbuseState>,
    auth_success: AtomicU64,
    auth_failure: AtomicU64,
    rate_limit_blocks: AtomicU64,
    knc_sessions: AtomicU64,
    udp_datagrams: AtomicU64,
}

impl Default for SecurityTelemetryHub {
    fn default() -> Self {
        Self::new()
    }
}

impl SecurityTelemetryHub {
    pub fn new() -> Self {
        Self {
            events: SharedState::new(VecDeque::with_capacity(256)),
            abuse: SharedState::default(),
            auth_success: AtomicU64::new(0),
            auth_failure: AtomicU64::new(0),
            rate_limit_blocks: AtomicU64::new(0),
            knc_sessions: AtomicU64::new(0),
            udp_datagrams: AtomicU64::new(0),
        }
    }

    pub fn note_clean_auth(&self, actor_key: &str) {
        let mut guard = self.abuse.write();
        let count = guard.clean_auths.entry(actor_key.to_string()).or_insert(0);
        *count = count.saturating_add(1);
    }

    /// Explainable multi-signal abuse scoring with per-category cap (45 pts), known-good dampening,
    /// cross-account campaign detection (`>=4` distinct actors on one target within `600s`),
    /// and a hard ceiling at `TempRestrict` (never permanent auto-ban).
    pub fn record_abuse_signal(
        &self,
        actor_key: &str,
        target_key: Option<&str>,
        kind: AbuseSignalKind,
    ) -> AbuseScoreAssessment {
        let now_ms = Utc::now().timestamp_millis();
        let mut campaign_triggered = false;
        let (score, known_good_dampened, campaign_detected) = {
            let mut guard = self.abuse.write();
            let cats = guard
                .category_points
                .entry(actor_key.to_string())
                .or_default();
            let entry = cats.entry(kind).or_insert(0);
            *entry = (*entry + kind.weight()).min(MAX_SINGLE_SIGNAL_CATEGORY_POINTS);

            if let Some(target) = target_key {
                let hits = guard.target_actors.entry(target.to_string()).or_default();
                hits.retain(|(_, ts)| now_ms - *ts <= CAMPAIGN_WINDOW_MS);
                hits.push((actor_key.to_string(), now_ms));
                let distinct: HashSet<&str> = hits.iter().map(|(a, _)| a.as_str()).collect();
                if distinct.len() >= CAMPAIGN_DISTINCT_ACTORS_THRESHOLD {
                    if guard.active_campaigns.insert(target.to_string()) {
                        campaign_triggered = true;
                    }
                    let c_entry = guard
                        .category_points
                        .entry(actor_key.to_string())
                        .or_default()
                        .entry(AbuseSignalKind::CrossAccountCampaign)
                        .or_insert(0);
                    *c_entry = (*c_entry + AbuseSignalKind::CrossAccountCampaign.weight())
                        .min(MAX_SINGLE_SIGNAL_CATEGORY_POINTS);
                }
            }

            let raw_sum: u32 = guard
                .category_points
                .get(actor_key)
                .map(|m| m.values().copied().sum())
                .unwrap_or(0);
            let clean = guard.clean_auths.get(actor_key).copied().unwrap_or(0);
            let dampened = clean >= 3;
            let effective = if dampened {
                (raw_sum * 65) / 100
            } else {
                raw_sum
            };
            let in_campaign = target_key
                .map(|t| guard.active_campaigns.contains(t))
                .unwrap_or(false);
            (effective, dampened, in_campaign)
        };

        if campaign_triggered {
            if let Some(target) = target_key {
                self.record(
                    "security.abuse_campaign_detected",
                    "high",
                    actor_key,
                    &format!("coordinated campaign detected targeting '{target}' (>=4 distinct actors within 600s)"),
                );
            }
        }

        let disposition = match score {
            0..=24 => AbuseDisposition::Allow,
            25..=49 => AbuseDisposition::Observe,
            50..=79 => AbuseDisposition::Challenge,
            _ => AbuseDisposition::TempRestrict,
        };

        AbuseScoreAssessment {
            actor_key: actor_key.to_string(),
            score,
            disposition,
            campaign_detected,
            known_good_dampened,
        }
    }

    pub fn record(
        &self,
        category: &str,
        severity: &str,
        actor: &str,
        detail: &str,
    ) -> SecurityAuditEvent {
        let ev = SecurityAuditEvent {
            event_id: format!("sec_{}", Uuid::new_v4().simple()),
            category: category.to_string(),
            severity: severity.to_string(),
            actor: actor.to_string(),
            detail: redact_secret_text(detail),
            created_at: Utc::now().to_rfc3339(),
        };
        let mut guard = self.events.write();
        guard.push_back(ev.clone());
        while guard.len() > MAX_TELEMETRY_EVENTS {
            guard.pop_front();
        }
        ev
    }

    pub fn inc_auth_success(&self) {
        self.auth_success.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_auth_failure(&self) {
        self.auth_failure.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_rate_limit_block(&self) {
        self.rate_limit_blocks.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_knc_session(&self) {
        self.knc_sessions.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_udp_datagram(&self) {
        self.udp_datagrams.fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self, limit: usize) -> SecurityTelemetrySnapshot {
        let recent_events = self
            .events
            .read()
            .iter()
            .rev()
            .take(limit.min(200))
            .cloned()
            .collect();
        let (active_abuse_campaigns, tracked_abuse_actors) = {
            let guard = self.abuse.read();
            (guard.active_campaigns.len(), guard.category_points.len())
        };
        SecurityTelemetrySnapshot {
            auth_success_total: self.auth_success.load(Ordering::Relaxed),
            auth_failure_total: self.auth_failure.load(Ordering::Relaxed),
            rate_limit_blocks_total: self.rate_limit_blocks.load(Ordering::Relaxed),
            knc_sessions_total: self.knc_sessions.load(Ordering::Relaxed),
            udp_datagrams_total: self.udp_datagrams.load(Ordering::Relaxed),
            active_abuse_campaigns,
            tracked_abuse_actors,
            recent_events,
        }
    }
}
