// [LAYER: CORE]
//! Zero-stall live game observability hub (`GameObservabilityHub`).
//!
//! Combines `HEAV3NS-MICRO`'s bounded ring-buffer `ObservabilityHub` (ADR-0023),
//! `SessionDiagnostics` duration clamping, and zero-PII `TelemetryEnvelopeProjection`
//! (ADR-0028) with MMORPG operational KPIs:
//! - Real-time & Peak CCU
//! - Deduplicated DAU / WAU / MAU & DAU/MAU Stickiness %
//! - D1 & D7 Cohort Retention %
//! - Gameplay session lifecycle & `p50/p95/p99` duration percentiles
//! - Monetization funnel (Revenue, PU, ARPDAU, ARPPU, Payer Conversion %, K-Ching spend, Wishes)
//! - World & Hero popularity + 14-day trend series + durable D1/WAL persistence.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};

use crate::domain::interfaces::IGameLedger;
use crate::domain::observability::{
    percentile_u64, pseudonymize_account_id, DailyTelemetryRollup, DailyTrendPoint,
    GameObservabilitySummary, GameSessionRecord, GameSessionStatus, MonetizationKpis, ObsEvent,
    ObsSeverity, ObsSummary, SessionDurationStats, TelemetrySinkEvent, GAME_TELEMETRY_SCHEMA,
    MAX_OBS_RING_EVENTS, MAX_RECENT_COMPLETED_SESSIONS, MAX_ROLLING_TELEMETRY_DAYS,
    MAX_SESSION_REPORTED_DURATION_MS,
};
use crate::plumbing::sync::SharedState;

#[derive(Default)]
struct ObservabilityState {
    ring: VecDeque<ObsEvent>,
    days: BTreeMap<String, DailyTelemetryRollup>,
    active_sessions: BTreeMap<String, GameSessionRecord>,
    completed_sessions: VecDeque<GameSessionRecord>,
    duration_samples_ms: VecDeque<u64>,
    last_persisted_ms: i64,
}

pub struct GameObservabilityHub {
    capacity: usize,
    ledger: Arc<dyn IGameLedger>,
    state: SharedState<ObservabilityState>,
    seq: AtomicU64,
    total_emitted: AtomicU64,
    dropped_oldest: AtomicU64,
    info_count: AtomicU64,
    warn_count: AtomicU64,
    error_count: AtomicU64,
    critical_count: AtomicU64,
}

impl GameObservabilityHub {
    pub fn new(ledger: Arc<dyn IGameLedger>) -> Self {
        let mut initial = ObservabilityState::default();
        for rollup in ledger.load_telemetry_rollups() {
            initial.days.insert(rollup.day_utc.clone(), rollup);
        }
        prune_old_days(&mut initial.days);
        Self {
            capacity: MAX_OBS_RING_EVENTS,
            ledger,
            state: SharedState::new(initial),
            seq: AtomicU64::new(1),
            total_emitted: AtomicU64::new(0),
            dropped_oldest: AtomicU64::new(0),
            info_count: AtomicU64::new(0),
            warn_count: AtomicU64::new(0),
            error_count: AtomicU64::new(0),
            critical_count: AtomicU64::new(0),
        }
    }

    fn today_utc() -> String {
        Utc::now().format("%Y-%m-%d").to_string()
    }

    fn ensure_day<'a>(
        days: &'a mut BTreeMap<String, DailyTelemetryRollup>,
        day_utc: &str,
    ) -> &'a mut DailyTelemetryRollup {
        if !days.contains_key(day_utc) {
            days.insert(day_utc.to_string(), DailyTelemetryRollup::new(day_utc));
            prune_old_days(days);
        }
        days.get_mut(day_utc).expect("inserted day key must exist")
    }

    /// Zero-stall structured event emission into the bounded ring buffer.
    pub fn emit(
        &self,
        severity: ObsSeverity,
        subsystem: &str,
        category: &str,
        event: &str,
        outcome: &str,
        attrs: BTreeMap<String, String>,
    ) -> ObsEvent {
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        self.total_emitted.fetch_add(1, Ordering::Relaxed);
        match severity {
            ObsSeverity::Info => self.info_count.fetch_add(1, Ordering::Relaxed),
            ObsSeverity::Warn => self.warn_count.fetch_add(1, Ordering::Relaxed),
            ObsSeverity::Error => self.error_count.fetch_add(1, Ordering::Relaxed),
            ObsSeverity::Critical => self.critical_count.fetch_add(1, Ordering::Relaxed),
        };
        let entry = ObsEvent {
            seq,
            at_ms: Utc::now().timestamp_millis(),
            severity,
            subsystem: subsystem.to_string(),
            category: category.to_string(),
            event: event.to_string(),
            outcome: outcome.to_string(),
            attrs,
        };
        let mut st = self.state.write();
        if st.ring.len() >= self.capacity {
            st.ring.pop_front();
            self.dropped_oldest.fetch_add(1, Ordering::Relaxed);
        }
        st.ring.push_back(entry.clone());
        entry
    }

    pub fn recent_events(
        &self,
        severity: Option<ObsSeverity>,
        subsystem: Option<&str>,
        limit: usize,
    ) -> Vec<ObsEvent> {
        let max_n = limit.clamp(1, self.capacity);
        let st = self.state.read();
        st.ring
            .iter()
            .rev()
            .filter(|e| severity.is_none_or(|s| e.severity == s))
            .filter(|e| subsystem.is_none_or(|sub| e.subsystem.eq_ignore_ascii_case(sub)))
            .take(max_n)
            .cloned()
            .collect()
    }

    pub fn ring_summary(&self) -> ObsSummary {
        let buffered = self.state.read().ring.len();
        ObsSummary {
            capacity: self.capacity,
            buffered,
            total_emitted: self.total_emitted.load(Ordering::Relaxed),
            dropped_oldest: self.dropped_oldest.load(Ordering::Relaxed),
            info_count: self.info_count.load(Ordering::Relaxed),
            warn_count: self.warn_count.load(Ordering::Relaxed),
            error_count: self.error_count.load(Ordering::Relaxed),
            critical_count: self.critical_count.load(Ordering::Relaxed),
        }
    }

    fn persist_rollup_if_due(&self, day_utc: &str, force: bool) {
        let now_ms = Utc::now().timestamp_millis();
        let snapshot_opt = {
            let mut st = self.state.write();
            if !force && now_ms - st.last_persisted_ms < 5_000 {
                return;
            }
            st.last_persisted_ms = now_ms;
            st.days.get(day_utc).cloned()
        };
        if let Some(rollup) = snapshot_opt {
            let _ = self.ledger.save_telemetry_rollup(rollup.clone());
            self.ledger
                .ship_telemetry_sink_event(TelemetrySinkEvent::DailyMetricsSnapshot {
                    day_utc: rollup.day_utc,
                    registrations: rollup.registrations,
                    logins: rollup.logins,
                    auth_failures: rollup.auth_failures,
                    peak_ccu: rollup.peak_ccu,
                    sessions_started: rollup.sessions_started,
                    sessions_completed: rollup.sessions_completed,
                    total_session_ms: rollup.total_session_ms,
                    town_chats: rollup.town_chats,
                    whispers: rollup.whispers,
                    cashshop_purchases: rollup.cashshop_purchases,
                    gacha_wishes: rollup.gacha_wishes,
                    iap_transactions: rollup.iap_transactions,
                    iap_revenue_cents: rollup.iap_revenue_cents,
                    updated_at: Utc::now().to_rfc3339(),
                });
        }
    }

    pub fn record_registration(&self, account_id: &str) {
        let day = Self::today_utc();
        let hash = pseudonymize_account_id(account_id);
        let is_new_daily = {
            let mut st = self.state.write();
            let d = Self::ensure_day(&mut st.days, &day);
            d.registrations = d.registrations.saturating_add(1);
            d.new_account_hashes.insert(hash.clone());
            d.active_account_hashes.insert(hash.clone())
        };
        if is_new_daily {
            self.ledger
                .ship_telemetry_sink_event(TelemetrySinkEvent::DailyActive {
                    day_utc: day.clone(),
                    account_hash: hash.clone(),
                    seen_at: Utc::now().to_rfc3339(),
                });
        }
        let mut attrs = BTreeMap::new();
        attrs.insert("account_hash".to_string(), hash);
        self.emit(
            ObsSeverity::Info,
            "auth",
            "lifecycle",
            "account.registered",
            "ok",
            attrs,
        );
        self.persist_rollup_if_due(&day, true);
    }

    pub fn record_login(&self, account_id: Option<&str>, success: bool) {
        let day = Self::today_utc();
        let hash = account_id.map(pseudonymize_account_id);
        let is_new_daily = {
            let mut st = self.state.write();
            let d = Self::ensure_day(&mut st.days, &day);
            if success {
                d.logins = d.logins.saturating_add(1);
                hash.as_ref()
                    .map(|h| d.active_account_hashes.insert(h.clone()))
                    .unwrap_or(false)
            } else {
                d.auth_failures = d.auth_failures.saturating_add(1);
                false
            }
        };
        if is_new_daily {
            if let Some(ref h) = hash {
                self.ledger
                    .ship_telemetry_sink_event(TelemetrySinkEvent::DailyActive {
                        day_utc: day.clone(),
                        account_hash: h.clone(),
                        seen_at: Utc::now().to_rfc3339(),
                    });
            }
        }
        let mut attrs = BTreeMap::new();
        if let Some(h) = hash {
            attrs.insert("account_hash".to_string(), h);
        }
        self.emit(
            if success {
                ObsSeverity::Info
            } else {
                ObsSeverity::Warn
            },
            "auth",
            "session",
            if success {
                "auth.login_ok"
            } else {
                "auth.login_failed"
            },
            if success { "ok" } else { "denied" },
            attrs,
        );
        self.persist_rollup_if_due(&day, success);
    }

    pub fn start_game_session(
        &self,
        session_id: &str,
        account_id: Option<&str>,
        realm_id: &str,
        world_slug: &str,
        hero_id: &str,
    ) {
        let day = Self::today_utc();
        let now_ms = Utc::now().timestamp_millis();
        let hash = pseudonymize_account_id(account_id.unwrap_or(session_id));
        let clean_world = world_slug.trim().to_ascii_lowercase();
        let clean_hero = hero_id.trim().to_ascii_lowercase();

        let (live_ccu, is_new_daily) = {
            let mut st = self.state.write();
            let is_reentry = st.active_sessions.contains_key(session_id);
            st.active_sessions.insert(
                session_id.to_string(),
                GameSessionRecord {
                    session_id: session_id.to_string(),
                    account_hash: hash.clone(),
                    realm_id: realm_id.to_string(),
                    world_slug: clean_world.clone(),
                    hero_id: clean_hero.clone(),
                    status: GameSessionStatus::Active,
                    started_at_ms: now_ms,
                    last_seen_ms: now_ms,
                    ended_at_ms: None,
                    duration_ms: 0,
                    chat_messages_sent: 0,
                    zone_transfers: 0,
                },
            );
            let ccu = st.active_sessions.len() as u64;
            let d = Self::ensure_day(&mut st.days, &day);
            let inserted_active = d.active_account_hashes.insert(hash.clone());
            if !is_reentry {
                d.sessions_started = d.sessions_started.saturating_add(1);
            }
            if ccu > d.peak_ccu {
                d.peak_ccu = ccu;
            }
            *d.world_joins.entry(clean_world.clone()).or_insert(0) += 1;
            *d.hero_joins.entry(clean_hero.clone()).or_insert(0) += 1;
            (ccu, inserted_active)
        };

        if is_new_daily {
            self.ledger
                .ship_telemetry_sink_event(TelemetrySinkEvent::DailyActive {
                    day_utc: day.clone(),
                    account_hash: hash.clone(),
                    seen_at: Utc::now().to_rfc3339(),
                });
        }
        let mut attrs = BTreeMap::new();
        attrs.insert("account_hash".to_string(), hash);
        attrs.insert("realm_id".to_string(), realm_id.to_string());
        attrs.insert("world_slug".to_string(), clean_world);
        attrs.insert("hero_id".to_string(), clean_hero);
        attrs.insert("live_ccu".to_string(), live_ccu.to_string());
        self.emit(
            ObsSeverity::Info,
            "world_session",
            "presence",
            "session.started",
            "ok",
            attrs,
        );
        self.persist_rollup_if_due(&day, true);
    }

    pub fn note_session_zone_transfer(&self, session_id: &str, new_world_slug: &str) {
        let day = Self::today_utc();
        let now_ms = Utc::now().timestamp_millis();
        let clean_world = new_world_slug.trim().to_ascii_lowercase();
        let mut st = self.state.write();
        if let Some(sess) = st.active_sessions.get_mut(session_id) {
            sess.world_slug = clean_world.clone();
            sess.last_seen_ms = now_ms;
            sess.zone_transfers = sess.zone_transfers.saturating_add(1);
        }
        let d = Self::ensure_day(&mut st.days, &day);
        *d.world_joins.entry(clean_world).or_insert(0) += 1;
    }

    pub fn note_session_hero_change(&self, session_id: &str, hero_id: &str) {
        let day = Self::today_utc();
        let clean_hero = hero_id.trim().to_ascii_lowercase();
        let mut st = self.state.write();
        if let Some(sess) = st.active_sessions.get_mut(session_id) {
            if sess.hero_id != clean_hero {
                sess.hero_id = clean_hero.clone();
                let d = Self::ensure_day(&mut st.days, &day);
                *d.hero_joins.entry(clean_hero).or_insert(0) += 1;
            }
        }
    }

    pub fn end_game_session(&self, session_id: &str, status: GameSessionStatus) {
        let day = Self::today_utc();
        let now_ms = Utc::now().timestamp_millis();
        let finalized = {
            let mut st = self.state.write();
            let Some(mut sess) = st.active_sessions.remove(session_id) else {
                return;
            };
            let raw_dur = now_ms.saturating_sub(sess.started_at_ms).max(0) as u64;
            let duration_ms = raw_dur.min(MAX_SESSION_REPORTED_DURATION_MS);
            sess.status = status;
            sess.ended_at_ms = Some(now_ms);
            sess.last_seen_ms = now_ms;
            sess.duration_ms = duration_ms;

            st.duration_samples_ms.push_back(duration_ms);
            if st.duration_samples_ms.len() > 2_048 {
                st.duration_samples_ms.pop_front();
            }
            st.completed_sessions.push_back(sess.clone());
            if st.completed_sessions.len() > MAX_RECENT_COMPLETED_SESSIONS {
                st.completed_sessions.pop_front();
            }
            let d = Self::ensure_day(&mut st.days, &day);
            d.sessions_completed = d.sessions_completed.saturating_add(1);
            d.total_session_ms = d.total_session_ms.saturating_add(duration_ms);
            sess
        };

        let started_iso = DateTime::from_timestamp_millis(finalized.started_at_ms)
            .unwrap_or_else(Utc::now)
            .to_rfc3339();
        let ended_iso = DateTime::from_timestamp_millis(finalized.ended_at_ms.unwrap_or(now_ms))
            .unwrap_or_else(Utc::now)
            .to_rfc3339();
        self.ledger
            .ship_telemetry_sink_event(TelemetrySinkEvent::SessionEnded {
                session_id: finalized.session_id.clone(),
                account_hash: finalized.account_hash.clone(),
                realm_id: finalized.realm_id.clone(),
                world_slug: finalized.world_slug.clone(),
                hero_id: finalized.hero_id.clone(),
                status: finalized.status.as_str().to_string(),
                started_at: started_iso,
                ended_at: ended_iso,
                duration_ms: finalized.duration_ms,
                chat_count: finalized.chat_messages_sent,
                zone_transfers: finalized.zone_transfers,
            });
        let mut attrs = BTreeMap::new();
        attrs.insert("account_hash".to_string(), finalized.account_hash);
        attrs.insert("duration_ms".to_string(), finalized.duration_ms.to_string());
        attrs.insert("status".to_string(), finalized.status.as_str().to_string());
        self.emit(
            ObsSeverity::Info,
            "world_session",
            "presence",
            "session.ended",
            finalized.status.as_str(),
            attrs,
        );
        self.persist_rollup_if_due(&day, true);
    }

    pub fn record_chat_activity(
        &self,
        session_id: Option<&str>,
        account_id: Option<&str>,
        is_whisper: bool,
    ) {
        let day = Self::today_utc();
        let now_ms = Utc::now().timestamp_millis();
        let mut st = self.state.write();
        if let Some(sid) = session_id {
            if let Some(sess) = st.active_sessions.get_mut(sid) {
                sess.chat_messages_sent = sess.chat_messages_sent.saturating_add(1);
                sess.last_seen_ms = now_ms;
            }
        }
        let d = Self::ensure_day(&mut st.days, &day);
        if let Some(aid) = account_id {
            d.active_account_hashes.insert(pseudonymize_account_id(aid));
        }
        if is_whisper {
            d.whispers = d.whispers.saturating_add(1);
        } else {
            d.town_chats = d.town_chats.saturating_add(1);
        }
        drop(st);
        self.persist_rollup_if_due(&day, false);
    }

    pub fn record_cashshop_purchase(&self, account_id: &str, kching_spent: u64) {
        let day = Self::today_utc();
        let hash = pseudonymize_account_id(account_id);
        {
            let mut st = self.state.write();
            let d = Self::ensure_day(&mut st.days, &day);
            d.active_account_hashes.insert(hash.clone());
            d.cashshop_purchases = d.cashshop_purchases.saturating_add(1);
            d.kching_spent_cashshop = d.kching_spent_cashshop.saturating_add(kching_spent);
        }
        let mut attrs = BTreeMap::new();
        attrs.insert("account_hash".to_string(), hash);
        attrs.insert("kching".to_string(), kching_spent.to_string());
        self.emit(
            ObsSeverity::Info,
            "economy",
            "cashshop",
            "cashshop.purchase",
            "ok",
            attrs,
        );
        self.persist_rollup_if_due(&day, true);
    }

    pub fn record_gacha_wish(&self, account_id: &str, pull_count: u64) {
        let day = Self::today_utc();
        let hash = pseudonymize_account_id(account_id);
        {
            let mut st = self.state.write();
            let d = Self::ensure_day(&mut st.days, &day);
            d.active_account_hashes.insert(hash.clone());
            d.gacha_wishes = d.gacha_wishes.saturating_add(pull_count.max(1));
        }
        self.persist_rollup_if_due(&day, false);
    }

    pub fn record_kching_conversion(&self, account_id: &str, kching_amount: u64) {
        let day = Self::today_utc();
        let hash = pseudonymize_account_id(account_id);
        {
            let mut st = self.state.write();
            let d = Self::ensure_day(&mut st.days, &day);
            d.active_account_hashes.insert(hash);
            d.kching_converted_astrals = d.kching_converted_astrals.saturating_add(kching_amount);
        }
        self.persist_rollup_if_due(&day, false);
    }

    pub fn record_iap_purchase(&self, account_id: &str, sku: &str, revenue_usd_cents: u64) {
        let day = Self::today_utc();
        let hash = pseudonymize_account_id(account_id);
        {
            let mut st = self.state.write();
            let d = Self::ensure_day(&mut st.days, &day);
            d.active_account_hashes.insert(hash.clone());
            d.paying_account_hashes.insert(hash.clone());
            d.iap_transactions = d.iap_transactions.saturating_add(1);
            d.iap_revenue_cents = d.iap_revenue_cents.saturating_add(revenue_usd_cents);
        }
        let mut attrs = BTreeMap::new();
        attrs.insert("account_hash".to_string(), hash);
        attrs.insert("sku".to_string(), sku.to_string());
        attrs.insert("revenue_cents".to_string(), revenue_usd_cents.to_string());
        self.emit(
            ObsSeverity::Info,
            "iap",
            "monetization",
            "iap.settled",
            "ok",
            attrs,
        );
        self.persist_rollup_if_due(&day, true);
    }

    pub fn record_promo_redemption(
        &self,
        account_id: &str,
        code: &str,
        kching_granted: u64,
        astrals_granted: u64,
    ) {
        let day = Self::today_utc();
        let hash = pseudonymize_account_id(account_id);
        {
            let mut st = self.state.write();
            let d = Self::ensure_day(&mut st.days, &day);
            d.active_account_hashes.insert(hash.clone());
        }
        let mut attrs = BTreeMap::new();
        attrs.insert("account_hash".to_string(), hash);
        attrs.insert("code".to_string(), code.to_string());
        attrs.insert("kching_granted".to_string(), kching_granted.to_string());
        attrs.insert("astrals_granted".to_string(), astrals_granted.to_string());
        self.emit(
            ObsSeverity::Info,
            "iap",
            "monetization",
            "iap.promo_redeemed",
            "ok",
            attrs,
        );
        self.persist_rollup_if_due(&day, false);
    }

    pub fn list_sessions(&self, active_only: bool, limit: usize) -> Vec<GameSessionRecord> {
        let cap = limit.clamp(1, 200);
        let now_ms = Utc::now().timestamp_millis();
        let st = self.state.read();
        let mut out: Vec<GameSessionRecord> = st
            .active_sessions
            .values()
            .map(|s| {
                let mut cloned = s.clone();
                cloned.duration_ms = now_ms
                    .saturating_sub(cloned.started_at_ms)
                    .max(0)
                    .min(MAX_SESSION_REPORTED_DURATION_MS as i64)
                    as u64;
                cloned
            })
            .collect();
        if !active_only {
            for done in st.completed_sessions.iter().rev() {
                if out.len() >= cap {
                    break;
                }
                out.push(done.clone());
            }
        }
        out.truncate(cap);
        out
    }

    pub fn summary(
        &self,
        world_hub_online: usize,
        total_registered_accounts: u64,
    ) -> GameObservabilitySummary {
        let now = Utc::now();
        let today = now.format("%Y-%m-%d").to_string();
        let st = self.state.read();

        let today_rollup = st
            .days
            .get(&today)
            .cloned()
            .unwrap_or_else(|| DailyTelemetryRollup::new(&today));

        let dau = today_rollup.active_account_hashes.len() as u64;
        let new_users_today = today_rollup.new_account_hashes.len() as u64;
        let returning_users_today = today_rollup
            .active_account_hashes
            .difference(&today_rollup.new_account_hashes)
            .count() as u64;

        // Compute exact deduplicated WAU (7d) & MAU (30d)
        let mut wau_set: BTreeSet<&str> = BTreeSet::new();
        let mut mau_set: BTreeSet<&str> = BTreeSet::new();
        for offset in 0..30 {
            let key = (now - Duration::days(offset))
                .format("%Y-%m-%d")
                .to_string();
            if let Some(r) = st.days.get(&key) {
                for h in &r.active_account_hashes {
                    mau_set.insert(h.as_str());
                    if offset < 7 {
                        wau_set.insert(h.as_str());
                    }
                }
            }
        }
        let wau = wau_set.len() as u64;
        let mau = mau_set.len() as u64;
        let dau_mau_stickiness_pct = if mau > 0 {
            ((dau as f64 / mau as f64) * 1000.0).round() / 10.0
        } else {
            0.0
        };

        // Exact D1 & D7 cohort retention (% of users who registered 1d / 7d ago and are active today)
        let compute_retention = |days_ago: i64| -> Option<f64> {
            let cohort_day = (now - Duration::days(days_ago))
                .format("%Y-%m-%d")
                .to_string();
            let cohort = st.days.get(&cohort_day)?;
            if cohort.new_account_hashes.is_empty() {
                return None;
            }
            let retained = cohort
                .new_account_hashes
                .intersection(&today_rollup.active_account_hashes)
                .count() as f64;
            let pct = (retained / cohort.new_account_hashes.len() as f64) * 100.0;
            Some((pct * 10.0).round() / 10.0)
        };

        let live_ccu = (st.active_sessions.len().max(world_hub_online)) as u64;
        let peak_ccu_today = today_rollup.peak_ccu.max(live_ccu);

        let mut samples: Vec<u64> = st.duration_samples_ms.iter().copied().collect();
        let avg_ms = today_rollup
            .total_session_ms
            .checked_div(today_rollup.sessions_completed)
            .unwrap_or_else(|| {
                samples
                    .iter()
                    .sum::<u64>()
                    .checked_div(samples.len() as u64)
                    .unwrap_or(0)
            });
        let p50_ms = percentile_u64(&mut samples, 50.0);
        let p95_ms = percentile_u64(&mut samples, 95.0);
        let p99_ms = percentile_u64(&mut samples, 99.0);

        let pu = today_rollup.paying_account_hashes.len() as u64;
        let rev = today_rollup.iap_revenue_cents;
        let arpdau_cents = if dau > 0 {
            ((rev as f64 / dau as f64) * 100.0).round() / 100.0
        } else {
            0.0
        };
        let arppu_cents = if pu > 0 {
            ((rev as f64 / pu as f64) * 100.0).round() / 100.0
        } else {
            0.0
        };
        let payer_conversion_pct = if dau > 0 {
            ((pu as f64 / dau as f64) * 1000.0).round() / 10.0
        } else {
            0.0
        };

        // 14-day daily trend series (chronological)
        let mut daily_trend_14d = Vec::with_capacity(14);
        for offset in (0..14).rev() {
            let key = (now - Duration::days(offset))
                .format("%Y-%m-%d")
                .to_string();
            if let Some(r) = st.days.get(&key) {
                daily_trend_14d.push(DailyTrendPoint {
                    day_utc: key,
                    dau: r.active_account_hashes.len() as u64,
                    new_users: r.new_account_hashes.len() as u64,
                    peak_ccu: r.peak_ccu,
                    sessions_started: r.sessions_started,
                    town_chats: r.town_chats,
                    whispers: r.whispers,
                    iap_revenue_cents: r.iap_revenue_cents,
                    paying_users: r.paying_account_hashes.len() as u64,
                });
            } else {
                daily_trend_14d.push(DailyTrendPoint {
                    day_utc: key,
                    ..DailyTrendPoint::default()
                });
            }
        }

        let d1_retention_pct = compute_retention(1);
        let d7_retention_pct = compute_retention(7);
        let active_sessions = st.active_sessions.len();
        let ring_buffered = st.ring.len();
        drop(st);

        GameObservabilitySummary {
            schema: GAME_TELEMETRY_SCHEMA.to_string(),
            generated_at: now.to_rfc3339(),
            day_utc: today,
            live_ccu,
            peak_ccu_today,
            dau,
            wau,
            mau,
            dau_mau_stickiness_pct,
            new_users_today,
            returning_users_today,
            d1_retention_pct,
            d7_retention_pct,
            total_registered_accounts,
            auth_logins_today: today_rollup.logins,
            auth_failures_today: today_rollup.auth_failures,
            town_chats_today: today_rollup.town_chats,
            whispers_today: today_rollup.whispers,
            sessions: SessionDurationStats {
                active_sessions,
                completed_sessions_today: today_rollup.sessions_completed,
                sessions_started_today: today_rollup.sessions_started,
                avg_ms,
                p50_ms,
                p95_ms,
                p99_ms,
            },
            monetization: MonetizationKpis {
                iap_revenue_usd_cents_today: rev,
                iap_transactions_today: today_rollup.iap_transactions,
                paying_users_today: pu,
                arpdau_cents,
                arppu_cents,
                payer_conversion_pct,
                kching_spent_cashshop_today: today_rollup.kching_spent_cashshop,
                kching_converted_to_astrals_today: today_rollup.kching_converted_astrals,
                cashshop_purchases_today: today_rollup.cashshop_purchases,
                gacha_wishes_today: today_rollup.gacha_wishes,
            },
            world_popularity_today: today_rollup.world_joins,
            hero_popularity_today: today_rollup.hero_joins,
            daily_trend_14d,
            event_ring: ObsSummary {
                capacity: self.capacity,
                buffered: ring_buffered,
                total_emitted: self.total_emitted.load(Ordering::Relaxed),
                dropped_oldest: self.dropped_oldest.load(Ordering::Relaxed),
                info_count: self.info_count.load(Ordering::Relaxed),
                warn_count: self.warn_count.load(Ordering::Relaxed),
                error_count: self.error_count.load(Ordering::Relaxed),
                critical_count: self.critical_count.load(Ordering::Relaxed),
            },
        }
    }
}

fn prune_old_days(days: &mut BTreeMap<String, DailyTelemetryRollup>) {
    while days.len() > MAX_ROLLING_TELEMETRY_DAYS {
        if let Some(oldest) = days.keys().next().cloned() {
            days.remove(&oldest);
        } else {
            break;
        }
    }
}
