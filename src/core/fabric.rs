// [LAYER: CORE]
//! Central `HeavensGameFabric` application coordinator (mirrors GALXAI's `HeavensFabric`).
//! Composes all formal `I*` domain interfaces with game services, presence, chat, guilds,
//! sparring/RP rooms, matchmaking, and KNC/UDP real-time hubs.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, OnceLock};

use chrono::{Duration as ChronoDuration, Utc};
use serde_json::{json, Value};
use tokio::sync::broadcast;
use uuid::Uuid;

use crate::core::economic_containment::EconomicContainmentController;
use crate::core::game_observability::GameObservabilityHub;
use crate::core::lifecycle_gate::{LifecycleSnapshot, OperationalMode, RuntimeLifecycleGate};
use crate::core::matchmaking::MatchmakingCoordinator;
use crate::core::partitioned_ledger::PartitionedRealmRouter;
use crate::core::runtime_sweeper::{RuntimeSweepReport, RuntimeSweeper};
use crate::core::security_telemetry::{AbuseSignalKind, SecurityTelemetryHub};
use crate::core::session_bridge::{SessionContextBridge, SessionTerminationReport};
use crate::core::settlement::SettlementFinalityEngine;
use crate::core::udp_relay::UdpRelayCoordinator;
use crate::core::workload_isolation::WorkloadIsolationEngine;
use crate::core::world_instance::WorldInstanceHub;
use crate::domain::economics::EconomicContainmentPolicy;
use crate::domain::error::ServerError;
use crate::domain::interfaces::{
    IAssetObjectStore, ICoordinationSubstrate, ICredentialVault, IGameLedger, IIapReceiptVerifier,
    IJobQueue, IStreamHub,
};
use crate::domain::types::{
    guild_level_from_honor_exp, hero_id_to_knc_class, validate_character_nickname,
    validate_username, AccountRecord, AccountStatus, AuthSession, CharacterUnit, ChatMessageRecord,
    GuildMember, GuildMemberGrade, GuildRecord, LifecyclePhase, PlayerProfileBundle, Principal,
    RoleplayChronicleEntry, SparringRoomRecord, SparringSlotRecord, VillagePresenceEntry,
};
use crate::plumbing::sync::{SharedState, StripedLocks};

const PRESENCE_STALE_MS: i64 = 45_000;
const SESSION_TTL_HOURS: i64 = 168; // 7 days

#[derive(Clone)]
pub struct HeavensGameFabric {
    ledger: Arc<dyn IGameLedger>,
    assets: Arc<dyn IAssetObjectStore>,
    vault: Arc<dyn ICredentialVault>,
    coordination: Arc<dyn ICoordinationSubstrate>,
    stream_hub: Arc<dyn IStreamHub>,
    job_queue: Arc<dyn IJobQueue>,
    iap_verifier: Arc<dyn IIapReceiptVerifier>,
    telemetry: Arc<SecurityTelemetryHub>,
    obs: Arc<GameObservabilityHub>,
    matchmaking: Arc<MatchmakingCoordinator>,
    udp_relay: Arc<UdpRelayCoordinator>,
    world_hub: Arc<WorldInstanceHub>,
    workload: Arc<WorkloadIsolationEngine>,
    lifecycle_gate: Arc<RuntimeLifecycleGate>,
    economics: Arc<EconomicContainmentController>,
    settlement: Arc<SettlementFinalityEngine>,
    session_bridge: Arc<SessionContextBridge>,
    partitions: Arc<PartitionedRealmRouter>,
    sweeper: Arc<RuntimeSweeper>,
    locks: Arc<StripedLocks<128>>,
    lifecycle: SharedState<LifecyclePhase>,
    presence: SharedState<HashMap<String, VillagePresenceEntry>>,
    knc_chat_tx: broadcast::Sender<ChatMessageRecord>,
    admin_key: String,
    public_asset_base_url: String,
}

impl HeavensGameFabric {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        ledger: Arc<dyn IGameLedger>,
        assets: Arc<dyn IAssetObjectStore>,
        vault: Arc<dyn ICredentialVault>,
        coordination: Arc<dyn ICoordinationSubstrate>,
        stream_hub: Arc<dyn IStreamHub>,
        job_queue: Arc<dyn IJobQueue>,
        iap_verifier: Arc<dyn IIapReceiptVerifier>,
        admin_key: String,
        public_asset_base_url: String,
    ) -> Self {
        let (knc_chat_tx, _) = broadcast::channel(512);
        let economics = Arc::new(EconomicContainmentController::new());
        if let Some(persisted_policy) = ledger.load_economic_policy() {
            economics.hydrate_policy(persisted_policy);
        }
        let obs = Arc::new(GameObservabilityHub::new(Arc::clone(&ledger)));
        Self {
            ledger,
            assets,
            vault,
            coordination,
            stream_hub,
            job_queue,
            iap_verifier,
            telemetry: Arc::new(SecurityTelemetryHub::new()),
            obs,
            matchmaking: Arc::new(MatchmakingCoordinator::new()),
            udp_relay: Arc::new(UdpRelayCoordinator::new()),
            world_hub: Arc::new(WorldInstanceHub::new()),
            workload: Arc::new(WorkloadIsolationEngine::new()),
            lifecycle_gate: Arc::new(RuntimeLifecycleGate::new()),
            economics,
            settlement: Arc::new(SettlementFinalityEngine::new()),
            session_bridge: Arc::new(SessionContextBridge::new()),
            partitions: Arc::new(PartitionedRealmRouter::new(4)),
            sweeper: Arc::new(RuntimeSweeper::new()),
            locks: Arc::new(StripedLocks::new()),
            lifecycle: SharedState::new(LifecyclePhase::Active),
            presence: SharedState::default(),
            knc_chat_tx,
            admin_key,
            public_asset_base_url,
        }
    }

    pub fn ledger(&self) -> &Arc<dyn IGameLedger> {
        &self.ledger
    }
    pub fn assets(&self) -> &Arc<dyn IAssetObjectStore> {
        &self.assets
    }
    pub fn vault(&self) -> &Arc<dyn ICredentialVault> {
        &self.vault
    }
    pub fn coordination(&self) -> &Arc<dyn ICoordinationSubstrate> {
        &self.coordination
    }
    pub fn stream_hub(&self) -> &Arc<dyn IStreamHub> {
        &self.stream_hub
    }
    pub fn job_queue(&self) -> &Arc<dyn IJobQueue> {
        &self.job_queue
    }
    pub fn iap_verifier(&self) -> &Arc<dyn IIapReceiptVerifier> {
        &self.iap_verifier
    }
    pub fn workload(&self) -> &Arc<WorkloadIsolationEngine> {
        &self.workload
    }
    pub fn lifecycle_gate(&self) -> &Arc<RuntimeLifecycleGate> {
        &self.lifecycle_gate
    }
    pub fn economics(&self) -> &Arc<EconomicContainmentController> {
        &self.economics
    }
    pub fn settlement(&self) -> &Arc<SettlementFinalityEngine> {
        &self.settlement
    }
    pub fn session_bridge(&self) -> &Arc<SessionContextBridge> {
        &self.session_bridge
    }
    pub fn partitions(&self) -> &Arc<PartitionedRealmRouter> {
        &self.partitions
    }
    pub fn lock_account(&self, account_id: &str) -> std::sync::MutexGuard<'_, ()> {
        self.locks.lock_key(account_id)
    }
    /// Durable CAS update for Economic Containment policy (persists to WAL so kill-switches survive restart).
    pub fn update_economic_policy_cas(
        &self,
        expected_revision: u64,
        next: EconomicContainmentPolicy,
        actor: &str,
    ) -> Result<EconomicContainmentPolicy, ServerError> {
        let updated = self
            .economics
            .update_policy_cas(expected_revision, next, actor)?;
        self.ledger.save_economic_policy(updated.clone())?;
        Ok(updated)
    }
    /// Evicts all live cross-transport contexts for `account_id`:
    /// cancels KNC TCP & UDP WebSockets, removes Village presence, cancels matchmaking tickets,
    /// and unregisters UDP relay peer slots.
    pub fn evict_account_runtime_contexts(
        &self,
        account_id: &str,
        reason: &str,
    ) -> SessionTerminationReport {
        let owned_units: Vec<i64> = self
            .ledger
            .get_or_init_profile(account_id)
            .map(|p| p.characters.iter().map(|c| c.unit_uid).collect())
            .unwrap_or_default();
        let (terminated_knc_tunnels, terminated_udp_tunnels, terminated_unit_uids) = self
            .session_bridge
            .terminate_account_tunnels(account_id, &owned_units, reason);

        let evicted_presence_entries = {
            let mut guard = self.presence.write();
            let before = guard.len();
            guard.retain(|_, v| v.account_id != account_id);
            before.saturating_sub(guard.len())
        } + self.world_hub.evict_account(account_id);

        let mut cancelled_pvp_tickets = 0usize;
        let mut cancelled_dungeon_tickets = 0usize;
        for uid in &terminated_unit_uids {
            self.udp_relay.unregister(*uid);
            if self.matchmaking.cancel_pvp(*uid) {
                cancelled_pvp_tickets += 1;
            }
            if self.matchmaking.cancel_dungeon(*uid) {
                cancelled_dungeon_tickets += 1;
            }
        }

        SessionTerminationReport {
            account_id: account_id.to_string(),
            reason: reason.to_string(),
            terminated_knc_tunnels,
            terminated_udp_tunnels,
            terminated_unit_uids,
            evicted_presence_entries,
            cancelled_pvp_tickets,
            cancelled_dungeon_tickets,
        }
    }
    pub fn revoke_all_account_sessions(
        &self,
        account_id: &str,
        reason: &str,
    ) -> Result<(u64, SessionTerminationReport), ServerError> {
        let revoked_http = self.ledger.revoke_all_sessions_for_account(account_id)?;
        let report = self.evict_account_runtime_contexts(account_id, reason);
        Ok((revoked_http, report))
    }
    pub fn session_bridge_telemetry(&self) -> crate::core::session_bridge::SessionBridgeTelemetry {
        let versions: HashMap<String, u64> = self
            .ledger
            .list_accounts()
            .into_iter()
            .map(|a| (a.account_id, a.session_version))
            .collect();
        self.session_bridge.telemetry(&versions)
    }
    pub fn sweeper(&self) -> &Arc<RuntimeSweeper> {
        &self.sweeper
    }
    pub fn run_full_sweep(&self, force: bool) -> RuntimeSweepReport {
        self.sweeper.run_sweep(self, force)
    }
    pub fn transition_operational_mode(
        &self,
        next: OperationalMode,
        reason: &str,
    ) -> Result<LifecycleSnapshot, ServerError> {
        let snap = self
            .lifecycle_gate
            .transition_with_flush(next, reason, || {
                self.ledger.flush_durable()?;
                self.job_queue.flush()?;
                Ok(())
            })?;
        let phase = match next {
            OperationalMode::Active | OperationalMode::Recovering => LifecyclePhase::Active,
            OperationalMode::Announcing => LifecyclePhase::Announcing,
            OperationalMode::Draining => LifecyclePhase::Draining,
            OperationalMode::Maintenance => LifecyclePhase::Maintenance,
        };
        self.set_lifecycle_phase(phase);
        Ok(snap)
    }
    pub fn telemetry(&self) -> &Arc<SecurityTelemetryHub> {
        &self.telemetry
    }
    pub fn obs(&self) -> &Arc<GameObservabilityHub> {
        &self.obs
    }
    pub fn matchmaking(&self) -> &Arc<MatchmakingCoordinator> {
        &self.matchmaking
    }
    pub fn udp_relay(&self) -> &Arc<UdpRelayCoordinator> {
        &self.udp_relay
    }
    pub fn world_hub(&self) -> &Arc<WorldInstanceHub> {
        &self.world_hub
    }
    pub fn subscribe_knc_chat(&self) -> broadcast::Receiver<ChatMessageRecord> {
        self.knc_chat_tx.subscribe()
    }
    pub fn public_asset_base_url(&self) -> &str {
        &self.public_asset_base_url
    }
    pub fn lifecycle_phase(&self) -> LifecyclePhase {
        *self.lifecycle.read()
    }
    pub fn set_lifecycle_phase(&self, phase: LifecyclePhase) {
        *self.lifecycle.write() = phase;
    }

    pub fn verify_admin_key(&self, candidate: &str) -> bool {
        !self.admin_key.is_empty() && candidate == self.admin_key
    }

    // -----------------------------------------------------------------------
    // Auth & Account Containment
    // -----------------------------------------------------------------------
    pub fn register_account(
        &self,
        raw_username: &str,
        password: &str,
    ) -> Result<(AccountRecord, String), ServerError> {
        self.register_account_with_ip(raw_username, password, "127.0.0.1")
    }

    pub fn register_account_with_ip(
        &self,
        raw_username: &str,
        password: &str,
        client_ip: &str,
    ) -> Result<(AccountRecord, String), ServerError> {
        self.economics.check_registration_allowed()?;
        let _work = self.lifecycle_gate.try_enter_work()?;
        let rl_key = format!("register:{client_ip}");
        let rl = self.coordination.check_rate_limit(&rl_key, 10, 60, 1);
        if !rl.allowed {
            self.telemetry.inc_rate_limit_block();
            return Err(ServerError::RateLimited {
                retry_after_secs: rl.retry_after_secs,
                message: "Too many account creation attempts; please wait before retrying."
                    .to_string(),
            });
        }
        let username = validate_username(raw_username).map_err(ServerError::Validation)?;
        if password.len() < 4 || password.len() > 128 {
            return Err(ServerError::Validation(
                "Password must be between 4 and 128 characters.".to_string(),
            ));
        }
        let _guard = self.locks.lock_key(&username.to_ascii_lowercase());
        let hash = self.vault.hash_password(password)?;
        let account = self.ledger.create_account(&username, &hash)?;
        let token = self.issue_session(&account)?;
        self.obs.record_registration(&account.account_id);
        let ev = self.telemetry.record(
            "auth.register",
            "info",
            &account.username,
            &format!("account registered uid={} ip={client_ip}", account.user_uid),
        );
        let _ = self.ledger.record_audit(ev);
        let _ = self.ledger.enqueue_outbox(
            "account.registered",
            json!({ "account_id": account.account_id, "user_uid": account.user_uid }),
        );
        Ok((account, token))
    }

    pub fn login_account(
        &self,
        raw_username: &str,
        password: &str,
        client_ip: &str,
    ) -> Result<(AccountRecord, String), ServerError> {
        let rl_key = format!(
            "login:{client_ip}:{}",
            raw_username.trim().to_ascii_lowercase()
        );
        let rl = self.coordination.check_rate_limit(&rl_key, 20, 60, 2);
        if !rl.allowed {
            self.telemetry.inc_rate_limit_block();
            return Err(ServerError::RateLimited {
                retry_after_secs: rl.retry_after_secs,
                message: "Too many login attempts; please wait before retrying.".to_string(),
            });
        }

        let Some(account) = self.ledger.find_account_by_username(raw_username) else {
            // Constant-time anti-enumeration defense: execute a dummy Argon2id verify so
            // nonexistent usernames do not return dramatically faster than wrong passwords.
            static DUMMY_HASH: OnceLock<String> = OnceLock::new();
            let dummy = DUMMY_HASH.get_or_init(|| {
                self.vault
                    .hash_password("heav3ns_constant_time_dummy_secret_v1")
                    .unwrap_or_default()
            });
            if !dummy.is_empty() {
                let _ = self.vault.verify_password(password, dummy);
            }
            self.telemetry.inc_auth_failure();
            self.obs.record_login(None, false);
            return Err(ServerError::Unauthorized(
                "Invalid username or password.".to_string(),
            ));
        };
        if account.status != AccountStatus::Active {
            self.telemetry.inc_auth_failure();
            let code_tag = match account.status {
                AccountStatus::Banned => "account_suspended",
                AccountStatus::Frozen => "account_restricted",
                AccountStatus::Active => "active",
            };
            return Err(ServerError::Forbidden(format!(
                "{code_tag}: Account is temporarily unavailable ({}).",
                account
                    .containment_reason
                    .as_deref()
                    .unwrap_or("contact support")
            )));
        }
        if !self.vault.verify_password(password, &account.password_hash) {
            self.telemetry.inc_auth_failure();
            self.obs.record_login(Some(&account.account_id), false);
            self.telemetry.record_abuse_signal(
                client_ip,
                Some(&account.account_id),
                AbuseSignalKind::LoginFailure,
            );
            let ev = self.telemetry.record(
                "auth.login_failed",
                "warn",
                &account.username,
                &format!("bad password from ip={client_ip}"),
            );
            let _ = self.ledger.record_audit(ev);
            return Err(ServerError::Unauthorized(
                "Invalid username or password.".to_string(),
            ));
        }

        self.telemetry.inc_auth_success();
        self.telemetry.note_clean_auth(client_ip);
        self.obs.record_login(Some(&account.account_id), true);
        let token = self.issue_session(&account)?;
        Ok((account, token))
    }

    pub fn authenticate_knc_credentials(
        &self,
        username: &str,
        password: &str,
    ) -> Result<AccountRecord, ServerError> {
        if let Some(acc) = self.ledger.find_account_by_username(username) {
            if acc.status != AccountStatus::Active {
                return Err(ServerError::Forbidden("account contained".to_string()));
            }
            if self.vault.verify_password(password, &acc.password_hash) {
                self.telemetry.inc_auth_success();
                return Ok(acc);
            }
            self.telemetry.inc_auth_failure();
            return Err(ServerError::Unauthorized("invalid credentials".to_string()));
        }
        // Auto-provision if a valid KNC client connects in dev/seamless onboarding mode
        let (acc, _tok) = self.register_account(username, password)?;
        Ok(acc)
    }

    fn issue_session(&self, account: &AccountRecord) -> Result<String, ServerError> {
        let (raw_token, token_hash) = self.vault.mint_session_token();
        let now = Utc::now();
        let session = AuthSession {
            session_id: format!("ses_{}", Uuid::new_v4().simple()),
            token_hash,
            account_id: account.account_id.clone(),
            user_uid: account.user_uid,
            username: account.username.clone(),
            platform_role: account.platform_role,
            session_version: account.session_version,
            created_at: now.to_rfc3339(),
            expires_at: (now + ChronoDuration::hours(SESSION_TTL_HOURS)).to_rfc3339(),
            revoked: false,
        };
        self.ledger.put_session(session)?;
        Ok(raw_token)
    }

    pub fn authenticate_bearer(&self, raw_token: &str) -> Result<Principal, ServerError> {
        let token_hash = self.vault.hash_token(raw_token);
        let session = self
            .ledger
            .find_session_by_token_hash(&token_hash)
            .ok_or_else(|| {
                ServerError::Unauthorized("Invalid or expired session token.".to_string())
            })?;
        if session.revoked {
            return Err(ServerError::Unauthorized(
                "Session has been revoked.".to_string(),
            ));
        }
        if let Ok(exp) = chrono::DateTime::parse_from_rfc3339(&session.expires_at) {
            if exp < Utc::now() {
                return Err(ServerError::Unauthorized("Session expired.".to_string()));
            }
        }
        let account = self
            .ledger
            .find_account_by_id(&session.account_id)
            .ok_or_else(|| ServerError::Unauthorized("Account no longer exists.".to_string()))?;
        if account.status != AccountStatus::Active {
            return Err(ServerError::Forbidden(
                "Account is suspended or frozen.".to_string(),
            ));
        }
        if account.session_version != session.session_version {
            return Err(ServerError::Unauthorized(
                "Session invalidated by security revocation.".to_string(),
            ));
        }
        Ok(Principal {
            account_id: account.account_id,
            user_uid: account.user_uid,
            username: account.username,
            platform_role: account.platform_role,
            session_version: account.session_version,
        })
    }

    pub fn logout_bearer(&self, raw_token: &str) -> Result<(), ServerError> {
        let token_hash = self.vault.hash_token(raw_token);
        self.ledger.revoke_session(&token_hash)
    }

    pub fn contain_account(
        &self,
        account_id: &str,
        status: AccountStatus,
        reason: Option<String>,
        actor: &str,
    ) -> Result<(AccountRecord, Option<SessionTerminationReport>), ServerError> {
        let bump = status != AccountStatus::Active;
        let updated =
            self.ledger
                .set_account_containment(account_id, status, reason.clone(), bump)?;
        let termination = if bump {
            Some(self.evict_account_runtime_contexts(
                account_id,
                reason.as_deref().unwrap_or("account_contained"),
            ))
        } else {
            None
        };
        let ev = self.telemetry.record(
            "admin.account_containment",
            "high",
            actor,
            &format!(
                "set account={} status={:?} reason={}",
                account_id,
                status,
                reason.as_deref().unwrap_or("none")
            ),
        );
        let _ = self.ledger.record_audit(ev);
        Ok((updated, termination))
    }

    /// Apple Guideline 5.1.1(v) & Google Play compliant self-service Account Deletion:
    /// requires exact username confirmation, immediately revokes all HTTP/WS/KNC/UDP/Town sessions,
    /// tombstones the account (`Banned` / `user_requested_account_deletion`), and enqueues durable purge outbox.
    pub fn delete_account_self(
        &self,
        principal: &Principal,
        confirm_username: &str,
        reason: Option<&str>,
    ) -> Result<(AccountRecord, SessionTerminationReport), ServerError> {
        let _work = self.lifecycle_gate.try_enter_work()?;
        if !confirm_username
            .trim()
            .eq_ignore_ascii_case(&principal.username)
        {
            return Err(ServerError::Validation(
                "Confirmation username does not match your signed-in account.".to_string(),
            ));
        }
        let deletion_reason = reason
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| format!("user_requested_account_deletion: {s}"))
            .unwrap_or_else(|| "user_requested_account_deletion".to_string());
        let updated = self.ledger.set_account_containment(
            &principal.account_id,
            AccountStatus::Banned,
            Some(deletion_reason.clone()),
            true,
        )?;
        let _ = self
            .ledger
            .revoke_all_sessions_for_account(&principal.account_id);
        let termination =
            self.evict_account_runtime_contexts(&principal.account_id, "account_deleted_by_user");
        let ev = self.telemetry.record(
            "auth.account_deleted",
            "warn",
            &principal.username,
            &format!(
                "account_id={} reason={deletion_reason}",
                principal.account_id
            ),
        );
        let _ = self.ledger.record_audit(ev);
        let _ = self.ledger.enqueue_outbox(
            "account.deleted",
            json!({
                "account_id": principal.account_id,
                "username": principal.username,
                "reason": deletion_reason,
                "deleted_at": Utc::now().to_rfc3339(),
            }),
        );
        Ok((updated, termination))
    }

    // -----------------------------------------------------------------------
    // Player Profile, Roster, Inventory, CashShop, Economy, Companions, Skills, Poses
    // -----------------------------------------------------------------------
    pub fn get_profile(&self, principal: &Principal) -> Result<PlayerProfileBundle, ServerError> {
        self.ledger.get_or_init_profile(&principal.account_id)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn patch_profile_state(
        &self,
        principal: &Principal,
        expected_revision: Option<u64>,
        selected_unit_uid: Option<i64>,
        selected_client_uid: Option<String>,
        kching_balance: Option<i64>,
        inventory_json: Option<Value>,
        cashshop_json: Option<Value>,
        economy_json: Option<Value>,
        companions_json: Option<Value>,
        skills_json: Option<Value>,
        poses_json: Option<Value>,
        worlds_favorites: Option<Vec<String>>,
    ) -> Result<PlayerProfileBundle, ServerError> {
        let _guard = self.locks.lock_key(&principal.account_id);
        let mut profile = self.ledger.get_or_init_profile(&principal.account_id)?;
        if let Some(expected) = expected_revision {
            if profile.revision != expected {
                return Err(ServerError::Conflict(format!(
                    "profile revision conflict (expected {}, current {})",
                    expected, profile.revision
                )));
            }
        }
        if let Some(uid) = selected_unit_uid {
            profile.selected_unit_uid = Some(uid);
        }
        if let Some(cuid) = selected_client_uid {
            profile.selected_client_uid = Some(cuid);
        }
        // Authoritative financial invariant: client profile patches can NEVER overwrite
        // `kching_balance` directly (K-Ching mutates exclusively via server-authoritative
        // settlement engines: Cash Shop, IAP verify, KC->Astrals conversion, Promo, or Refund).
        let _ignored_client_kching = kching_balance;
        if let Some(v) = inventory_json {
            profile.inventory_json = v;
        }
        if let Some(v) = cashshop_json {
            // Merge ONLY client-owned preference keys (e.g. wishlist, UI filters) while
            // strictly preserving server-authoritative financial & order fields (`walletKc`,
            // `paid_kching`, `bonus_kching`, `blessing_expires_at_ms`, `first_bonus_claimed_skus`,
            // `redeemed_promo_codes`, `promo_history`, `locker`, `owned_product_nos`).
            if !profile.cashshop_json.is_object() {
                profile.cashshop_json = json!({});
            }
            if let (Some(dst), Some(src)) = (profile.cashshop_json.as_object_mut(), v.as_object()) {
                for allowed_key in ["wishlist", "lastHeroFilter", "preferredStyleMode"] {
                    if let Some(val) = src.get(allowed_key) {
                        dst.insert(allowed_key.to_string(), val.clone());
                    }
                }
                dst.insert("walletKc".to_string(), json!(profile.kching_balance));
            }
        }
        if let Some(v) = economy_json {
            // Safely merge economy_json while preserving server-side wallet/pity keys
            // so partial client patches can never strip `wallet` or break `POST /v1/economy/wish`.
            if !profile.economy_json.is_object() {
                profile.economy_json = json!({ "wallet": { "astrals": 0 } });
            }
            if let (Some(dst), Some(src)) = (profile.economy_json.as_object_mut(), v.as_object()) {
                for (k, val) in src {
                    if k == "wallet" {
                        if let Some(src_wallet) = val.as_object() {
                            let dst_wallet =
                                dst.entry("wallet".to_string()).or_insert_with(|| json!({}));
                            if !dst_wallet.is_object() {
                                *dst_wallet = json!({});
                            }
                            if let Some(dw) = dst_wallet.as_object_mut() {
                                for (wk, wv) in src_wallet {
                                    if matches!(
                                        wk.as_str(),
                                        "astrals"
                                            | "limitedVouchers"
                                            | "standardTickets"
                                            | "radiantStardust"
                                            | "lumenShards"
                                            | "blessingDaysRemaining"
                                    ) {
                                        if let Some(n) = wv.as_i64() {
                                            dw.insert(wk.clone(), json!(n.max(0)));
                                        }
                                    } else if wk == "blessingClaimedTodayKey" {
                                        dw.insert(wk.clone(), wv.clone());
                                    }
                                }
                            }
                        }
                    } else {
                        dst.insert(k.clone(), val.clone());
                    }
                }
            }
        }
        if let Some(v) = companions_json {
            profile.companions_json = v;
        }
        if let Some(v) = skills_json {
            profile.skills_json = v;
        }
        if let Some(v) = poses_json {
            profile.poses_json = v;
        }
        if let Some(favs) = worlds_favorites {
            profile.worlds_favorites = favs.into_iter().take(64).collect();
        }
        self.ledger.save_profile_cas(profile, expected_revision)
    }

    pub fn create_roster_character(
        &self,
        principal: &Principal,
        nickname: &str,
        hero_id: &str,
        second_class_id: &str,
        client_uid: Option<String>,
    ) -> Result<CharacterUnit, ServerError> {
        let valid_nick = validate_character_nickname(nickname).map_err(ServerError::Validation)?;
        let unit_class = hero_id_to_knc_class(hero_id);
        let _guard = self.locks.lock_key(&principal.account_id);
        self.ledger.create_character(
            &principal.account_id,
            &valid_nick,
            hero_id,
            second_class_id,
            unit_class,
            client_uid,
        )
    }

    // -----------------------------------------------------------------------
    // Guilds
    // -----------------------------------------------------------------------
    #[allow(clippy::too_many_arguments)]
    pub fn create_guild(
        &self,
        principal: &Principal,
        name: &str,
        emblem: &str,
        tagline: &str,
        nickname: &str,
        hero_id: &str,
        second_class_id: &str,
    ) -> Result<GuildRecord, ServerError> {
        let trimmed = name.trim();
        if trimmed.len() < 2 || trimmed.len() > 20 {
            return Err(ServerError::Validation(
                "Guild name must be between 2 and 20 characters.".to_string(),
            ));
        }
        if self
            .ledger
            .find_guild_for_account(&principal.account_id)
            .is_some()
        {
            return Err(ServerError::Conflict(
                "Leave your current guild before founding a new one.".to_string(),
            ));
        }
        let now = Utc::now().to_rfc3339();
        let guild = GuildRecord {
            guild_id: format!("gld_{}", Uuid::new_v4().simple()),
            name: trimmed.to_string(),
            emblem: if emblem.trim().is_empty() {
                "👑".to_string()
            } else {
                emblem.trim().to_string()
            },
            tagline: tagline.trim().chars().take(120).collect(),
            notice: format!("Welcome to {trimmed}!"),
            level: 1,
            honor_exp: 0,
            max_members: 50,
            skills: BTreeMap::new(),
            members: vec![GuildMember {
                account_id: principal.account_id.clone(),
                user_uid: principal.user_uid,
                nickname: nickname.to_string(),
                hero_id: hero_id.to_string(),
                second_class_id: second_class_id.to_string(),
                grade: GuildMemberGrade::Master,
                honor_contributed: 0,
                online: true,
                joined_at: now.clone(),
            }],
            created_at: now.clone(),
            updated_at: now,
        };
        let saved = self.ledger.upsert_guild(guild)?;
        self.stream_hub.publish(
            "social:guilds",
            "guild.created",
            json!({ "guild_id": saved.guild_id, "name": saved.name }),
        );
        Ok(saved)
    }

    pub fn join_guild(
        &self,
        principal: &Principal,
        guild_id: &str,
        nickname: &str,
        hero_id: &str,
        second_class_id: &str,
    ) -> Result<GuildRecord, ServerError> {
        let _guard = self.locks.lock_key(guild_id);
        let mut guild = self
            .ledger
            .get_guild(guild_id)
            .ok_or_else(|| ServerError::NotFound("Guild not found.".to_string()))?;
        if guild
            .members
            .iter()
            .any(|m| m.account_id == principal.account_id)
        {
            return Ok(guild);
        }
        if guild.members.len() >= guild.max_members {
            return Err(ServerError::Conflict("Guild is full.".to_string()));
        }
        guild.members.push(GuildMember {
            account_id: principal.account_id.clone(),
            user_uid: principal.user_uid,
            nickname: nickname.to_string(),
            hero_id: hero_id.to_string(),
            second_class_id: second_class_id.to_string(),
            grade: GuildMemberGrade::NewUser,
            honor_contributed: 0,
            online: true,
            joined_at: Utc::now().to_rfc3339(),
        });
        guild.honor_exp += 25;
        guild.level = guild_level_from_honor_exp(guild.honor_exp);
        let saved = self.ledger.upsert_guild(guild)?;
        self.stream_hub.publish(
            &format!("guild:{}", saved.guild_id),
            "guild.member_joined",
            json!({ "guild_id": saved.guild_id, "nickname": nickname }),
        );
        Ok(saved)
    }

    pub fn leave_guild(&self, principal: &Principal, guild_id: &str) -> Result<bool, ServerError> {
        let _guard = self.locks.lock_key(guild_id);
        let Some(mut guild) = self.ledger.get_guild(guild_id) else {
            return Ok(false);
        };
        guild
            .members
            .retain(|m| m.account_id != principal.account_id);
        if guild.members.is_empty() && guild.guild_id != "gld_velder_vanguard" {
            self.ledger.delete_guild(guild_id)
        } else {
            let _ = self.ledger.upsert_guild(guild)?;
            Ok(true)
        }
    }

    // -----------------------------------------------------------------------
    // Sparring & Roleplay Rooms
    // -----------------------------------------------------------------------
    #[allow(clippy::too_many_arguments)]
    pub fn create_sparring_room(
        &self,
        principal: &Principal,
        host_nickname: &str,
        host_hero_id: &str,
        channel_id: &str,
        mode: &str,
        theme: &str,
        mood: &str,
        title: &str,
        scenario: &str,
        stage_slug: &str,
        max_players: usize,
    ) -> Result<SparringRoomRecord, ServerError> {
        let now = Utc::now().to_rfc3339();
        let cap = max_players.clamp(2, 8);
        let is_rp_room = mode.eq_ignore_ascii_case("roleplay_room");
        let effective_cap = if is_rp_room { cap.min(4) } else { cap };
        let room_id = format!("spr_{}", Uuid::new_v4().simple());
        let room_code = format!("HV-{}", room_id[4..10].to_ascii_uppercase());
        let slot_total = if is_rp_room { 4 } else { 8 };
        let mut slots = Vec::with_capacity(slot_total);
        for idx in 0..slot_total {
            let team = if is_rp_room {
                if idx < 2 {
                    "red"
                } else {
                    "blue"
                }
            } else if idx < 4 {
                "red"
            } else {
                "blue"
            }
            .to_string();
            let is_host = idx == 0;
            slots.push(SparringSlotRecord {
                slot_index: idx,
                team,
                open: idx < effective_cap,
                occupant_account_id: if is_host {
                    Some(principal.account_id.clone())
                } else {
                    None
                },
                occupant_nickname: if is_host {
                    Some(host_nickname.to_string())
                } else {
                    None
                },
                occupant_hero_id: if is_host {
                    Some(host_hero_id.to_string())
                } else {
                    None
                },
                ready: is_host,
                is_host,
                is_ai_harness: false,
                model_id: None,
            });
        }
        let room = SparringRoomRecord {
            room_id: room_id.clone(),
            room_code,
            channel_id: channel_id.to_string(),
            mode: mode.to_string(),
            theme: theme.to_string(),
            mood: mood.to_string(),
            title: title.trim().chars().take(80).collect(),
            scenario: scenario.trim().chars().take(280).collect(),
            stage_slug: stage_slug.to_string(),
            host_account_id: principal.account_id.clone(),
            host_nickname: host_nickname.to_string(),
            max_players: effective_cap,
            intrude_allowed: !is_rp_room,
            observers_allowed: true,
            slots,
            chronicles: Vec::new(),
            created_at: now.clone(),
            updated_at: now,
        };
        let saved = self.ledger.upsert_sparring_room(room)?;
        self.stream_hub.publish(
            "social:sparring",
            "sparring.room_created",
            json!({ "room_id": saved.room_id, "title": saved.title, "channel_id": saved.channel_id }),
        );
        Ok(saved)
    }

    pub fn tag_sparring_host_slot(
        &self,
        room_id: &str,
        is_ai_harness: bool,
        model_id: Option<String>,
    ) -> Result<SparringRoomRecord, ServerError> {
        let _guard = self.locks.lock_key(room_id);
        let mut room = self
            .ledger
            .get_sparring_room(room_id)
            .ok_or_else(|| ServerError::NotFound("Sparring room not found.".to_string()))?;
        if let Some(host_slot) = room.slots.first_mut() {
            host_slot.is_ai_harness = is_ai_harness;
            host_slot.model_id = model_id;
        }
        self.ledger.upsert_sparring_room(room)
    }

    pub fn join_sparring_room(
        &self,
        principal: &Principal,
        room_id: &str,
        nickname: &str,
        hero_id: &str,
    ) -> Result<SparringRoomRecord, ServerError> {
        self.join_sparring_room_with_options(
            principal, room_id, nickname, hero_id, None, false, false, None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn join_sparring_room_with_options(
        &self,
        principal: &Principal,
        room_id: &str,
        nickname: &str,
        hero_id: &str,
        preferred_slot: Option<usize>,
        rp_room_only: bool,
        is_ai_harness: bool,
        model_id: Option<String>,
    ) -> Result<SparringRoomRecord, ServerError> {
        let _guard = self.locks.lock_key(room_id);
        let mut room = self
            .ledger
            .get_sparring_room(room_id)
            .ok_or_else(|| ServerError::NotFound("Sparring room not found.".to_string()))?;
        if (rp_room_only || is_ai_harness) && !room.mode.eq_ignore_ascii_case("roleplay_room") {
            return Err(ServerError::Forbidden(format!(
                "RP_ROOM_ONLY_POLICY: AI harness accounts may only occupy `roleplay_room` slots (room '{}' is mode='{}').",
                room.room_id, room.mode
            )));
        }
        if room
            .slots
            .iter()
            .any(|s| s.occupant_account_id.as_deref() == Some(&principal.account_id))
        {
            return Ok(room);
        }
        let max_allowed_slot = if rp_room_only || is_ai_harness { 4 } else { 8 };
        let slot = if let Some(pref) = preferred_slot {
            if pref >= max_allowed_slot {
                return Err(ServerError::Forbidden(format!(
                    "RP_ROOM_SLOT_OUT_OF_RANGE: requested slot {pref} exceeds RP room slot cap ({max_allowed_slot})."
                )));
            }
            room.slots
                .iter_mut()
                .find(|s| s.slot_index == pref && s.open && s.occupant_account_id.is_none())
                .ok_or_else(|| {
                    ServerError::Conflict(format!("Requested RP room slot {pref} is unavailable."))
                })?
        } else {
            room.slots
                .iter_mut()
                .find(|s| {
                    s.slot_index < max_allowed_slot && s.open && s.occupant_account_id.is_none()
                })
                .ok_or_else(|| ServerError::Conflict("RP room has no open slots.".to_string()))?
        };
        slot.occupant_account_id = Some(principal.account_id.clone());
        slot.occupant_nickname = Some(nickname.to_string());
        slot.occupant_hero_id = Some(hero_id.to_string());
        slot.ready = is_ai_harness;
        slot.is_ai_harness = is_ai_harness;
        slot.model_id = model_id;
        let occupied_slot = slot.slot_index;
        let saved = self.ledger.upsert_sparring_room(room)?;
        self.stream_hub.publish(
            &format!("sparring:{}", saved.room_id),
            "sparring.member_joined",
            json!({
                "room_id": saved.room_id,
                "nickname": nickname,
                "slot_index": occupied_slot,
                "is_ai_harness": is_ai_harness
            }),
        );
        Ok(saved)
    }

    pub fn leave_sparring_room(
        &self,
        principal: &Principal,
        room_id: &str,
    ) -> Result<SparringRoomRecord, ServerError> {
        let _guard = self.locks.lock_key(room_id);
        let mut room = self
            .ledger
            .get_sparring_room(room_id)
            .ok_or_else(|| ServerError::NotFound("Sparring room not found.".to_string()))?;
        let mut vacated_slot = None;
        for slot in &mut room.slots {
            if slot.occupant_account_id.as_deref() == Some(&principal.account_id) {
                vacated_slot = Some(slot.slot_index);
                slot.occupant_account_id = None;
                slot.occupant_nickname = None;
                slot.occupant_hero_id = None;
                slot.ready = false;
                slot.is_ai_harness = false;
                slot.model_id = None;
            }
        }
        let saved = self.ledger.upsert_sparring_room(room)?;
        if let Some(slot_idx) = vacated_slot {
            self.stream_hub.publish(
                &format!("sparring:{}", saved.room_id),
                "sparring.member_left",
                json!({ "room_id": saved.room_id, "slot_index": slot_idx }),
            );
        }
        Ok(saved)
    }

    pub fn append_sparring_chronicle(
        &self,
        room_id: &str,
        sender: &str,
        kind: &str,
        text: &str,
    ) -> Result<RoleplayChronicleEntry, ServerError> {
        let _guard = self.locks.lock_key(room_id);
        let mut room = self
            .ledger
            .get_sparring_room(room_id)
            .ok_or_else(|| ServerError::NotFound("Sparring room not found.".to_string()))?;
        let entry = RoleplayChronicleEntry {
            id: format!("chr_{}", Uuid::new_v4().simple()),
            sender: sender.to_string(),
            kind: kind.to_string(),
            text: text.chars().take(500).collect(),
            created_at: Utc::now().to_rfc3339(),
        };
        room.chronicles.push(entry.clone());
        if room.chronicles.len() > 200 {
            let overflow = room.chronicles.len() - 200;
            room.chronicles.drain(..overflow);
        }
        let _ = self.ledger.upsert_sparring_room(room)?;
        self.stream_hub.publish(
            &format!("sparring:{room_id}"),
            "sparring.chronicle",
            serde_json::to_value(&entry).unwrap_or_else(|_| json!({})),
        );
        Ok(entry)
    }

    // -----------------------------------------------------------------------
    // Presence & Live Chat
    // -----------------------------------------------------------------------
    pub fn upsert_presence(&self, entry: VillagePresenceEntry) {
        let world_topic = format!("world:{}", entry.world_slug);
        let key = format!("{}:{}", entry.account_id, entry.unit_uid);
        self.presence.write().insert(key, entry.clone());
        self.stream_hub.publish(
            &world_topic,
            "presence.update",
            serde_json::to_value(&entry).unwrap_or_else(|_| json!({})),
        );
    }

    pub fn list_presence(&self, world_slug: Option<&str>) -> Vec<VillagePresenceEntry> {
        let now_ms = Utc::now().timestamp_millis();
        self.presence
            .read()
            .values()
            .filter(|e| {
                now_ms - e.last_seen_ms <= PRESENCE_STALE_MS
                    && world_slug.map(|w| e.world_slug == w).unwrap_or(true)
            })
            .cloned()
            .collect()
    }

    pub fn record_and_publish_chat(
        &self,
        channel: &str,
        world_slug: &str,
        sender_uid: i64,
        sender_nick: &str,
        message: &str,
    ) -> ChatMessageRecord {
        self.record_and_publish_chat_with_meta(
            channel,
            "elrios-main",
            world_slug,
            None,
            sender_uid,
            sender_nick,
            message,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_and_publish_chat_with_meta(
        &self,
        channel: &str,
        realm_id: &str,
        world_slug: &str,
        sender_account_id: Option<String>,
        sender_uid: i64,
        sender_nick: &str,
        message: &str,
    ) -> ChatMessageRecord {
        let rec = ChatMessageRecord {
            id: format!("msg_{}", Uuid::new_v4().simple()),
            channel: channel.to_string(),
            realm_id: realm_id.to_string(),
            world_slug: world_slug.to_string(),
            sender_account_id,
            sender_uid,
            sender_nick: sender_nick.to_string(),
            recipient_account_id: None,
            recipient_nick: None,
            message: message.chars().take(400).collect(),
            created_at: Utc::now().to_rfc3339(),
        };
        // Durable backend persistence (CRC32 WAL + R2 snapshot + D1 chat_logs); NEVER replayed to users on relog!
        let _ = self.ledger.record_chat_message(rec.clone());
        self.obs
            .record_chat_activity(None, rec.sender_account_id.as_deref(), false);
        let _ = self.knc_chat_tx.send(rec.clone());
        self.stream_hub.publish(
            &format!("world:{world_slug}"),
            "chat.message",
            serde_json::to_value(&rec).unwrap_or_else(|_| json!({})),
        );
        self.stream_hub.publish(
            "global:chat",
            "chat.message",
            serde_json::to_value(&rec).unwrap_or_else(|_| json!({})),
        );
        rec
    }

    /// Persists a private whisper strictly to backend durable storage (NEVER published to global/world SSE streams).
    #[allow(clippy::too_many_arguments)]
    pub fn record_whisper_log(
        &self,
        realm_id: &str,
        world_slug: &str,
        sender_account_id: Option<String>,
        sender_uid: i64,
        sender_nick: &str,
        recipient_account_id: Option<String>,
        recipient_nick: &str,
        message: &str,
    ) -> ChatMessageRecord {
        let rec = ChatMessageRecord {
            id: format!("msg_{}", Uuid::new_v4().simple()),
            channel: "whisper".to_string(),
            realm_id: realm_id.to_string(),
            world_slug: world_slug.to_string(),
            sender_account_id,
            sender_uid,
            sender_nick: sender_nick.to_string(),
            recipient_account_id,
            recipient_nick: Some(recipient_nick.to_string()),
            message: message.chars().take(400).collect(),
            created_at: Utc::now().to_rfc3339(),
        };
        let _ = self.ledger.record_chat_message(rec.clone());
        self.obs
            .record_chat_activity(None, rec.sender_account_id.as_deref(), true);
        rec
    }

    /// Periodic background reconciler (sweeps stale presence, stale matchmaking tickets, and flushes outbox).
    pub fn run_reconciliation_tick(&self) -> (usize, usize, usize, usize) {
        let now_ms = Utc::now().timestamp_millis();
        let stale_presence = {
            let mut guard = self.presence.write();
            let before = guard.len();
            guard.retain(|_, v| now_ms - v.last_seen_ms <= PRESENCE_STALE_MS);
            before.saturating_sub(guard.len())
        };
        let (stale_pvp, stale_dg) = self.matchmaking.sweep_stale_tickets();
        let pending = self.ledger.pending_outbox(50);
        let mut dispatched = 0usize;
        for ev in pending {
            let queue_name = if ev.topic.starts_with("admin.") || ev.topic.starts_with("security.")
            {
                "control"
            } else {
                "outbox_events"
            };
            let priority = if queue_name == "control" {
                crate::domain::queue::JobPriority::Control
            } else {
                crate::domain::queue::JobPriority::Normal
            };
            let opts = crate::domain::queue::QueueJobOptions {
                queue_name: queue_name.to_string(),
                priority,
                idempotency_key: Some(format!("outbox:{}", ev.event_id)),
                ..crate::domain::queue::QueueJobOptions::default()
            };
            let _ = self.job_queue.enqueue(
                json!({
                    "event_id": ev.event_id,
                    "topic": ev.topic,
                    "payload": ev.payload,
                }),
                opts,
            );
            self.stream_hub
                .publish(&format!("outbox:{}", ev.topic), &ev.topic, ev.payload);
            if self.ledger.mark_outbox_dispatched(&ev.event_id).is_ok() {
                dispatched += 1;
            }
        }
        let _ = self.drain_job_queue_batch(32);
        (stale_presence, stale_pvp, stale_dg, dispatched)
    }

    /// Drains ready jobs from `BroccoliJobQueue` using fair multi-lane claiming and fenced lease completion.
    pub fn drain_job_queue_batch(&self, max_jobs: usize) -> usize {
        let mut completed = 0usize;
        for _ in 0..max_jobs {
            let Ok(Some(claimed)) = self.job_queue.claim_fair() else {
                break;
            };
            if self
                .job_queue
                .complete(&claimed.job.job_id, &claimed.lease_token)
                .unwrap_or(false)
            {
                completed += 1;
            }
        }
        completed
    }
}
