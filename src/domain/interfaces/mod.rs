// [LAYER: DOMAIN]
//! Contractual Sovereignty: Formal `I*` trait boundaries separating `CORE` from `INFRASTRUCTURE`.
//! Mirrors GALXAI's `src/domain/interfaces/` discipline (`ID1Ledger`, `IR2ObjectStore`, `ICredentialVault`,
//! `IRateLimitCoordinator`, `IJobQueue`, and Cloudflare StreamHub / Coordination bridges).

use std::future::Future;
use std::pin::Pin;

use serde_json::Value;

use crate::domain::economics::EconomicContainmentPolicy;
use crate::domain::error::ServerError;
use crate::domain::iap::{IapWebhookEvent, PromoCodeRecord, VerifiedStoreReceipt};
use crate::domain::observability::{DailyTelemetryRollup, TelemetrySinkEvent};
use crate::domain::partition_lanes::{
    AssetCompressionStats, D1MirrorTelemetry, DrSnapshotVerification, MatchEventSegment,
    MatchResultManifest,
};
use crate::domain::queue::{
    ClaimedJob, JobRecord, QueueIntegrityReport, QueueJobOptions, QueueOverview,
};
use crate::domain::settlement::DurableTxOutcome;
use crate::domain::types::{
    AccountRecord, AccountStatus, AssetBucketClass, AuthSession, CasStateResult, CharacterUnit,
    ChatMessageRecord, GuildRecord, OutboxEvent, PlayerProfileBundle, RateLimitDecision,
    SecurityAuditEvent, SparringRoomRecord, StreamEventEnvelope,
};
use crate::plumbing::io_loop_guard::IoCycleGuard;
use crate::plumbing::sharded_lru::ShardedLruStats;
use crate::plumbing::storage_telemetry::{LatencyPercentiles, StoragePressureLevel};

pub trait ICredentialVault: Send + Sync {
    fn hash_password(&self, password: &str) -> Result<String, ServerError>;
    fn verify_password(&self, password: &str, encoded_hash: &str) -> bool;
    fn mint_session_token(&self) -> (String, String);
    fn hash_token(&self, raw_token: &str) -> String;
    fn seal_secret(&self, scope: &str, plaintext: &[u8]) -> Result<Vec<u8>, ServerError>;
    fn open_secret(&self, scope: &str, sealed: &[u8]) -> Result<Vec<u8>, ServerError>;
    fn verify_internal_secret(&self, candidate: &str) -> bool;
}

pub trait IGameLedger: Send + Sync {
    fn backend_label(&self) -> &'static str;
    fn is_healthy(&self) -> bool;
    fn flush_durable(&self) -> Result<(), ServerError>;
    fn wal_telemetry(&self) -> (LatencyPercentiles, StoragePressureLevel, u64, u64);
    fn wal_generation(&self) -> u64;
    fn d1_mirror_telemetry(&self) -> D1MirrorTelemetry;
    fn replay_unresolved_d1_mirrors(&self) -> Result<usize, ServerError>;
    fn verify_dr_snapshot_roundtrip(&self) -> Result<DrSnapshotVerification, ServerError>;

    fn find_tx_outcome(&self, tx_id: &str) -> Option<DurableTxOutcome>;
    fn list_tx_outcomes(&self, limit: usize) -> Vec<DurableTxOutcome>;
    fn commit_profile_with_tx_outcome(
        &self,
        profile: PlayerProfileBundle,
        outcome: DurableTxOutcome,
    ) -> Result<(PlayerProfileBundle, DurableTxOutcome), ServerError>;

    fn find_promo_code(&self, code: &str) -> Option<PromoCodeRecord>;
    fn list_promo_codes(&self) -> Vec<PromoCodeRecord>;
    fn upsert_promo_code(&self, promo: PromoCodeRecord) -> Result<PromoCodeRecord, ServerError>;
    fn commit_promo_redemption(
        &self,
        profile: PlayerProfileBundle,
        promo: PromoCodeRecord,
        outcome: DurableTxOutcome,
    ) -> Result<(PlayerProfileBundle, PromoCodeRecord, DurableTxOutcome), ServerError>;

    fn load_economic_policy(&self) -> Option<EconomicContainmentPolicy>;
    fn save_economic_policy(
        &self,
        policy: EconomicContainmentPolicy,
    ) -> Result<EconomicContainmentPolicy, ServerError>;

    fn create_account(
        &self,
        username: &str,
        password_hash: &str,
    ) -> Result<AccountRecord, ServerError>;
    fn find_account_by_username(&self, username: &str) -> Option<AccountRecord>;
    fn find_account_by_id(&self, account_id: &str) -> Option<AccountRecord>;
    fn list_accounts(&self) -> Vec<AccountRecord>;
    fn set_account_containment(
        &self,
        account_id: &str,
        status: AccountStatus,
        reason: Option<String>,
        bump_session_version: bool,
    ) -> Result<AccountRecord, ServerError>;

    fn put_session(&self, session: AuthSession) -> Result<(), ServerError>;
    fn find_session_by_token_hash(&self, token_hash: &str) -> Option<AuthSession>;
    fn revoke_session(&self, token_hash: &str) -> Result<(), ServerError>;
    fn revoke_all_sessions_for_account(&self, account_id: &str) -> Result<u64, ServerError>;
    fn prune_expired_sessions(&self) -> usize {
        0
    }

    fn get_or_init_profile(&self, account_id: &str) -> Result<PlayerProfileBundle, ServerError>;
    fn save_profile(
        &self,
        profile: PlayerProfileBundle,
    ) -> Result<PlayerProfileBundle, ServerError>;
    fn save_profile_cas(
        &self,
        profile: PlayerProfileBundle,
        expected_revision: Option<u64>,
    ) -> Result<PlayerProfileBundle, ServerError>;
    fn create_character(
        &self,
        account_id: &str,
        nickname: &str,
        hero_id: &str,
        second_class_id: &str,
        unit_class: u8,
        client_uid: Option<String>,
    ) -> Result<CharacterUnit, ServerError>;
    fn delete_character(&self, account_id: &str, unit_uid: i64) -> Result<bool, ServerError>;
    fn select_character(
        &self,
        account_id: &str,
        unit_uid: i64,
    ) -> Result<CharacterUnit, ServerError>;

    fn list_guilds(&self) -> Vec<GuildRecord>;
    fn get_guild(&self, guild_id: &str) -> Option<GuildRecord>;
    fn find_guild_for_account(&self, account_id: &str) -> Option<GuildRecord>;
    fn upsert_guild(&self, guild: GuildRecord) -> Result<GuildRecord, ServerError>;
    fn delete_guild(&self, guild_id: &str) -> Result<bool, ServerError>;

    fn list_sparring_rooms(&self) -> Vec<SparringRoomRecord>;
    fn get_sparring_room(&self, room_id: &str) -> Option<SparringRoomRecord>;
    fn upsert_sparring_room(
        &self,
        room: SparringRoomRecord,
    ) -> Result<SparringRoomRecord, ServerError>;
    fn delete_sparring_room(&self, room_id: &str) -> Result<bool, ServerError>;

    fn enqueue_outbox(&self, topic: &str, payload: Value) -> Result<OutboxEvent, ServerError>;
    fn pending_outbox(&self, limit: usize) -> Vec<OutboxEvent>;
    fn mark_outbox_dispatched(&self, event_id: &str) -> Result<(), ServerError>;
    fn record_audit(&self, event: SecurityAuditEvent) -> Result<(), ServerError>;
    fn list_recent_audits(&self, limit: usize) -> Vec<SecurityAuditEvent>;
    fn record_chat_message(&self, record: ChatMessageRecord) -> Result<(), ServerError>;
    fn list_recent_chat_logs(
        &self,
        world_slug: Option<&str>,
        channel: Option<&str>,
        limit: usize,
    ) -> Vec<ChatMessageRecord>;

    fn load_telemetry_rollups(&self) -> Vec<DailyTelemetryRollup>;
    fn save_telemetry_rollup(&self, rollup: DailyTelemetryRollup) -> Result<(), ServerError>;
    fn ship_telemetry_sink_event(&self, event: TelemetrySinkEvent);
}

pub trait IAssetObjectStore: Send + Sync {
    fn backend_label(&self) -> &'static str;
    fn put_bytes(
        &self,
        bucket: AssetBucketClass,
        key: &str,
        bytes: &[u8],
        content_type: &str,
    ) -> Result<String, ServerError>;
    fn get_bytes(
        &self,
        bucket: AssetBucketClass,
        key: &str,
    ) -> Result<Option<(Vec<u8>, String, String)>, ServerError>;
    fn put_if_absent(
        &self,
        bucket: AssetBucketClass,
        key: &str,
        bytes: &[u8],
        content_type: &str,
    ) -> Result<bool, ServerError>;
    fn append_match_event_segment(
        &self,
        realm: &str,
        match_id: &str,
        segment: MatchEventSegment,
    ) -> Result<String, ServerError>;
    fn list_match_event_segments(
        &self,
        realm: &str,
        match_id: &str,
        after_seq: u64,
    ) -> Vec<MatchEventSegment>;
    fn store_match_result_and_manifest(
        &self,
        manifest: MatchResultManifest,
    ) -> Result<String, ServerError>;
    fn load_match_manifest(&self, realm: &str, match_id: &str) -> Option<MatchResultManifest>;
    fn cache_stats(&self) -> ShardedLruStats;
    fn compression_stats(&self) -> AssetCompressionStats;
    fn sweep_stale_metadata_and_orphans(&self, guard: &mut IoCycleGuard) -> usize;
}

pub trait ICoordinationSubstrate: Send + Sync {
    fn backend_label(&self) -> &'static str;
    fn check_rate_limit(
        &self,
        key: &str,
        max_requests: u32,
        window_secs: u64,
        cost: u32,
    ) -> RateLimitDecision;
    fn cas_state(
        &self,
        namespace: &str,
        key: &str,
        expected_version: u64,
        value_b64: &str,
    ) -> Result<CasStateResult, ServerError>;
    fn get_state(&self, namespace: &str, key: &str) -> Option<(u64, String)>;
    fn acquire_lease(&self, lock_key: &str, owner: &str, ttl_ms: u64) -> bool;
    fn release_lease(&self, lock_key: &str, owner: &str) -> bool;
    fn sweep_expired_rate_limits(&self) -> usize;
}

pub trait IStreamHub: Send + Sync {
    fn publish(&self, topic: &str, event: &str, data: Value) -> StreamEventEnvelope;
    fn subscribe(&self, topic: &str) -> tokio::sync::broadcast::Receiver<StreamEventEnvelope>;
    fn backlog_since(&self, topic: &str, since_id: u64) -> Vec<StreamEventEnvelope>;
    fn active_topics(&self) -> usize;
    fn sweep_zombies(&self) -> usize;
}

/// Formal 4-heap durable job queue interface (`ADR-0014` `BroccoliJobQueue`).
pub trait IJobQueue: Send + Sync {
    fn enqueue(&self, payload: Value, opts: QueueJobOptions) -> Result<JobRecord, ServerError>;
    fn claim_next(&self, queue_name: &str) -> Result<Option<ClaimedJob>, ServerError>;
    fn claim_fair(&self) -> Result<Option<ClaimedJob>, ServerError>;
    fn complete(&self, job_id: &str, lease_token: &str) -> Result<bool, ServerError>;
    fn fail(&self, job_id: &str, lease_token: &str, error: &str) -> Result<JobRecord, ServerError>;
    fn list_dlq(&self, limit: usize) -> Vec<JobRecord>;
    fn replay_dlq(&self, job_id: &str) -> Result<Option<JobRecord>, ServerError>;
    fn acquire_lock(&self, resource_key: &str, owner: &str, ttl_ms: u64) -> bool;
    fn release_lock(&self, resource_key: &str, owner: &str) -> bool;
    fn audit_and_heal(&self) -> QueueIntegrityReport;
    fn overview(&self) -> QueueOverview;
    fn flush(&self) -> Result<(), ServerError>;
}

#[derive(Debug, Clone)]
pub struct GooglePlayReceiptRequest {
    pub package_name: String,
    pub product_id: String,
    pub purchase_token: String,
    pub order_id: Option<String>,
    pub obfuscated_account_id: Option<String>,
}

pub type BoxedReceiptFuture<'a> =
    Pin<Box<dyn Future<Output = Result<VerifiedStoreReceipt, ServerError>> + Send + 'a>>;

/// Contractual Sovereignty boundary for Apple StoreKit 2 & Google Play Billing v7 verification.
pub trait IIapReceiptVerifier: Send + Sync {
    fn verify_apple_jws(
        &self,
        signed_transaction_info: &str,
        expected_account_id: &str,
    ) -> Result<VerifiedStoreReceipt, ServerError>;

    fn verify_google_purchase<'a>(
        &'a self,
        req: GooglePlayReceiptRequest,
        expected_account_id: &'a str,
    ) -> BoxedReceiptFuture<'a>;

    fn verify_sandbox(
        &self,
        product_id: &str,
        client_tx_id: Option<&str>,
        account_id: &str,
    ) -> Result<VerifiedStoreReceipt, ServerError>;

    fn parse_apple_notification(
        &self,
        signed_payload: &str,
    ) -> Result<IapWebhookEvent, ServerError>;

    fn parse_google_rtdn(&self, body: &Value) -> Result<IapWebhookEvent, ServerError>;
}
