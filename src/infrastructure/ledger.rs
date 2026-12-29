// [LAYER: INFRASTRUCTURE]
//! Hybrid durable `IGameLedger` adapter implementing GALXAI `ADR-0014` & `REPORT-030..032` patterns:
//! - O(1) append-only JSONL WAL (`heav3ns_wal.jsonl`) with per-line CRC32 integrity
//! - Fail-closed middle-record corruption detection + clean final torn-tail truncation
//! - Periodic atomic two-phase checkpoint compaction (`WAL_COMPACTION_THRESHOLD = 250`) into
//!   CRC32-verified `heav3ns_ledger.json`
//! - Exact microsecond `LatencyWindow` (`p50/p95/p99/max` µs) & `StoragePressureLevel` telemetry

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::Instant;

use chrono::Utc;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::domain::economics::EconomicContainmentPolicy;
use crate::domain::error::ServerError;
use crate::domain::iap::{
    normalize_promo_code, validate_promo_code_record, PromoCodeRecord, DEFAULT_PROMO_CODES,
};
use crate::domain::interfaces::IGameLedger;
use crate::domain::observability::{
    DailyTelemetryRollup, TelemetrySinkEvent, MAX_ROLLING_TELEMETRY_DAYS,
};
use crate::domain::partition_lanes::{D1MirrorTelemetry, DrSnapshotVerification};
use crate::domain::settlement::DurableTxOutcome;
use crate::domain::types::{
    AccountRecord, AccountStatus, AuthSession, CharacterUnit, ChatMessageRecord, GuildRecord,
    OutboxEvent, PlatformRole, PlayerProfileBundle, SecurityAuditEvent, SparringRoomRecord,
    DEFAULT_STARTING_ASTRALS, DEFAULT_STARTING_ED, DEFAULT_STARTING_KCHING, MAX_CHARACTER_SLOTS,
    PVP_START_LEVEL,
};
use crate::infrastructure::d1_mirror::{D1MirrorBatch, D1MirrorDispatcher};
use crate::infrastructure::remote_snapshot_bridge::{
    maybe_gunzip_snapshot, RemoteFetchOutcome, RemoteSnapshotBridge,
};
use crate::plumbing::adaptive_codec::{
    decode_gstr_stream, encode_gstr_stream, CompressionProfile, DecompressionBudget,
};
use crate::plumbing::crypto::crc32_ieee;
use crate::plumbing::storage_telemetry::{
    evaluate_storage_pressure, LatencyPercentiles, LatencyWindow, StoragePressureInputs,
    StoragePressureLevel,
};
use crate::plumbing::sync::SharedState;

const MAX_RECENT_AUDITS: usize = 2_000;
const MAX_CHAT_LOGS: usize = 5_000;
const MAX_OUTBOX_EVENTS: usize = 4_096;
const MAX_DURABLE_TX_OUTCOMES: usize = 10_000;
const WAL_COMPACTION_THRESHOLD: u64 = 250;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct LedgerState {
    next_user_uid: i64,
    next_unit_uid: i64,
    accounts_by_id: BTreeMap<String, AccountRecord>,
    account_id_by_username: BTreeMap<String, String>,
    sessions_by_hash: BTreeMap<String, AuthSession>,
    profiles_by_account: BTreeMap<String, PlayerProfileBundle>,
    guilds_by_id: BTreeMap<String, GuildRecord>,
    sparring_rooms_by_id: BTreeMap<String, SparringRoomRecord>,
    outbox: Vec<OutboxEvent>,
    audits: Vec<SecurityAuditEvent>,
    #[serde(default)]
    chat_logs: Vec<ChatMessageRecord>,
    #[serde(default)]
    tx_outcomes: BTreeMap<String, DurableTxOutcome>,
    #[serde(default)]
    tx_outcome_order: Vec<String>,
    #[serde(default)]
    economic_policy: Option<EconomicContainmentPolicy>,
    #[serde(default)]
    telemetry_days: BTreeMap<String, DailyTelemetryRollup>,
    #[serde(default)]
    promo_codes: BTreeMap<String, PromoCodeRecord>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum GenerationStatus {
    Active,
    Switching,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct WalGenerationManifest {
    generation_id: u64,
    active_wal_file: String,
    snapshot_seq: u64,
    wal_seq: u64,
    previous_wal_file: Option<String>,
    status: GenerationStatus,
    updated_at: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileIdentity {
    dev: u64,
    ino: u64,
}

fn file_identity_of_path(path: &Path) -> Result<FileIdentity, ServerError> {
    let meta = fs::metadata(path)
        .map_err(|e| ServerError::Storage(format!("WAL handle stat failed: {e}")))?;
    #[cfg(unix)]
    {
        Ok(FileIdentity {
            dev: meta.dev(),
            ino: meta.ino(),
        })
    }
    #[cfg(not(unix))]
    {
        let created_ns = meta
            .created()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        Ok(FileIdentity {
            dev: 0,
            ino: created_ns,
        })
    }
}

fn write_generation_manifest(
    dir: &Path,
    manifest: &WalGenerationManifest,
) -> Result<(), ServerError> {
    let bytes = serde_json::to_vec_pretty(manifest)
        .map_err(|e| ServerError::Storage(format!("serialize wal gen manifest failed: {e}")))?;
    let m_tmp = dir.join(format!(".heav3ns_wal_gen.{}.tmp", Uuid::new_v4().simple()));
    let m_final = dir.join("heav3ns_wal_gen.json");
    {
        let mut mf = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&m_tmp)
            .map_err(|e| ServerError::Storage(format!("open tmp wal gen manifest failed: {e}")))?;
        mf.write_all(&bytes)
            .map_err(|e| ServerError::Storage(format!("write tmp wal gen manifest failed: {e}")))?;
        mf.sync_data()
            .map_err(|e| ServerError::Storage(format!("sync tmp wal gen manifest failed: {e}")))?;
    }
    fs::rename(&m_tmp, &m_final)
        .map_err(|e| ServerError::Storage(format!("atomic rename wal gen manifest failed: {e}")))
}

fn read_generation_manifest(dir: &Path) -> Result<Option<WalGenerationManifest>, ServerError> {
    let m_final = dir.join("heav3ns_wal_gen.json");
    if !m_final.exists() {
        return Ok(None);
    }
    let raw = fs::read_to_string(&m_final)
        .map_err(|e| ServerError::Storage(format!("failed reading wal gen manifest: {e}")))?;
    let parsed: WalGenerationManifest = serde_json::from_str(&raw)
        .map_err(|e| ServerError::Storage(format!("corrupt wal gen manifest: {e}")))?;
    Ok(Some(parsed))
}

fn wal_filename_for_generation(generation: u64) -> String {
    if generation <= 1 {
        "heav3ns_wal.jsonl".to_string()
    } else {
        format!("heav3ns_wal_g{generation}.jsonl")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedEnvelope {
    version: u32,
    generation: u64,
    wal_seq: u64,
    crc32: u32,
    payload_json: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct WalLine {
    seq: u64,
    crc32: u32,
    op_json: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op")]
enum WalOp {
    UpsertAccount {
        account: AccountRecord,
        profile: Option<PlayerProfileBundle>,
        next_user_uid: i64,
    },
    PutSession {
        session: AuthSession,
    },
    RevokeSession {
        token_hash: String,
    },
    RevokeAllSessions {
        account_id: String,
        new_session_version: u64,
    },
    SaveProfile {
        profile: PlayerProfileBundle,
        next_unit_uid: i64,
    },
    UpsertGuild {
        guild: GuildRecord,
    },
    DeleteGuild {
        guild_id: String,
    },
    UpsertSparringRoom {
        room: SparringRoomRecord,
    },
    DeleteSparringRoom {
        room_id: String,
    },
    CommitProfileWithTxOutcome {
        profile: PlayerProfileBundle,
        outcome: DurableTxOutcome,
        next_unit_uid: i64,
    },
    SaveEconomicPolicy {
        policy: EconomicContainmentPolicy,
    },
    RecordChatMessage {
        record: ChatMessageRecord,
    },
    UpsertTelemetryRollup {
        rollup: DailyTelemetryRollup,
    },
    UpsertPromoCode {
        promo: PromoCodeRecord,
    },
    CommitPromoRedemption {
        profile: Box<PlayerProfileBundle>,
        promo: Box<PromoCodeRecord>,
        outcome: DurableTxOutcome,
        next_unit_uid: i64,
    },
}

impl WalOp {
    /// Telemetry rollups and chat logs already stream asynchronously to D1 via dedicated
    /// `/internal/persistence/{telemetry,chat-log}` endpoints; they must NEVER trigger a
    /// blocking full-ledger R2 snapshot PUT (which would stall 401 login probes and enable
    /// R2 write amplification under invalid-credential bursts).
    fn requires_immediate_remote_snapshot(&self) -> bool {
        !matches!(
            self,
            WalOp::UpsertTelemetryRollup { .. } | WalOp::RecordChatMessage { .. }
        )
    }
}

struct WalMetrics {
    latency: LatencyWindow,
    seq: u64,
    uncompacted_ops: u64,
    compactions: u64,
    generation: u64,
    active_wal_file: String,
    active_handle: Option<File>,
    active_identity: Option<FileIdentity>,
}

impl Default for WalMetrics {
    fn default() -> Self {
        Self {
            latency: LatencyWindow::with_capacity(2_048),
            seq: 0,
            uncompacted_ops: 0,
            compactions: 0,
            generation: 1,
            active_wal_file: "heav3ns_wal.jsonl".to_string(),
            active_handle: None,
            active_identity: None,
        }
    }
}

#[derive(Clone)]
pub struct HybridGameLedger {
    state: SharedState<LedgerState>,
    wal_metrics: std::sync::Arc<Mutex<WalMetrics>>,
    d1_mirror: std::sync::Arc<D1MirrorDispatcher>,
    remote_sync: Option<RemoteSnapshotBridge>,
    data_dir: Option<PathBuf>,
    backend_name: &'static str,
}

impl std::fmt::Debug for HybridGameLedger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HybridGameLedger")
            .field("backend_name", &self.backend_name)
            .field("data_dir", &self.data_dir)
            .finish()
    }
}

fn apply_wal_op(state: &mut LedgerState, op: WalOp) {
    match op {
        WalOp::UpsertAccount {
            account,
            profile,
            next_user_uid,
        } => {
            state.next_user_uid = state.next_user_uid.max(next_user_uid);
            state.account_id_by_username.insert(
                account.username.to_ascii_lowercase(),
                account.account_id.clone(),
            );
            let id = account.account_id.clone();
            state.accounts_by_id.insert(id.clone(), account);
            if let Some(p) = profile {
                state.profiles_by_account.insert(id, p);
            }
        }
        WalOp::PutSession { session } => {
            state
                .sessions_by_hash
                .insert(session.token_hash.clone(), session);
        }
        WalOp::RevokeSession { token_hash } => {
            if let Some(s) = state.sessions_by_hash.get_mut(&token_hash) {
                s.revoked = true;
            }
        }
        WalOp::RevokeAllSessions {
            account_id,
            new_session_version,
        } => {
            for s in state.sessions_by_hash.values_mut() {
                if s.account_id == account_id {
                    s.revoked = true;
                }
            }
            if let Some(acc) = state.accounts_by_id.get_mut(&account_id) {
                acc.session_version = acc.session_version.max(new_session_version);
            }
        }
        WalOp::SaveProfile {
            profile,
            next_unit_uid,
        } => {
            state.next_unit_uid = state.next_unit_uid.max(next_unit_uid);
            state
                .profiles_by_account
                .insert(profile.account_id.clone(), profile);
        }
        WalOp::UpsertGuild { guild } => {
            state.guilds_by_id.insert(guild.guild_id.clone(), guild);
        }
        WalOp::DeleteGuild { guild_id } => {
            state.guilds_by_id.remove(&guild_id);
        }
        WalOp::UpsertSparringRoom { room } => {
            state
                .sparring_rooms_by_id
                .insert(room.room_id.clone(), room);
        }
        WalOp::DeleteSparringRoom { room_id } => {
            state.sparring_rooms_by_id.remove(&room_id);
        }
        WalOp::CommitProfileWithTxOutcome {
            profile,
            outcome,
            next_unit_uid,
        } => {
            state.next_unit_uid = state.next_unit_uid.max(next_unit_uid);
            state
                .profiles_by_account
                .insert(profile.account_id.clone(), profile);
            let tx_id = outcome.tx_id.clone();
            if !state.tx_outcomes.contains_key(&tx_id) {
                state.tx_outcome_order.push(tx_id.clone());
            }
            state.tx_outcomes.insert(tx_id, outcome);
            while state.tx_outcome_order.len() > MAX_DURABLE_TX_OUTCOMES {
                let oldest = state.tx_outcome_order.remove(0);
                state.tx_outcomes.remove(&oldest);
            }
        }
        WalOp::SaveEconomicPolicy { policy } => {
            state.economic_policy = Some(policy);
        }
        WalOp::RecordChatMessage { record } => {
            state.chat_logs.push(record);
            if state.chat_logs.len() > MAX_CHAT_LOGS {
                let overflow = state.chat_logs.len() - MAX_CHAT_LOGS;
                state.chat_logs.drain(..overflow);
            }
        }
        WalOp::UpsertTelemetryRollup { rollup } => {
            state.telemetry_days.insert(rollup.day_utc.clone(), rollup);
            while state.telemetry_days.len() > MAX_ROLLING_TELEMETRY_DAYS {
                if let Some(oldest) = state.telemetry_days.keys().next().cloned() {
                    state.telemetry_days.remove(&oldest);
                } else {
                    break;
                }
            }
        }
        WalOp::UpsertPromoCode { promo } => {
            state.promo_codes.insert(promo.code.clone(), promo);
        }
        WalOp::CommitPromoRedemption {
            profile,
            promo,
            outcome,
            next_unit_uid,
        } => {
            state.next_unit_uid = state.next_unit_uid.max(next_unit_uid);
            state
                .profiles_by_account
                .insert(profile.account_id.clone(), *profile);
            state.promo_codes.insert(promo.code.clone(), *promo);
            let tx_id = outcome.tx_id.clone();
            if !state.tx_outcomes.contains_key(&tx_id) {
                state.tx_outcome_order.push(tx_id.clone());
            }
            state.tx_outcomes.insert(tx_id, outcome);
            while state.tx_outcome_order.len() > MAX_DURABLE_TX_OUTCOMES {
                let oldest = state.tx_outcome_order.remove(0);
                state.tx_outcomes.remove(&oldest);
            }
        }
    }
}

impl HybridGameLedger {
    pub fn in_memory() -> Self {
        let mut initial = LedgerState {
            next_user_uid: 10_000,
            next_unit_uid: 100_000,
            ..LedgerState::default()
        };
        seed_default_guilds_and_rooms(&mut initial);
        seed_default_promo_codes(&mut initial);
        Self {
            state: SharedState::new(initial),
            wal_metrics: std::sync::Arc::new(Mutex::new(WalMetrics::default())),
            d1_mirror: std::sync::Arc::new(D1MirrorDispatcher::disabled()),
            remote_sync: None,
            data_dir: None,
            backend_name: "memory",
        }
    }

    /// Attaches a custom `D1MirrorDispatcher` (e.g. Cloudflare REST or fault-injection test harness).
    pub fn with_d1_mirror(mut self, dispatcher: std::sync::Arc<D1MirrorDispatcher>) -> Self {
        self.d1_mirror = dispatcher;
        self
    }

    pub fn open_local(dir: impl AsRef<Path>) -> Result<Self, ServerError> {
        let dir_path = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir_path)
            .map_err(|e| ServerError::Storage(format!("failed creating ledger dir: {e}")))?;

        let remote_sync = RemoteSnapshotBridge::from_env();
        let snap_path = dir_path.join("heav3ns_ledger.json");
        // Hydrate durable R2 snapshot on cold Cloudflare Container boot (survives container sleep!).
        // Fail closed on transient R2 errors so a container NEVER boots an empty ledger and
        // overwrites existing player accounts!
        if !snap_path.exists() {
            if let Some(ref bridge) = remote_sync {
                match bridge.fetch_snapshot_bytes() {
                    RemoteFetchOutcome::Found(raw_wire_bytes) => {
                        let raw_bytes = maybe_gunzip_snapshot(raw_wire_bytes)?;
                        let env = serde_json::from_slice::<PersistedEnvelope>(&raw_bytes).map_err(
                            |e| {
                                ServerError::Storage(format!(
                                    "corrupt remote R2 snapshot envelope: {e}"
                                ))
                            },
                        )?;
                        let actual_crc = crc32_ieee(env.payload_json.as_bytes());
                        if actual_crc != env.crc32 {
                            return Err(ServerError::Storage(format!(
                                "remote R2 snapshot CRC32 mismatch (expected {:08x}, got {:08x})",
                                env.crc32, actual_crc
                            )));
                        }
                        fs::write(&snap_path, &raw_bytes).map_err(|e| {
                            ServerError::Storage(format!(
                                "failed persisting hydrated R2 snapshot locally: {e}"
                            ))
                        })?;
                    }
                    RemoteFetchOutcome::NotFound => {
                        // Fresh deployment with no prior snapshot yet — safe to initialize empty.
                    }
                    RemoteFetchOutcome::TransientError(reason) => {
                        return Err(ServerError::Storage(format!(
                            "failed hydrating durable R2 snapshot on cold boot (refusing empty start): {reason}"
                        )));
                    }
                }
            }
        }
        let mut metrics = WalMetrics::default();

        // REPORT-030: Load explicit generation manifest (fail closed if corrupt) and clean up any
        // lingering `previous_wal_file` from a crash mid-compaction switch.
        let mut manifest_opt = read_generation_manifest(&dir_path)?;
        if let Some(ref mut manifest) = manifest_opt {
            metrics.generation = manifest.generation_id.max(1);
            metrics.active_wal_file = manifest.active_wal_file.clone();
            if let Some(prev_file) = manifest.previous_wal_file.take() {
                if prev_file != manifest.active_wal_file {
                    let _ = fs::remove_file(dir_path.join(&prev_file));
                }
                manifest.status = GenerationStatus::Active;
                manifest.updated_at = Utc::now().to_rfc3339();
                write_generation_manifest(&dir_path, manifest)?;
            }
        }

        let mut state = if snap_path.exists() {
            let raw = fs::read_to_string(&snap_path).map_err(|e| {
                ServerError::Storage(format!("failed reading ledger snapshot: {e}"))
            })?;
            let env: PersistedEnvelope = serde_json::from_str(&raw)
                .map_err(|e| ServerError::Storage(format!("corrupt ledger envelope: {e}")))?;
            let actual_crc = crc32_ieee(env.payload_json.as_bytes());
            if actual_crc != env.crc32 {
                return Err(ServerError::Storage(format!(
                    "ledger CRC32 mismatch (expected {:08x}, got {:08x})",
                    env.crc32, actual_crc
                )));
            }
            metrics.seq = env.wal_seq;
            if manifest_opt.is_none() {
                metrics.generation = env.generation.max(1);
                metrics.active_wal_file = wal_filename_for_generation(metrics.generation);
            }
            serde_json::from_str::<LedgerState>(&env.payload_json)
                .map_err(|e| ServerError::Storage(format!("corrupt ledger payload: {e}")))?
        } else {
            let mut s = LedgerState {
                next_user_uid: 10_000,
                next_unit_uid: 100_000,
                ..LedgerState::default()
            };
            seed_default_guilds_and_rooms(&mut s);
            s
        };

        let wal_path = dir_path.join(&metrics.active_wal_file);

        // Replay uncompacted WAL frames (cleanly truncating incomplete trailing torn line;
        // failing closed on middle-record CRC/JSON corruption per GALXAI REPORT-032).
        if wal_path.exists() {
            let raw_bytes = fs::read(&wal_path)
                .map_err(|e| ServerError::Storage(format!("failed reading WAL: {e}")))?;
            let has_trailing_newline = raw_bytes.ends_with(b"\n");
            let text = String::from_utf8(raw_bytes)
                .map_err(|e| ServerError::Storage(format!("corrupt WAL utf8: {e}")))?;
            let lines: Vec<&str> = text.split('\n').collect();
            let last_idx = lines.len().saturating_sub(1);
            let mut valid_len_bytes = 0usize;
            for (idx, line) in lines.iter().enumerate() {
                if line.is_empty() {
                    if idx < last_idx {
                        valid_len_bytes += 1;
                    }
                    continue;
                }
                let is_final_torn = idx == last_idx && !has_trailing_newline;
                match serde_json::from_str::<WalLine>(line) {
                    Ok(wl) => {
                        let actual_crc = crc32_ieee(wl.op_json.as_bytes());
                        if actual_crc != wl.crc32 {
                            if is_final_torn {
                                break;
                            }
                            return Err(ServerError::Storage(format!(
                                "WAL CRC32 mismatch at line {} (seq={})",
                                idx + 1,
                                wl.seq
                            )));
                        }
                        if wl.seq > metrics.seq {
                            let op: WalOp = serde_json::from_str(&wl.op_json).map_err(|e| {
                                ServerError::Storage(format!(
                                    "corrupt WAL op at seq {}: {e}",
                                    wl.seq
                                ))
                            })?;
                            apply_wal_op(&mut state, op);
                            metrics.seq = wl.seq;
                            metrics.uncompacted_ops += 1;
                        }
                        valid_len_bytes +=
                            line.len() + usize::from(idx < last_idx || has_trailing_newline);
                    }
                    Err(err) => {
                        if is_final_torn {
                            // Truncate torn final line safely
                            let file =
                                OpenOptions::new()
                                    .write(true)
                                    .open(&wal_path)
                                    .map_err(|e| {
                                        ServerError::Storage(format!(
                                            "WAL truncate open error: {e}"
                                        ))
                                    })?;
                            let _ = file.set_len(valid_len_bytes as u64);
                            let _ = file.sync_data();
                            break;
                        }
                        return Err(ServerError::Storage(format!(
                            "WAL middle-record corruption at line {}: {err}",
                            idx + 1
                        )));
                    }
                }
            }
        }

        // Seed starter promo codes on fresh/upgraded ledgers + optional env overrides
        seed_default_promo_codes(&mut state);

        // Open persistent active WAL handle + record OS FileIdentity (`REPORT-030`)
        let handle = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&wal_path)
            .map_err(|e| ServerError::Storage(format!("open active WAL handle failed: {e}")))?;
        let identity = file_identity_of_path(&wal_path)?;
        metrics.active_handle = Some(handle);
        metrics.active_identity = Some(identity);

        if manifest_opt.is_none() {
            let init_manifest = WalGenerationManifest {
                generation_id: metrics.generation,
                active_wal_file: metrics.active_wal_file.clone(),
                snapshot_seq: metrics.seq,
                wal_seq: metrics.seq,
                previous_wal_file: None,
                status: GenerationStatus::Active,
                updated_at: Utc::now().to_rfc3339(),
            };
            write_generation_manifest(&dir_path, &init_manifest)?;
        }

        let backend_name = if remote_sync.is_some() {
            "cloudflare-r2-durable-wal"
        } else {
            "local-wal-durable"
        };
        let ledger = Self {
            state: SharedState::new(state),
            wal_metrics: std::sync::Arc::new(Mutex::new(metrics)),
            d1_mirror: std::sync::Arc::new(D1MirrorDispatcher::from_env()),
            remote_sync,
            data_dir: Some(dir_path),
            backend_name,
        };
        if !snap_path.exists() {
            ledger.write_initial_snapshot()?;
        }
        Ok(ledger)
    }

    fn write_initial_snapshot(&self) -> Result<(), ServerError> {
        let Some(ref dir) = self.data_dir else {
            return Ok(());
        };
        let payload_json = {
            let guard = self.state.read();
            serde_json::to_string(&*guard)
                .map_err(|e| ServerError::Storage(format!("serialize ledger failed: {e}")))?
        };
        let m = self.wal_metrics.lock();
        let env = PersistedEnvelope {
            version: 2,
            generation: m.generation,
            wal_seq: m.seq,
            crc32: crc32_ieee(payload_json.as_bytes()),
            payload_json,
        };
        let encoded = serde_json::to_vec_pretty(&env)
            .map_err(|e| ServerError::Storage(format!("serialize envelope failed: {e}")))?;
        let tmp_path = dir.join(format!(".heav3ns_ledger.{}.tmp", Uuid::new_v4().simple()));
        let final_path = dir.join("heav3ns_ledger.json");
        {
            let mut f = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&tmp_path)
                .map_err(|e| ServerError::Storage(format!("write tmp ledger failed: {e}")))?;
            f.write_all(&encoded)
                .map_err(|e| ServerError::Storage(format!("write tmp ledger failed: {e}")))?;
            f.sync_data()
                .map_err(|e| ServerError::Storage(format!("sync tmp ledger failed: {e}")))?;
        }
        fs::rename(&tmp_path, &final_path)
            .map_err(|e| ServerError::Storage(format!("atomic rename ledger failed: {e}")))
    }

    /// REPORT-030: Verifies active WAL generation manifest & OS file identity before mutating state
    /// so external WAL replacement or unlinking fails closed with zero silent in-memory divergence.
    fn verify_active_wal_locked(dir: &Path, m: &WalMetrics) -> Result<(), ServerError> {
        let Some(expected_id) = m.active_identity else {
            return Err(ServerError::Storage(
                "WAL handle identity missing on disk-backed ledger".to_string(),
            ));
        };
        if let Some(manifest) = read_generation_manifest(dir)? {
            if manifest.generation_id != m.generation
                || manifest.active_wal_file != m.active_wal_file
            {
                return Err(ServerError::Storage(format!(
                    "WAL generation drift detected (handle gen={} file={}, manifest gen={} file={})",
                    m.generation,
                    m.active_wal_file,
                    manifest.generation_id,
                    manifest.active_wal_file
                )));
            }
        }
        let wal_path = dir.join(&m.active_wal_file);
        let actual_id = file_identity_of_path(&wal_path).map_err(|e| {
            ServerError::Storage(format!(
                "WAL handle identity mismatch (active WAL removed or inaccessible): {e}"
            ))
        })?;
        if actual_id != expected_id {
            return Err(ServerError::Storage(
                "WAL handle identity mismatch: active WAL file was externally replaced".to_string(),
            ));
        }
        Ok(())
    }

    fn verify_wal_ready(&self) -> Result<(), ServerError> {
        let Some(ref dir) = self.data_dir else {
            return Ok(());
        };
        let m = self.wal_metrics.lock();
        Self::verify_active_wal_locked(dir, &m)
    }

    fn wal_op_to_d1_batch(seq: u64, op: &WalOp) -> D1MirrorBatch {
        match op {
            WalOp::UpsertAccount { account, .. } => D1MirrorBatch {
                seq,
                op_name: "upsert_account".to_string(),
                sql: "INSERT INTO accounts (account_id, user_uid, username, password_hash, status, platform_role, session_version, containment_reason, created_at, updated_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10) ON CONFLICT(account_id) DO UPDATE SET status=excluded.status, session_version=excluded.session_version, containment_reason=excluded.containment_reason, updated_at=excluded.updated_at".to_string(),
                params: vec![
                    json!(account.account_id),
                    json!(account.user_uid),
                    json!(account.username),
                    json!(account.password_hash),
                    json!(format!("{:?}", account.status).to_ascii_lowercase()),
                    json!(format!("{:?}", account.platform_role).to_ascii_lowercase()),
                    json!(account.session_version),
                    json!(account.containment_reason),
                    json!(account.created_at),
                    json!(account.updated_at),
                ],
            },
            WalOp::CommitProfileWithTxOutcome { outcome, .. } => D1MirrorBatch {
                seq,
                op_name: "commit_tx_outcome".to_string(),
                sql: "INSERT INTO durable_tx_outcomes (tx_id, account_id, scope, payload_sha256, status, status_code, response_body_json, wal_seq, receipt_hash, created_at, finalized_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11) ON CONFLICT(tx_id) DO NOTHING".to_string(),
                params: vec![
                    json!(outcome.tx_id),
                    json!(outcome.account_id),
                    json!(outcome.scope),
                    json!(outcome.payload_sha256),
                    json!("finalized"),
                    json!(outcome.status_code),
                    json!(outcome.response_body.to_string()),
                    json!(outcome.wal_seq),
                    json!(outcome.receipt_hash),
                    json!(outcome.created_at),
                    json!(outcome.finalized_at),
                ],
            },
            WalOp::SaveEconomicPolicy { policy } => D1MirrorBatch {
                seq,
                op_name: "save_economic_policy".to_string(),
                sql: "INSERT INTO economic_containment_policy (policy_id, revision, cashshop_enabled, gacha_wish_enabled, registration_enabled, matchmaking_enabled, global_max_cashshop, per_account_max_cashshop, global_max_gacha, per_account_max_gacha, updated_by, updated_at) VALUES ('global', ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11) ON CONFLICT(policy_id) DO UPDATE SET revision=excluded.revision, cashshop_enabled=excluded.cashshop_enabled, gacha_wish_enabled=excluded.gacha_wish_enabled, registration_enabled=excluded.registration_enabled, matchmaking_enabled=excluded.matchmaking_enabled, updated_by=excluded.updated_by, updated_at=excluded.updated_at".to_string(),
                params: vec![
                    json!(policy.revision),
                    json!(i32::from(policy.cashshop_enabled)),
                    json!(i32::from(policy.gacha_wish_enabled)),
                    json!(i32::from(policy.registration_enabled)),
                    json!(i32::from(policy.matchmaking_enabled)),
                    json!(policy.global_max_cashshop),
                    json!(policy.per_account_max_cashshop),
                    json!(policy.global_max_gacha),
                    json!(policy.per_account_max_gacha),
                    json!(policy.updated_by),
                    json!(policy.updated_at),
                ],
            },
            WalOp::RecordChatMessage { record } => D1MirrorBatch {
                seq,
                op_name: "record_chat_message".to_string(),
                sql: "INSERT OR IGNORE INTO chat_logs (message_id, channel, realm_id, world_slug, sender_account_id, sender_uid, sender_nick, recipient_account_id, recipient_nick, message, created_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)".to_string(),
                params: vec![
                    json!(record.id),
                    json!(record.channel),
                    json!(record.realm_id),
                    json!(record.world_slug),
                    json!(record.sender_account_id),
                    json!(record.sender_uid),
                    json!(record.sender_nick),
                    json!(record.recipient_account_id),
                    json!(record.recipient_nick),
                    json!(record.message),
                    json!(record.created_at),
                ],
            },
            WalOp::UpsertTelemetryRollup { rollup } => D1MirrorBatch {
                seq,
                op_name: "upsert_daily_game_metrics".to_string(),
                sql: "INSERT INTO daily_game_metrics (day_utc, registrations, logins, auth_failures, peak_ccu, sessions_started, sessions_completed, total_session_ms, town_chats, whispers, cashshop_purchases, gacha_wishes, iap_transactions, iap_revenue_cents, updated_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15) ON CONFLICT(day_utc) DO UPDATE SET registrations=excluded.registrations, logins=excluded.logins, auth_failures=excluded.auth_failures, peak_ccu=MAX(daily_game_metrics.peak_ccu, excluded.peak_ccu), sessions_started=excluded.sessions_started, sessions_completed=excluded.sessions_completed, total_session_ms=excluded.total_session_ms, town_chats=excluded.town_chats, whispers=excluded.whispers, cashshop_purchases=excluded.cashshop_purchases, gacha_wishes=excluded.gacha_wishes, iap_transactions=excluded.iap_transactions, iap_revenue_cents=excluded.iap_revenue_cents, updated_at=excluded.updated_at".to_string(),
                params: vec![
                    json!(rollup.day_utc),
                    json!(rollup.registrations),
                    json!(rollup.logins),
                    json!(rollup.auth_failures),
                    json!(rollup.peak_ccu),
                    json!(rollup.sessions_started),
                    json!(rollup.sessions_completed),
                    json!(rollup.total_session_ms),
                    json!(rollup.town_chats),
                    json!(rollup.whispers),
                    json!(rollup.cashshop_purchases),
                    json!(rollup.gacha_wishes),
                    json!(rollup.iap_transactions),
                    json!(rollup.iap_revenue_cents),
                    json!(Utc::now().to_rfc3339()),
                ],
            },
            WalOp::UpsertPromoCode { promo } => D1MirrorBatch {
                seq,
                op_name: "upsert_promo_code".to_string(),
                sql: "INSERT INTO promo_codes (code, title, description, kching_amount, astrals_amount, blessing_days, max_redemptions, redemption_count, active, expires_at_ms, created_by, created_at, updated_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13) ON CONFLICT(code) DO UPDATE SET title=excluded.title, description=excluded.description, kching_amount=excluded.kching_amount, astrals_amount=excluded.astrals_amount, blessing_days=excluded.blessing_days, max_redemptions=excluded.max_redemptions, redemption_count=excluded.redemption_count, active=excluded.active, expires_at_ms=excluded.expires_at_ms, updated_at=excluded.updated_at".to_string(),
                params: vec![
                    json!(promo.code),
                    json!(promo.title),
                    json!(promo.description),
                    json!(promo.kching_amount),
                    json!(promo.astrals_amount),
                    json!(promo.blessing_days),
                    json!(promo.max_redemptions),
                    json!(promo.redemption_count),
                    json!(i32::from(promo.active)),
                    json!(promo.expires_at_ms),
                    json!(promo.created_by),
                    json!(promo.created_at),
                    json!(promo.updated_at),
                ],
            },
            WalOp::CommitPromoRedemption { outcome, .. } => D1MirrorBatch {
                seq,
                op_name: "commit_promo_redemption".to_string(),
                sql: "INSERT INTO durable_tx_outcomes (tx_id, account_id, scope, payload_sha256, status, status_code, response_body_json, wal_seq, receipt_hash, created_at, finalized_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11) ON CONFLICT(tx_id) DO NOTHING".to_string(),
                params: vec![
                    json!(outcome.tx_id),
                    json!(outcome.account_id),
                    json!(outcome.scope),
                    json!(outcome.payload_sha256),
                    json!("finalized"),
                    json!(outcome.status_code),
                    json!(outcome.response_body.to_string()),
                    json!(outcome.wal_seq),
                    json!(outcome.receipt_hash),
                    json!(outcome.created_at),
                    json!(outcome.finalized_at),
                ],
            },
            _ => D1MirrorBatch {
                seq,
                op_name: "wal_checkpoint_sync".to_string(),
                sql: "SELECT 1".to_string(),
                params: Vec::new(),
            },
        }
    }

    fn append_wal(&self, op: &WalOp) -> Result<(), ServerError> {
        let Some(ref dir) = self.data_dir else {
            let seq = {
                let mut m = self.wal_metrics.lock();
                m.seq = m.seq.saturating_add(1);
                m.seq
            };
            self.d1_mirror
                .submit_batch(Self::wal_op_to_d1_batch(seq, op));
            return Ok(());
        };
        let t0 = Instant::now();
        let op_json = serde_json::to_string(op)
            .map_err(|e| ServerError::Storage(format!("serialize wal op failed: {e}")))?;
        let (committed_seq, should_compact) = {
            let mut m = self.wal_metrics.lock();
            Self::verify_active_wal_locked(dir, &m)?;

            let next_seq = m.seq.saturating_add(1);
            let wl = WalLine {
                seq: next_seq,
                crc32: crc32_ieee(op_json.as_bytes()),
                op_json,
            };
            let mut encoded = serde_json::to_vec(&wl)
                .map_err(|e| ServerError::Storage(format!("serialize wal line failed: {e}")))?;
            encoded.push(b'\n');

            let f = m.active_handle.as_mut().ok_or_else(|| {
                ServerError::Storage("active WAL handle closed unexpectedly".to_string())
            })?;
            f.write_all(&encoded)
                .map_err(|e| ServerError::Storage(format!("write wal failed: {e}")))?;
            f.sync_data()
                .map_err(|e| ServerError::Storage(format!("sync wal failed: {e}")))?;

            m.seq = next_seq;
            m.uncompacted_ops += 1;
            m.latency.record_us(t0.elapsed().as_micros() as u64);
            (next_seq, m.uncompacted_ops >= WAL_COMPACTION_THRESHOLD)
        };
        self.d1_mirror
            .submit_batch(Self::wal_op_to_d1_batch(committed_seq, op));
        if should_compact {
            self.compact_checkpoint()?;
        }
        self.push_remote_snapshot_if_enabled(op.requires_immediate_remote_snapshot());
        Ok(())
    }

    fn push_remote_snapshot_if_enabled(&self, await_durable: bool) {
        let Some(ref bridge) = self.remote_sync else {
            return;
        };
        let payload_json = {
            let guard = self.state.read();
            match serde_json::to_string(&*guard) {
                Ok(s) => s,
                Err(_) => return,
            }
        };
        let (generation, wal_seq) = {
            let m = self.wal_metrics.lock();
            (m.generation, m.seq)
        };
        let env = PersistedEnvelope {
            version: 2,
            generation,
            wal_seq,
            crc32: crc32_ieee(payload_json.as_bytes()),
            payload_json,
        };
        if let Ok(encoded) = serde_json::to_vec(&env) {
            bridge.push_snapshot_bytes(encoded, wal_seq, await_durable);
        }
    }

    /// REPORT-030 Two-Phase Generation Switch Compaction:
    /// 1. Atomically write CRC32-verified `heav3ns_ledger.json` (`sync_data` + `rename`).
    /// 2. Create & `sync_data()` `heav3ns_wal_g{next_gen}.jsonl`.
    /// 3. Switch `heav3ns_wal_gen.json` to `Switching` with `previous_wal_file = Some(old)`.
    /// 4. Remove old WAL file & finalize `heav3ns_wal_gen.json` to `Active` with `previous_wal_file = None`.
    fn compact_checkpoint(&self) -> Result<(), ServerError> {
        let Some(ref dir) = self.data_dir else {
            return Ok(());
        };
        let t0 = Instant::now();
        // Prune expired, revoked, and superseded sessions before serializing checkpoint
        // so snapshot size never grows unboundedly with historical logins.
        let _ = self.prune_expired_sessions();
        let payload_json = {
            let guard = self.state.read();
            serde_json::to_string(&*guard)
                .map_err(|e| ServerError::Storage(format!("serialize ledger failed: {e}")))?
        };
        let mut m = self.wal_metrics.lock();
        let old_wal_file = m.active_wal_file.clone();
        let next_gen = m.generation.saturating_add(1);
        let next_wal_file = wal_filename_for_generation(next_gen);

        // Step 1: Atomic CRC32 snapshot
        let env = PersistedEnvelope {
            version: 2,
            generation: next_gen,
            wal_seq: m.seq,
            crc32: crc32_ieee(payload_json.as_bytes()),
            payload_json,
        };
        let encoded = serde_json::to_vec_pretty(&env)
            .map_err(|e| ServerError::Storage(format!("serialize envelope failed: {e}")))?;
        let tmp_path = dir.join(format!(".heav3ns_ledger.{}.tmp", Uuid::new_v4().simple()));
        let final_path = dir.join("heav3ns_ledger.json");
        {
            let mut f = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&tmp_path)
                .map_err(|e| ServerError::Storage(format!("write tmp ledger failed: {e}")))?;
            f.write_all(&encoded)
                .map_err(|e| ServerError::Storage(format!("write tmp ledger failed: {e}")))?;
            f.sync_data()
                .map_err(|e| ServerError::Storage(format!("sync tmp ledger failed: {e}")))?;
        }
        fs::rename(&tmp_path, &final_path)
            .map_err(|e| ServerError::Storage(format!("atomic rename ledger failed: {e}")))?;

        // Step 2: Create & sync next-generation WAL file
        let next_wal_path = dir.join(&next_wal_file);
        let next_handle = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&next_wal_path)
            .map_err(|e| ServerError::Storage(format!("create next-gen WAL failed: {e}")))?;
        next_handle
            .sync_data()
            .map_err(|e| ServerError::Storage(format!("sync next-gen WAL failed: {e}")))?;
        let next_identity = file_identity_of_path(&next_wal_path)?;

        // Step 3: Atomic Switching manifest
        let switching_manifest = WalGenerationManifest {
            generation_id: next_gen,
            active_wal_file: next_wal_file.clone(),
            snapshot_seq: env.wal_seq,
            wal_seq: env.wal_seq,
            previous_wal_file: Some(old_wal_file.clone()),
            status: GenerationStatus::Switching,
            updated_at: Utc::now().to_rfc3339(),
        };
        write_generation_manifest(dir, &switching_manifest)?;

        // Step 4: Drop old handle, retire old WAL file, finalize Active manifest
        m.active_handle = Some(next_handle);
        m.active_identity = Some(next_identity);
        m.active_wal_file = next_wal_file.clone();
        if old_wal_file != next_wal_file {
            let _ = fs::remove_file(dir.join(&old_wal_file));
        }
        let active_manifest = WalGenerationManifest {
            generation_id: next_gen,
            active_wal_file: next_wal_file,
            snapshot_seq: env.wal_seq,
            wal_seq: env.wal_seq,
            previous_wal_file: None,
            status: GenerationStatus::Active,
            updated_at: Utc::now().to_rfc3339(),
        };
        write_generation_manifest(dir, &active_manifest)?;

        m.generation = next_gen;
        m.uncompacted_ops = 0;
        m.compactions = m.compactions.saturating_add(1);
        m.latency.record_us(t0.elapsed().as_micros() as u64);
        Ok(())
    }
}

fn seed_default_promo_codes(state: &mut LedgerState) {
    let now = Utc::now().to_rfc3339();
    if state.promo_codes.is_empty() {
        for spec in DEFAULT_PROMO_CODES {
            state.promo_codes.insert(
                spec.code.to_string(),
                PromoCodeRecord {
                    code: spec.code.to_string(),
                    title: spec.title.to_string(),
                    description: spec.description.to_string(),
                    kching_amount: spec.kching_amount,
                    astrals_amount: spec.astrals_amount,
                    blessing_days: spec.blessing_days,
                    max_redemptions: spec.max_redemptions,
                    redemption_count: 0,
                    active: true,
                    expires_at_ms: None,
                    created_by: "system".to_string(),
                    created_at: now.clone(),
                    updated_at: now.clone(),
                },
            );
        }
    }
    if let Ok(raw) = std::env::var("HEAV3NS_PROMO_CODES_JSON") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            if let Ok(mut parsed) = serde_json::from_str::<Vec<PromoCodeRecord>>(trimmed) {
                for mut rec in parsed.drain(..) {
                    if let Ok(code) = normalize_promo_code(&rec.code) {
                        rec.code = code;
                        if rec.title.trim().is_empty() {
                            rec.title = format!("Promo {}", rec.code);
                        }
                        if rec.created_by.trim().is_empty() {
                            rec.created_by = "env".to_string();
                        }
                        if rec.created_at.trim().is_empty() {
                            rec.created_at = now.clone();
                        }
                        if rec.updated_at.trim().is_empty() {
                            rec.updated_at = now.clone();
                        }
                        if validate_promo_code_record(&rec).is_ok() {
                            state.promo_codes.entry(rec.code.clone()).or_insert(rec);
                        }
                    }
                }
            }
        }
    }
}

fn seed_default_guilds_and_rooms(state: &mut LedgerState) {
    let now = Utc::now().to_rfc3339();
    if state.guilds_by_id.is_empty() {
        let starter_guild = GuildRecord {
            guild_id: "gld_velder_vanguard".to_string(),
            name: "Velder Vanguard".to_string(),
            emblem: "🛡️".to_string(),
            tagline: "Daily Sparring Rooms, Guild Hall hangs & Velder->Hamel runs!".to_string(),
            notice: "Welcome to HEAV3NS Online! Form parties in Ruben or Elder Village."
                .to_string(),
            level: 12,
            honor_exp: 3_050,
            max_members: 50,
            skills: BTreeMap::from([
                ("focused_strikes".to_string(), 3),
                ("alchemy_specialist".to_string(), 2),
                ("endless_determination".to_string(), 2),
            ]),
            members: Vec::new(),
            created_at: now.clone(),
            updated_at: now,
        };
        state
            .guilds_by_id
            .insert(starter_guild.guild_id.clone(), starter_guild);
    }
}

fn default_profile_for_account(acc: &AccountRecord) -> PlayerProfileBundle {
    let now = Utc::now().to_rfc3339();
    PlayerProfileBundle {
        account_id: acc.account_id.clone(),
        user_uid: acc.user_uid,
        username: acc.username.clone(),
        selected_unit_uid: None,
        selected_client_uid: None,
        kching_balance: DEFAULT_STARTING_KCHING,
        characters: Vec::new(),
        inventory_json: json!({
            "ed": DEFAULT_STARTING_ED,
            "bagItems": [],
            "equippedByHero": {}
        }),
        cashshop_json: json!({
            "walletKc": DEFAULT_STARTING_KCHING,
            "locker": [],
            "wishlist": []
        }),
        economy_json: json!({
            "wallet": {
                "astrals": DEFAULT_STARTING_ASTRALS,
                "limitedVouchers": 2,
                "standardTickets": 10,
                "radiantStardust": 0,
                "lumenShards": 0
            },
            "pity": {},
            "claimedDiaryDays": [],
            "discoveredRealms": ["ruben_village"],
            "completedCommissions": []
        }),
        companions_json: json!({
            "activePetId": null,
            "selectedMountId": null,
            "ownedPetIds": [],
            "ownedMountIds": [],
            "petProgress": {}
        }),
        skills_json: json!({
            "equippedByClassId": {}
        }),
        poses_json: json!({
            "equippedByKey": {}
        }),
        worlds_favorites: vec!["ruben_village".to_string()],
        revision: 1,
        updated_at: now,
    }
}

impl IGameLedger for HybridGameLedger {
    fn backend_label(&self) -> &'static str {
        self.backend_name
    }

    fn is_healthy(&self) -> bool {
        self.state.poison_recovery_count() == 0
    }

    fn flush_durable(&self) -> Result<(), ServerError> {
        self.compact_checkpoint()?;
        self.push_remote_snapshot_if_enabled(true);
        Ok(())
    }

    fn wal_telemetry(&self) -> (LatencyPercentiles, StoragePressureLevel, u64, u64) {
        let mut m = self.wal_metrics.lock();
        let pct = m.latency.percentiles();
        let pressure = evaluate_storage_pressure(StoragePressureInputs {
            queue_ratio: (m.uncompacted_ops as f64 / WAL_COMPACTION_THRESHOLD as f64).min(1.0),
            cache_byte_ratio: 0.0,
            wal_p99_us: pct.p99_us,
        });
        (pct, pressure, m.seq, m.compactions)
    }

    fn wal_generation(&self) -> u64 {
        self.wal_metrics.lock().generation
    }

    fn d1_mirror_telemetry(&self) -> D1MirrorTelemetry {
        self.d1_mirror.telemetry()
    }

    fn replay_unresolved_d1_mirrors(&self) -> Result<usize, ServerError> {
        self.d1_mirror.replay_unresolved()
    }

    fn verify_dr_snapshot_roundtrip(&self) -> Result<DrSnapshotVerification, ServerError> {
        let (raw_bytes, accounts_count, tx_outcomes_count) = {
            let guard = self.state.read();
            let raw = serde_json::to_vec(&*guard)
                .map_err(|e| ServerError::Storage(format!("DR serialize failed: {e}")))?;
            (raw, guard.accounts_by_id.len(), guard.tx_outcomes.len())
        };
        let (wal_seq, wal_generation) = {
            let m = self.wal_metrics.lock();
            (m.seq, m.generation)
        };
        // Roundtrip through O(1)-RAM GSTR\x01 block-framed streaming codec with SHA-256 verification
        let mut wire = Vec::new();
        let enc = encode_gstr_stream(raw_bytes.as_slice(), &mut wire, CompressionProfile::Fast)
            .map_err(|e| ServerError::Storage(format!("DR GSTR encode failed: {e}")))?;
        let mut decoded = Vec::with_capacity(raw_bytes.len());
        let dec = decode_gstr_stream(
            wire.as_slice(),
            &mut decoded,
            DecompressionBudget {
                max_output_bytes: 64 * 1024 * 1024,
                max_expansion_ratio: 200.0,
            },
        )
        .map_err(|e| ServerError::Storage(format!("DR GSTR decode failed: {e}")))?;
        let parsed: LedgerState = serde_json::from_slice(&decoded)
            .map_err(|e| ServerError::Storage(format!("DR JSON verify failed: {e}")))?;
        let verified = enc.sha256_hex == dec.sha256_hex
            && decoded == raw_bytes
            && parsed.accounts_by_id.len() == accounts_count
            && parsed.tx_outcomes.len() == tx_outcomes_count;
        let ratio = if wire.is_empty() {
            1.0
        } else {
            raw_bytes.len() as f64 / wire.len() as f64
        };
        Ok(DrSnapshotVerification {
            verified,
            wal_generation,
            wal_seq,
            raw_bytes: raw_bytes.len(),
            compressed_bytes: wire.len(),
            compression_ratio: (ratio * 100.0).round() / 100.0,
            sha256_hex: dec.sha256_hex,
            accounts_count,
            tx_outcomes_count,
            created_at: Utc::now().to_rfc3339(),
        })
    }

    fn find_tx_outcome(&self, tx_id: &str) -> Option<DurableTxOutcome> {
        self.state.read().tx_outcomes.get(tx_id).cloned()
    }

    fn list_tx_outcomes(&self, limit: usize) -> Vec<DurableTxOutcome> {
        let guard = self.state.read();
        guard
            .tx_outcome_order
            .iter()
            .rev()
            .take(limit)
            .filter_map(|id| guard.tx_outcomes.get(id).cloned())
            .collect()
    }

    fn commit_profile_with_tx_outcome(
        &self,
        mut profile: PlayerProfileBundle,
        mut outcome: DurableTxOutcome,
    ) -> Result<(PlayerProfileBundle, DurableTxOutcome), ServerError> {
        self.verify_wal_ready()?;
        let next_wal_seq = self.wal_metrics.lock().seq.saturating_add(1);
        let next_unit_uid = {
            let mut guard = self.state.write();
            if let Some(existing) = guard.tx_outcomes.get(&outcome.tx_id) {
                if existing.payload_sha256 != outcome.payload_sha256 {
                    return Err(ServerError::Conflict(format!(
                        "idempotency payload mismatch for tx '{}'",
                        outcome.tx_id
                    )));
                }
                let current_profile = guard
                    .profiles_by_account
                    .get(&profile.account_id)
                    .cloned()
                    .unwrap_or(profile);
                return Ok((current_profile, existing.clone()));
            }
            profile.revision = profile.revision.saturating_add(1);
            profile.updated_at = Utc::now().to_rfc3339();
            outcome.wal_seq = next_wal_seq;
            outcome.finalized_at = profile.updated_at.clone();

            guard
                .profiles_by_account
                .insert(profile.account_id.clone(), profile.clone());
            guard.tx_outcome_order.push(outcome.tx_id.clone());
            guard
                .tx_outcomes
                .insert(outcome.tx_id.clone(), outcome.clone());
            while guard.tx_outcome_order.len() > MAX_DURABLE_TX_OUTCOMES {
                let oldest = guard.tx_outcome_order.remove(0);
                guard.tx_outcomes.remove(&oldest);
            }
            guard.next_unit_uid
        };
        self.append_wal(&WalOp::CommitProfileWithTxOutcome {
            profile: profile.clone(),
            outcome: outcome.clone(),
            next_unit_uid,
        })?;
        Ok((profile, outcome))
    }

    fn find_promo_code(&self, code: &str) -> Option<PromoCodeRecord> {
        let key = code.trim().to_ascii_uppercase();
        self.state.read().promo_codes.get(&key).cloned()
    }

    fn list_promo_codes(&self) -> Vec<PromoCodeRecord> {
        self.state.read().promo_codes.values().cloned().collect()
    }

    fn upsert_promo_code(
        &self,
        mut promo: PromoCodeRecord,
    ) -> Result<PromoCodeRecord, ServerError> {
        self.verify_wal_ready()?;
        promo.code = normalize_promo_code(&promo.code).map_err(ServerError::Validation)?;
        promo.title = promo.title.trim().to_string();
        promo.description = promo.description.trim().to_string();
        validate_promo_code_record(&promo).map_err(ServerError::Validation)?;

        let saved = {
            let mut guard = self.state.write();
            let now = Utc::now().to_rfc3339();
            if let Some(existing) = guard.promo_codes.get(&promo.code) {
                promo.redemption_count = existing.redemption_count;
                promo.created_at = existing.created_at.clone();
                if promo.created_by.trim().is_empty() {
                    promo.created_by = existing.created_by.clone();
                }
            } else {
                promo.redemption_count = 0;
                if promo.created_at.trim().is_empty() {
                    promo.created_at = now.clone();
                }
            }
            promo.updated_at = now;
            guard.promo_codes.insert(promo.code.clone(), promo.clone());
            promo
        };
        self.append_wal(&WalOp::UpsertPromoCode {
            promo: saved.clone(),
        })?;
        Ok(saved)
    }

    fn commit_promo_redemption(
        &self,
        mut profile: PlayerProfileBundle,
        mut promo: PromoCodeRecord,
        mut outcome: DurableTxOutcome,
    ) -> Result<(PlayerProfileBundle, PromoCodeRecord, DurableTxOutcome), ServerError> {
        self.verify_wal_ready()?;
        let next_wal_seq = self.wal_metrics.lock().seq.saturating_add(1);
        let next_unit_uid = {
            let mut guard = self.state.write();
            if let Some(existing) = guard.tx_outcomes.get(&outcome.tx_id) {
                if existing.payload_sha256 != outcome.payload_sha256 {
                    return Err(ServerError::Conflict(format!(
                        "idempotency payload mismatch for tx '{}'",
                        outcome.tx_id
                    )));
                }
                let current_profile = guard
                    .profiles_by_account
                    .get(&profile.account_id)
                    .cloned()
                    .unwrap_or(profile);
                let current_promo = guard.promo_codes.get(&promo.code).cloned().unwrap_or(promo);
                return Ok((current_profile, current_promo, existing.clone()));
            }
            let Some(live_promo) = guard.promo_codes.get(&promo.code).cloned() else {
                return Err(ServerError::NotFound(
                    "Promo code not found. Double-check the code and try again.".to_string(),
                ));
            };
            if !live_promo.active {
                return Err(ServerError::Validation(
                    "This promo code is no longer active.".to_string(),
                ));
            }
            if let Some(exp_ms) = live_promo.expires_at_ms {
                if Utc::now().timestamp_millis() > exp_ms {
                    return Err(ServerError::Validation(
                        "This promo code has expired.".to_string(),
                    ));
                }
            }
            if let Some(max) = live_promo.max_redemptions {
                if live_promo.redemption_count >= max {
                    return Err(ServerError::Conflict(
                        "This promo code has reached its redemption limit.".to_string(),
                    ));
                }
            }

            let now = Utc::now().to_rfc3339();
            promo = live_promo;
            promo.redemption_count = promo.redemption_count.saturating_add(1);
            promo.updated_at = now.clone();

            profile.revision = profile.revision.saturating_add(1);
            profile.updated_at = now.clone();
            outcome.wal_seq = next_wal_seq;
            outcome.finalized_at = now;

            guard
                .profiles_by_account
                .insert(profile.account_id.clone(), profile.clone());
            guard.promo_codes.insert(promo.code.clone(), promo.clone());
            guard.tx_outcome_order.push(outcome.tx_id.clone());
            guard
                .tx_outcomes
                .insert(outcome.tx_id.clone(), outcome.clone());
            while guard.tx_outcome_order.len() > MAX_DURABLE_TX_OUTCOMES {
                let oldest = guard.tx_outcome_order.remove(0);
                guard.tx_outcomes.remove(&oldest);
            }
            guard.next_unit_uid
        };
        self.append_wal(&WalOp::CommitPromoRedemption {
            profile: Box::new(profile.clone()),
            promo: Box::new(promo.clone()),
            outcome: outcome.clone(),
            next_unit_uid,
        })?;
        Ok((profile, promo, outcome))
    }

    fn load_economic_policy(&self) -> Option<EconomicContainmentPolicy> {
        self.state.read().economic_policy.clone()
    }

    fn save_economic_policy(
        &self,
        policy: EconomicContainmentPolicy,
    ) -> Result<EconomicContainmentPolicy, ServerError> {
        self.verify_wal_ready()?;
        {
            let mut guard = self.state.write();
            guard.economic_policy = Some(policy.clone());
        }
        self.append_wal(&WalOp::SaveEconomicPolicy {
            policy: policy.clone(),
        })?;
        Ok(policy)
    }

    fn create_account(
        &self,
        username: &str,
        password_hash: &str,
    ) -> Result<AccountRecord, ServerError> {
        self.verify_wal_ready()?;
        let lower = username.trim().to_ascii_lowercase();
        let (record, profile, next_uid) = {
            let mut guard = self.state.write();
            if guard.account_id_by_username.contains_key(&lower) {
                return Err(ServerError::Conflict(format!(
                    "account '{username}' already exists"
                )));
            }
            guard.next_user_uid += 1;
            let user_uid = guard.next_user_uid;
            let now = Utc::now().to_rfc3339();
            let account_id = format!("acc_{}", Uuid::new_v4().simple());
            let record = AccountRecord {
                account_id: account_id.clone(),
                user_uid,
                username: username.trim().to_string(),
                password_hash: password_hash.to_string(),
                status: AccountStatus::Active,
                platform_role: PlatformRole::Player,
                session_version: 1,
                containment_reason: None,
                created_at: now.clone(),
                updated_at: now,
            };
            guard
                .account_id_by_username
                .insert(lower, account_id.clone());
            guard
                .accounts_by_id
                .insert(account_id.clone(), record.clone());
            let profile = default_profile_for_account(&record);
            guard
                .profiles_by_account
                .insert(account_id, profile.clone());
            (record, profile, user_uid)
        };
        self.append_wal(&WalOp::UpsertAccount {
            account: record.clone(),
            profile: Some(profile),
            next_user_uid: next_uid,
        })?;
        Ok(record)
    }

    fn find_account_by_username(&self, username: &str) -> Option<AccountRecord> {
        let lower = username.trim().to_ascii_lowercase();
        let guard = self.state.read();
        let id = guard.account_id_by_username.get(&lower)?;
        guard.accounts_by_id.get(id).cloned()
    }

    fn find_account_by_id(&self, account_id: &str) -> Option<AccountRecord> {
        self.state.read().accounts_by_id.get(account_id).cloned()
    }

    fn list_accounts(&self) -> Vec<AccountRecord> {
        self.state.read().accounts_by_id.values().cloned().collect()
    }

    fn set_account_containment(
        &self,
        account_id: &str,
        status: AccountStatus,
        reason: Option<String>,
        bump_session_version: bool,
    ) -> Result<AccountRecord, ServerError> {
        let (updated, next_uid) = {
            let mut guard = self.state.write();
            let acc = guard.accounts_by_id.get_mut(account_id).ok_or_else(|| {
                ServerError::NotFound(format!("account '{account_id}' not found"))
            })?;
            acc.status = status;
            acc.containment_reason = reason;
            if bump_session_version {
                acc.session_version = acc.session_version.saturating_add(1);
            }
            acc.updated_at = Utc::now().to_rfc3339();
            let out = acc.clone();
            if bump_session_version {
                for sess in guard.sessions_by_hash.values_mut() {
                    if sess.account_id == account_id {
                        sess.revoked = true;
                    }
                }
            }
            (out, guard.next_user_uid)
        };
        self.append_wal(&WalOp::UpsertAccount {
            account: updated.clone(),
            profile: None,
            next_user_uid: next_uid,
        })?;
        if bump_session_version {
            self.append_wal(&WalOp::RevokeAllSessions {
                account_id: account_id.to_string(),
                new_session_version: updated.session_version,
            })?;
        }
        Ok(updated)
    }

    fn put_session(&self, session: AuthSession) -> Result<(), ServerError> {
        {
            let mut guard = self.state.write();
            guard
                .sessions_by_hash
                .insert(session.token_hash.clone(), session.clone());
        }
        self.append_wal(&WalOp::PutSession { session })
    }

    fn find_session_by_token_hash(&self, token_hash: &str) -> Option<AuthSession> {
        self.state.read().sessions_by_hash.get(token_hash).cloned()
    }

    fn revoke_session(&self, token_hash: &str) -> Result<(), ServerError> {
        {
            let mut guard = self.state.write();
            if let Some(s) = guard.sessions_by_hash.get_mut(token_hash) {
                s.revoked = true;
            }
        }
        self.append_wal(&WalOp::RevokeSession {
            token_hash: token_hash.to_string(),
        })
    }

    fn revoke_all_sessions_for_account(&self, account_id: &str) -> Result<u64, ServerError> {
        let (count, new_ver) = {
            let mut guard = self.state.write();
            let mut n = 0u64;
            for s in guard.sessions_by_hash.values_mut() {
                if s.account_id == account_id && !s.revoked {
                    s.revoked = true;
                    n += 1;
                }
            }
            let mut ver = 1;
            if let Some(acc) = guard.accounts_by_id.get_mut(account_id) {
                acc.session_version = acc.session_version.saturating_add(1);
                acc.updated_at = Utc::now().to_rfc3339();
                ver = acc.session_version;
            }
            (n, ver)
        };
        self.append_wal(&WalOp::RevokeAllSessions {
            account_id: account_id.to_string(),
            new_session_version: new_ver,
        })?;
        Ok(count)
    }

    fn prune_expired_sessions(&self) -> usize {
        let now = Utc::now();
        let mut guard = self.state.write();
        let before = guard.sessions_by_hash.len();
        let account_versions: BTreeMap<String, u64> = guard
            .accounts_by_id
            .iter()
            .map(|(id, acc)| (id.clone(), acc.session_version))
            .collect();
        guard.sessions_by_hash.retain(|_, sess| {
            if sess.revoked {
                return false;
            }
            if let Some(&ver) = account_versions.get(&sess.account_id) {
                if sess.session_version < ver {
                    return false;
                }
            } else {
                return false;
            }
            if let Ok(exp) = chrono::DateTime::parse_from_rfc3339(&sess.expires_at) {
                if exp < now {
                    return false;
                }
            }
            true
        });
        before.saturating_sub(guard.sessions_by_hash.len())
    }

    fn get_or_init_profile(&self, account_id: &str) -> Result<PlayerProfileBundle, ServerError> {
        let mut created = None;
        let profile = {
            let mut guard = self.state.write();
            if let Some(existing) = guard.profiles_by_account.get(account_id) {
                existing.clone()
            } else {
                let acc = guard
                    .accounts_by_id
                    .get(account_id)
                    .cloned()
                    .ok_or_else(|| {
                        ServerError::NotFound(format!("account '{account_id}' not found"))
                    })?;
                let fresh = default_profile_for_account(&acc);
                guard
                    .profiles_by_account
                    .insert(account_id.to_string(), fresh.clone());
                created = Some((fresh.clone(), guard.next_unit_uid));
                fresh
            }
        };
        if let Some((p, next_unit_uid)) = created {
            self.append_wal(&WalOp::SaveProfile {
                profile: p,
                next_unit_uid,
            })?;
        }
        Ok(profile)
    }

    fn save_profile(
        &self,
        profile: PlayerProfileBundle,
    ) -> Result<PlayerProfileBundle, ServerError> {
        self.save_profile_cas(profile, None)
    }

    fn save_profile_cas(
        &self,
        mut profile: PlayerProfileBundle,
        expected_revision: Option<u64>,
    ) -> Result<PlayerProfileBundle, ServerError> {
        self.verify_wal_ready()?;
        let next_unit_uid = {
            let mut guard = self.state.write();
            if let Some(expected) = expected_revision {
                if let Some(existing) = guard.profiles_by_account.get(&profile.account_id) {
                    if existing.revision != expected {
                        return Err(ServerError::Conflict(format!(
                            "profile revision conflict (expected {}, current {})",
                            expected, existing.revision
                        )));
                    }
                }
            }
            profile.revision = profile.revision.saturating_add(1);
            profile.updated_at = Utc::now().to_rfc3339();
            guard
                .profiles_by_account
                .insert(profile.account_id.clone(), profile.clone());
            guard.next_unit_uid
        };
        self.append_wal(&WalOp::SaveProfile {
            profile: profile.clone(),
            next_unit_uid,
        })?;
        Ok(profile)
    }

    fn create_character(
        &self,
        account_id: &str,
        nickname: &str,
        hero_id: &str,
        second_class_id: &str,
        unit_class: u8,
        client_uid: Option<String>,
    ) -> Result<CharacterUnit, ServerError> {
        let (unit, updated_profile, next_unit_uid) = {
            let mut guard = self.state.write();
            let acc = guard
                .accounts_by_id
                .get(account_id)
                .cloned()
                .ok_or_else(|| ServerError::NotFound("account not found".to_string()))?;

            if let Some(existing_profile) = guard.profiles_by_account.get(account_id) {
                if existing_profile.characters.len() >= MAX_CHARACTER_SLOTS {
                    return Err(ServerError::Validation(format!(
                        "maximum character roster limit ({MAX_CHARACTER_SLOTS}) reached"
                    )));
                }
                if existing_profile
                    .characters
                    .iter()
                    .any(|c| c.nickname.eq_ignore_ascii_case(nickname))
                {
                    return Err(ServerError::Conflict(format!(
                        "character nickname '{nickname}' already exists in your roster"
                    )));
                }
            }

            guard.next_unit_uid += 1;
            let unit_uid = guard.next_unit_uid;
            let now = Utc::now().to_rfc3339();
            let unit = CharacterUnit {
                unit_uid,
                owner_user_uid: acc.user_uid,
                account_id: acc.account_id.clone(),
                client_uid: client_uid.unwrap_or_else(|| format!("char_{unit_uid}")),
                hero_id: hero_id.to_string(),
                second_class_id: second_class_id.to_string(),
                unit_class,
                nickname: nickname.to_string(),
                level: PVP_START_LEVEL,
                exp: 0,
                ed: DEFAULT_STARTING_ED,
                base_hp: 9_800,
                total_hp: 9_800,
                last_map_id: 20_000,
                last_world_slug: "ruben_village".to_string(),
                created_at: now.clone(),
            };

            let profile = guard
                .profiles_by_account
                .entry(account_id.to_string())
                .or_insert_with(|| default_profile_for_account(&acc));
            profile.characters.push(unit.clone());
            if profile.selected_unit_uid.is_none() {
                profile.selected_unit_uid = Some(unit.unit_uid);
                profile.selected_client_uid = Some(unit.client_uid.clone());
            }
            profile.revision = profile.revision.saturating_add(1);
            profile.updated_at = now;
            (unit, profile.clone(), unit_uid)
        };
        self.append_wal(&WalOp::SaveProfile {
            profile: updated_profile,
            next_unit_uid,
        })?;
        Ok(unit)
    }

    fn delete_character(&self, account_id: &str, unit_uid: i64) -> Result<bool, ServerError> {
        let updated = {
            let mut guard = self.state.write();
            let next_uid = guard.next_unit_uid;
            let Some(profile) = guard.profiles_by_account.get_mut(account_id) else {
                return Ok(false);
            };
            let before = profile.characters.len();
            profile.characters.retain(|c| c.unit_uid != unit_uid);
            let did_remove = profile.characters.len() != before;
            if did_remove {
                if profile.selected_unit_uid == Some(unit_uid) {
                    profile.selected_unit_uid = profile.characters.first().map(|c| c.unit_uid);
                    profile.selected_client_uid =
                        profile.characters.first().map(|c| c.client_uid.clone());
                }
                profile.revision = profile.revision.saturating_add(1);
                profile.updated_at = Utc::now().to_rfc3339();
                Some((profile.clone(), next_uid))
            } else {
                None
            }
        };
        if let Some((profile, next_unit_uid)) = updated {
            self.append_wal(&WalOp::SaveProfile {
                profile,
                next_unit_uid,
            })?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn select_character(
        &self,
        account_id: &str,
        unit_uid: i64,
    ) -> Result<CharacterUnit, ServerError> {
        let (unit, updated_profile, next_unit_uid) = {
            let mut guard = self.state.write();
            let next_uid = guard.next_unit_uid;
            let profile = guard
                .profiles_by_account
                .get_mut(account_id)
                .ok_or_else(|| ServerError::NotFound("profile not found".to_string()))?;
            let found = profile
                .characters
                .iter()
                .find(|c| c.unit_uid == unit_uid)
                .cloned()
                .ok_or_else(|| ServerError::NotFound(format!("unit {unit_uid} not found")))?;
            profile.selected_unit_uid = Some(found.unit_uid);
            profile.selected_client_uid = Some(found.client_uid.clone());
            profile.revision = profile.revision.saturating_add(1);
            profile.updated_at = Utc::now().to_rfc3339();
            (found, profile.clone(), next_uid)
        };
        self.append_wal(&WalOp::SaveProfile {
            profile: updated_profile,
            next_unit_uid,
        })?;
        Ok(unit)
    }

    fn list_guilds(&self) -> Vec<GuildRecord> {
        self.state.read().guilds_by_id.values().cloned().collect()
    }

    fn get_guild(&self, guild_id: &str) -> Option<GuildRecord> {
        self.state.read().guilds_by_id.get(guild_id).cloned()
    }

    fn find_guild_for_account(&self, account_id: &str) -> Option<GuildRecord> {
        self.state
            .read()
            .guilds_by_id
            .values()
            .find(|g| g.members.iter().any(|m| m.account_id == account_id))
            .cloned()
    }

    fn upsert_guild(&self, mut guild: GuildRecord) -> Result<GuildRecord, ServerError> {
        guild.updated_at = Utc::now().to_rfc3339();
        {
            let mut guard = self.state.write();
            guard
                .guilds_by_id
                .insert(guild.guild_id.clone(), guild.clone());
        }
        self.append_wal(&WalOp::UpsertGuild {
            guild: guild.clone(),
        })?;
        Ok(guild)
    }

    fn delete_guild(&self, guild_id: &str) -> Result<bool, ServerError> {
        let removed = self.state.write().guilds_by_id.remove(guild_id).is_some();
        if removed {
            self.append_wal(&WalOp::DeleteGuild {
                guild_id: guild_id.to_string(),
            })?;
        }
        Ok(removed)
    }

    fn list_sparring_rooms(&self) -> Vec<SparringRoomRecord> {
        self.state
            .read()
            .sparring_rooms_by_id
            .values()
            .cloned()
            .collect()
    }

    fn get_sparring_room(&self, room_id: &str) -> Option<SparringRoomRecord> {
        self.state.read().sparring_rooms_by_id.get(room_id).cloned()
    }

    fn upsert_sparring_room(
        &self,
        mut room: SparringRoomRecord,
    ) -> Result<SparringRoomRecord, ServerError> {
        room.updated_at = Utc::now().to_rfc3339();
        {
            let mut guard = self.state.write();
            guard
                .sparring_rooms_by_id
                .insert(room.room_id.clone(), room.clone());
        }
        self.append_wal(&WalOp::UpsertSparringRoom { room: room.clone() })?;
        Ok(room)
    }

    fn delete_sparring_room(&self, room_id: &str) -> Result<bool, ServerError> {
        let removed = self
            .state
            .write()
            .sparring_rooms_by_id
            .remove(room_id)
            .is_some();
        if removed {
            self.append_wal(&WalOp::DeleteSparringRoom {
                room_id: room_id.to_string(),
            })?;
        }
        Ok(removed)
    }

    fn enqueue_outbox(&self, topic: &str, payload: Value) -> Result<OutboxEvent, ServerError> {
        let ev = OutboxEvent {
            event_id: format!("out_{}", Uuid::new_v4().simple()),
            topic: topic.to_string(),
            payload,
            attempts: 0,
            dispatched: false,
            created_at: Utc::now().to_rfc3339(),
        };
        {
            let mut guard = self.state.write();
            guard.outbox.push(ev.clone());
            if guard.outbox.len() > MAX_OUTBOX_EVENTS {
                let drop_count = guard.outbox.len() - MAX_OUTBOX_EVENTS;
                guard.outbox.drain(..drop_count);
            }
        }
        Ok(ev)
    }

    fn pending_outbox(&self, limit: usize) -> Vec<OutboxEvent> {
        self.state
            .read()
            .outbox
            .iter()
            .filter(|e| !e.dispatched)
            .take(limit)
            .cloned()
            .collect()
    }

    fn mark_outbox_dispatched(&self, event_id: &str) -> Result<(), ServerError> {
        let mut guard = self.state.write();
        if let Some(ev) = guard.outbox.iter_mut().find(|e| e.event_id == event_id) {
            ev.dispatched = true;
            ev.attempts = ev.attempts.saturating_add(1);
        }
        Ok(())
    }

    fn record_audit(&self, event: SecurityAuditEvent) -> Result<(), ServerError> {
        let mut guard = self.state.write();
        guard.audits.push(event);
        if guard.audits.len() > MAX_RECENT_AUDITS {
            let overflow = guard.audits.len() - MAX_RECENT_AUDITS;
            guard.audits.drain(..overflow);
        }
        Ok(())
    }

    fn list_recent_audits(&self, limit: usize) -> Vec<SecurityAuditEvent> {
        let guard = self.state.read();
        guard.audits.iter().rev().take(limit).cloned().collect()
    }

    fn record_chat_message(&self, record: ChatMessageRecord) -> Result<(), ServerError> {
        self.verify_wal_ready()?;
        {
            let mut guard = self.state.write();
            guard.chat_logs.push(record.clone());
            if guard.chat_logs.len() > MAX_CHAT_LOGS {
                let overflow = guard.chat_logs.len() - MAX_CHAT_LOGS;
                guard.chat_logs.drain(..overflow);
            }
        }
        self.append_wal(&WalOp::RecordChatMessage {
            record: record.clone(),
        })?;
        if let Some(ref bridge) = self.remote_sync {
            bridge.push_chat_log(record);
        }
        Ok(())
    }

    fn list_recent_chat_logs(
        &self,
        world_slug: Option<&str>,
        channel: Option<&str>,
        limit: usize,
    ) -> Vec<ChatMessageRecord> {
        let capped = limit.clamp(1, 500);
        let guard = self.state.read();
        guard
            .chat_logs
            .iter()
            .rev()
            .filter(|m| {
                world_slug
                    .map(|w| m.world_slug.eq_ignore_ascii_case(w))
                    .unwrap_or(true)
                    && channel
                        .map(|c| m.channel.eq_ignore_ascii_case(c))
                        .unwrap_or(true)
            })
            .take(capped)
            .cloned()
            .collect()
    }

    fn load_telemetry_rollups(&self) -> Vec<DailyTelemetryRollup> {
        self.state.read().telemetry_days.values().cloned().collect()
    }

    fn save_telemetry_rollup(&self, rollup: DailyTelemetryRollup) -> Result<(), ServerError> {
        self.verify_wal_ready()?;
        {
            let mut guard = self.state.write();
            guard
                .telemetry_days
                .insert(rollup.day_utc.clone(), rollup.clone());
            while guard.telemetry_days.len() > MAX_ROLLING_TELEMETRY_DAYS {
                if let Some(oldest) = guard.telemetry_days.keys().next().cloned() {
                    guard.telemetry_days.remove(&oldest);
                } else {
                    break;
                }
            }
        }
        self.append_wal(&WalOp::UpsertTelemetryRollup { rollup })?;
        Ok(())
    }

    fn ship_telemetry_sink_event(&self, event: TelemetrySinkEvent) {
        if let Some(ref bridge) = self.remote_sync {
            bridge.push_telemetry_event(event);
        }
    }
}

#[cfg(test)]
mod zenith_resilience_tests {
    use super::*;

    #[test]
    fn prune_expired_sessions_reaps_expired_revoked_and_superseded() {
        let ledger = HybridGameLedger::in_memory();
        let acc = ledger.create_account("prunetester", "hash").expect("acc");
        let now = Utc::now();
        let make_sess =
            |hash: &str, exp: chrono::DateTime<Utc>, revoked: bool, ver: u64| AuthSession {
                session_id: format!("ses_{hash}"),
                token_hash: hash.to_string(),
                account_id: acc.account_id.clone(),
                user_uid: acc.user_uid,
                username: acc.username.clone(),
                platform_role: acc.platform_role,
                session_version: ver,
                created_at: now.to_rfc3339(),
                expires_at: exp.to_rfc3339(),
                revoked,
            };
        ledger
            .put_session(make_sess(
                "tok_active",
                now + chrono::Duration::hours(24),
                false,
                acc.session_version,
            ))
            .expect("active");
        ledger
            .put_session(make_sess(
                "tok_expired",
                now - chrono::Duration::hours(1),
                false,
                acc.session_version,
            ))
            .expect("expired");
        ledger
            .put_session(make_sess(
                "tok_revoked",
                now + chrono::Duration::hours(24),
                true,
                acc.session_version,
            ))
            .expect("revoked");
        ledger
            .put_session(make_sess(
                "tok_superseded",
                now + chrono::Duration::hours(24),
                false,
                0,
            ))
            .expect("superseded");

        let reaped = ledger.prune_expired_sessions();
        assert_eq!(reaped, 3);
        assert!(ledger.find_session_by_token_hash("tok_active").is_some());
        assert!(ledger.find_session_by_token_hash("tok_expired").is_none());
        assert!(ledger.find_session_by_token_hash("tok_revoked").is_none());
        assert!(ledger
            .find_session_by_token_hash("tok_superseded")
            .is_none());
    }
}
