// [LAYER: INFRASTRUCTURE]
//! Hybrid `IAssetObjectStore` mirroring GALXAI `ADR-0004` & `ADR-0014` `R2ObjectStore`:
//! - Strict private `ARTIFACTS` vs public `PUBLIC_ASSETS` isolation
//! - 16-shard lock-striped `ShardedLruCache` with dual entry & byte budgets
//! - Conditional `put_if_absent` (`If-None-Match: *`) for immutable sequenced event segments
//! - SHA-256 verified `MatchResultManifest` persistence with `adaptive_codec` compression & bomb guard
//! - `IoCycleGuard`-bounded orphan `.tmp.*` & tombstone sweeper.

use std::collections::HashMap;
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use crate::domain::error::ServerError;
use crate::domain::interfaces::IAssetObjectStore;
use crate::domain::partition_lanes::{
    AssetCompressionStats, MatchEventSegment, MatchResultManifest,
};
use crate::domain::types::AssetBucketClass;
use crate::plumbing::adaptive_codec::{
    compress_adaptive, decompress_adaptive, CompressionProfile, DecompressionBudget,
};
use crate::plumbing::crypto::sha256_hex;
use crate::plumbing::io_loop_guard::IoCycleGuard;
use crate::plumbing::sharded_lru::{ShardedLruCache, ShardedLruStats};
use crate::plumbing::sync::SharedState;

type StoredAssetBlob = (Vec<u8>, String, String);

pub struct HybridAssetStore {
    private_cache: ShardedLruCache<StoredAssetBlob>,
    public_cache: ShardedLruCache<StoredAssetBlob>,
    /// Index of immutable event segment keys per `realm:match_id` (`ADR-0004`)
    match_segments_index: SharedState<HashMap<String, Vec<(u64, String)>>>,
    public_assets_dir: Option<PathBuf>,
    single_flight_read_hits: AtomicU64,
    conditional_puts_accepted: AtomicU64,
    conditional_puts_conflict: AtomicU64,
    raw_bytes_stored: AtomicU64,
    compressed_bytes_stored: AtomicU64,
}

impl std::fmt::Debug for HybridAssetStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HybridAssetStore")
            .field("public_assets_dir", &self.public_assets_dir)
            .field("public_stats", &self.public_cache.stats())
            .finish()
    }
}

impl HybridAssetStore {
    pub fn new(public_assets_dir: Option<PathBuf>) -> Self {
        Self {
            private_cache: ShardedLruCache::new(16, 2_048, 32 * 1024 * 1024),
            public_cache: ShardedLruCache::new(16, 2_048, 64 * 1024 * 1024),
            match_segments_index: SharedState::default(),
            public_assets_dir,
            single_flight_read_hits: AtomicU64::new(0),
            conditional_puts_accepted: AtomicU64::new(0),
            conditional_puts_conflict: AtomicU64::new(0),
            raw_bytes_stored: AtomicU64::new(0),
            compressed_bytes_stored: AtomicU64::new(0),
        }
    }

    fn sanitize_rel_path(key: &str) -> Result<PathBuf, ServerError> {
        let trimmed = key.trim_start_matches('/');
        if trimmed.is_empty() || trimmed.len() > 512 {
            return Err(ServerError::Validation("invalid asset key".to_string()));
        }
        let mut clean = PathBuf::new();
        for comp in Path::new(trimmed).components() {
            match comp {
                Component::Normal(seg) => clean.push(seg),
                _ => {
                    return Err(ServerError::Validation(
                        "path traversal is forbidden in asset keys".to_string(),
                    ))
                }
            }
        }
        Ok(clean)
    }

    fn infer_mime(path: &Path) -> &'static str {
        match path
            .extension()
            .and_then(|s| s.to_str())
            .map(|s| s.to_ascii_lowercase())
            .as_deref()
        {
            Some("glb") => "model/gltf-binary",
            Some("gltf") => "model/gltf+json",
            Some("json") => "application/json",
            Some("wasm") => "application/wasm",
            Some("webp") => "image/webp",
            Some("png") => "image/png",
            Some("jpg") | Some("jpeg") => "image/jpeg",
            Some("mp3") => "audio/mpeg",
            Some("ogg") => "audio/ogg",
            Some("wav") => "audio/wav",
            _ => "application/octet-stream",
        }
    }
}

impl IAssetObjectStore for HybridAssetStore {
    fn backend_label(&self) -> &'static str {
        if self.public_assets_dir.is_some() {
            "hybrid-r2-16shard-lru-staging"
        } else {
            "memory-r2-16shard-lru"
        }
    }

    fn put_bytes(
        &self,
        bucket: AssetBucketClass,
        key: &str,
        bytes: &[u8],
        content_type: &str,
    ) -> Result<String, ServerError> {
        let clean = Self::sanitize_rel_path(key)?;
        let normalized = clean.to_string_lossy().replace('\\', "/");
        let etag = format!("\"{}\"", sha256_hex(bytes));
        let stored_bytes = if bucket == AssetBucketClass::PrivateArtifacts {
            let enc = compress_adaptive(bytes, CompressionProfile::Fast);
            self.raw_bytes_stored
                .fetch_add(bytes.len() as u64, Ordering::Relaxed);
            self.compressed_bytes_stored
                .fetch_add(enc.len() as u64, Ordering::Relaxed);
            enc
        } else {
            self.raw_bytes_stored
                .fetch_add(bytes.len() as u64, Ordering::Relaxed);
            self.compressed_bytes_stored
                .fetch_add(bytes.len() as u64, Ordering::Relaxed);
            bytes.to_vec()
        };
        let target = match bucket {
            AssetBucketClass::PrivateArtifacts => &self.private_cache,
            AssetBucketClass::PublicAssets => &self.public_cache,
        };
        let _ = target.insert(
            normalized,
            (stored_bytes.clone(), content_type.to_string(), etag.clone()),
            stored_bytes.len().max(1),
        );
        Ok(etag)
    }

    fn get_bytes(
        &self,
        bucket: AssetBucketClass,
        key: &str,
    ) -> Result<Option<(Vec<u8>, String, String)>, ServerError> {
        let clean = Self::sanitize_rel_path(key)?;
        let normalized = clean.to_string_lossy().replace('\\', "/");
        let target = match bucket {
            AssetBucketClass::PrivateArtifacts => &self.private_cache,
            AssetBucketClass::PublicAssets => &self.public_cache,
        };
        if let Some((stored, mime, etag)) = target.get(&normalized) {
            if bucket == AssetBucketClass::PrivateArtifacts {
                let raw = decompress_adaptive(&stored, DecompressionBudget::default())
                    .map_err(|e| ServerError::Storage(format!("artifact decode error: {e}")))?;
                return Ok(Some((raw, mime, etag)));
            }
            return Ok(Some((stored, mime, etag)));
        }

        if bucket == AssetBucketClass::PublicAssets {
            if let Some(ref base_dir) = self.public_assets_dir {
                let candidate = base_dir.join(&clean);
                if candidate.is_file() {
                    let bytes = fs::read(&candidate).map_err(|e| {
                        ServerError::Storage(format!("failed reading staged asset: {e}"))
                    })?;
                    let etag = format!("\"{}\"", sha256_hex(&bytes));
                    let mime = Self::infer_mime(&candidate).to_string();
                    self.single_flight_read_hits.fetch_add(1, Ordering::Relaxed);
                    let _ = target.insert(
                        normalized,
                        (bytes.clone(), mime.clone(), etag.clone()),
                        bytes.len().max(1),
                    );
                    return Ok(Some((bytes, mime, etag)));
                }
            }
        }
        Ok(None)
    }

    fn put_if_absent(
        &self,
        bucket: AssetBucketClass,
        key: &str,
        bytes: &[u8],
        content_type: &str,
    ) -> Result<bool, ServerError> {
        let clean = Self::sanitize_rel_path(key)?;
        let normalized = clean.to_string_lossy().replace('\\', "/");
        let target = match bucket {
            AssetBucketClass::PrivateArtifacts => &self.private_cache,
            AssetBucketClass::PublicAssets => &self.public_cache,
        };
        if target.get(&normalized).is_some() {
            self.conditional_puts_conflict
                .fetch_add(1, Ordering::Relaxed);
            return Ok(false);
        }
        let _ = self.put_bytes(bucket, &normalized, bytes, content_type)?;
        self.conditional_puts_accepted
            .fetch_add(1, Ordering::Relaxed);
        Ok(true)
    }

    fn append_match_event_segment(
        &self,
        realm: &str,
        match_id: &str,
        segment: MatchEventSegment,
    ) -> Result<String, ServerError> {
        let key = format!(
            "realms/{realm}/matches/{match_id}/events/{:06}.json",
            segment.seq
        );
        let bytes = serde_json::to_vec(&segment)
            .map_err(|e| ServerError::Storage(format!("serialize event segment failed: {e}")))?;
        let inserted = self.put_if_absent(
            AssetBucketClass::PrivateArtifacts,
            &key,
            &bytes,
            "application/json",
        )?;
        if !inserted {
            return Err(ServerError::Conflict(format!(
                "immutable event segment '{key}' already exists"
            )));
        }
        let idx_key = format!("{realm}:{match_id}");
        let mut idx = self.match_segments_index.write();
        let list = idx.entry(idx_key).or_default();
        list.push((segment.seq, key.clone()));
        list.sort_by_key(|(s, _)| *s);
        Ok(key)
    }

    fn list_match_event_segments(
        &self,
        realm: &str,
        match_id: &str,
        after_seq: u64,
    ) -> Vec<MatchEventSegment> {
        let idx_key = format!("{realm}:{match_id}");
        let keys: Vec<String> = {
            let idx = self.match_segments_index.read();
            idx.get(&idx_key)
                .map(|list| {
                    list.iter()
                        .filter(|(s, _)| *s > after_seq)
                        .map(|(_, k)| k.clone())
                        .collect()
                })
                .unwrap_or_default()
        };
        let mut out = Vec::with_capacity(keys.len());
        for k in keys {
            if let Ok(Some((raw, _, _))) = self.get_bytes(AssetBucketClass::PrivateArtifacts, &k) {
                if let Ok(seg) = serde_json::from_slice::<MatchEventSegment>(&raw) {
                    out.push(seg);
                }
            }
        }
        out
    }

    fn store_match_result_and_manifest(
        &self,
        manifest: MatchResultManifest,
    ) -> Result<String, ServerError> {
        let res_key = format!(
            "realms/{}/matches/{}/result.json",
            manifest.realm, manifest.match_id
        );
        let man_key = format!(
            "realms/{}/matches/{}/manifest.json",
            manifest.realm, manifest.match_id
        );
        let result_bytes = serde_json::to_vec(&manifest.result)
            .map_err(|e| ServerError::Storage(format!("serialize match result failed: {e}")))?;
        let computed_sha = sha256_hex(&result_bytes);
        if manifest.result_checksum_sha256 != computed_sha {
            return Err(ServerError::Validation(format!(
                "manifest result_checksum_sha256 mismatch (expected {computed_sha})"
            )));
        }
        let _ = self.put_bytes(
            AssetBucketClass::PrivateArtifacts,
            &res_key,
            &result_bytes,
            "application/json",
        )?;
        let man_bytes = serde_json::to_vec(&manifest)
            .map_err(|e| ServerError::Storage(format!("serialize match manifest failed: {e}")))?;
        let _ = self.put_bytes(
            AssetBucketClass::PrivateArtifacts,
            &man_key,
            &man_bytes,
            "application/json",
        )?;
        Ok(man_key)
    }

    fn load_match_manifest(&self, realm: &str, match_id: &str) -> Option<MatchResultManifest> {
        let man_key = format!("realms/{realm}/matches/{match_id}/manifest.json");
        let (raw, _, _) = self
            .get_bytes(AssetBucketClass::PrivateArtifacts, &man_key)
            .ok()??;
        serde_json::from_slice(&raw).ok()
    }

    fn cache_stats(&self) -> ShardedLruStats {
        self.public_cache.stats()
    }

    fn compression_stats(&self) -> AssetCompressionStats {
        AssetCompressionStats {
            single_flight_read_hits: self.single_flight_read_hits.load(Ordering::Relaxed),
            conditional_puts_accepted: self.conditional_puts_accepted.load(Ordering::Relaxed),
            conditional_puts_conflict: self.conditional_puts_conflict.load(Ordering::Relaxed),
            raw_bytes_stored: self.raw_bytes_stored.load(Ordering::Relaxed),
            compressed_bytes_stored: self.compressed_bytes_stored.load(Ordering::Relaxed),
        }
    }

    fn sweep_stale_metadata_and_orphans(&self, guard: &mut IoCycleGuard) -> usize {
        let mut reclaimed = self.public_cache.sweep_tombstones();
        reclaimed += self.private_cache.sweep_tombstones();
        if let Some(ref base_dir) = self.public_assets_dir {
            if let Ok(entries) = fs::read_dir(base_dir) {
                for entry in entries.flatten() {
                    if guard.try_record_read(64).is_err() {
                        break;
                    }
                    let name = entry.file_name();
                    let name_str = name.to_string_lossy();
                    if name_str.contains(".tmp.") && entry.path().is_file() {
                        if guard.try_record_write(64, 64).is_err() {
                            break;
                        }
                        if fs::remove_file(entry.path()).is_ok() {
                            reclaimed += 1;
                            let _ = guard.try_record_progress(true);
                        }
                    }
                }
            }
        }
        reclaimed
    }
}
