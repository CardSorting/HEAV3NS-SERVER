// [LAYER: PLUMBING]
//! Adaptive Compression, Decompression Bomb Protection, Entropy Pre-Screener, and
//! O(1)-RAM `GSTR\x01` 64 KiB Block-Framed Streaming Codec (mirrors GALXAI `ADR-0014` `adaptive_codec.rs`).
//! Leaf layer: 100% stateless, zero upward imports.

use std::io::{Read, Write};

use flate2::read::DeflateDecoder;
use flate2::write::DeflateEncoder;
use flate2::Compression;
use sha2::{Digest, Sha256};

use crate::plumbing::crypto::crc32_ieee;

const MAGIC_ADAPTIVE: &[u8; 5] = b"H3AC\x01";
const MAGIC_GSTR: &[u8; 5] = b"GSTR\x01";
const GSTR_BLOCK_SIZE: usize = 64 * 1024;
const FLAG_RAW: u8 = 0;
const FLAG_DEFLATE: u8 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompressionProfile {
    Fast,
    Balanced,
    HighRatio,
}

impl CompressionProfile {
    fn flate_level(self) -> Compression {
        match self {
            Self::Fast => Compression::fast(),
            Self::Balanced => Compression::default(),
            Self::HighRatio => Compression::best(),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct DecompressionBudget {
    pub max_output_bytes: usize,
    pub max_expansion_ratio: f64,
}

impl Default for DecompressionBudget {
    fn default() -> Self {
        Self {
            max_output_bytes: 16 * 1024 * 1024, // 16 MiB hard cap
            max_expansion_ratio: 100.0,         // Reject >100x expansion bombs fail-closed
        }
    }
}

/// O(1) sampled Shannon entropy pre-screener (`ADR-0014`).
/// Skips compression CPU burn on AES-GCM ciphertexts, `.webp`, `.glb`, `.ogg`, or tiny payloads.
pub fn is_likely_incompressible(bytes: &[u8]) -> bool {
    if bytes.len() < 128 {
        return true;
    }
    let sample_len = bytes.len().min(2048);
    let mut freq = [0u32; 256];
    for &b in &bytes[..sample_len] {
        freq[usize::from(b)] += 1;
    }
    let n = sample_len as f64;
    let mut entropy = 0.0f64;
    for &c in &freq {
        if c > 0 {
            let p = f64::from(c) / n;
            entropy -= p * p.log2();
        }
    }
    entropy >= 7.5
}

/// Compresses `data` adaptively: skips deflate when incompressible or when deflate fails to shrink.
/// Wire format: `H3AC\x01` (5B) | `flag` (1B: 0=raw, 1=deflate) | `orig_len` (4B LE) | `crc32` (4B LE) | payload.
pub fn compress_adaptive(data: &[u8], profile: CompressionProfile) -> Vec<u8> {
    let orig_len = data.len() as u32;
    let crc = crc32_ieee(data);
    let (flag, payload): (u8, Vec<u8>) = if is_likely_incompressible(data) {
        (FLAG_RAW, data.to_vec())
    } else {
        let mut enc = DeflateEncoder::new(Vec::new(), profile.flate_level());
        if enc.write_all(data).is_ok() {
            match enc.finish() {
                Ok(comp) if comp.len() + 8 < data.len() => (FLAG_DEFLATE, comp),
                _ => (FLAG_RAW, data.to_vec()),
            }
        } else {
            (FLAG_RAW, data.to_vec())
        }
    };

    let mut out = Vec::with_capacity(14 + payload.len());
    out.extend_from_slice(MAGIC_ADAPTIVE);
    out.push(flag);
    out.extend_from_slice(&orig_len.to_le_bytes());
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(&payload);
    out
}

/// Decompresses an `H3AC\x01` buffer enforcing strict `DecompressionBudget` bomb limits and IEEE CRC32.
pub fn decompress_adaptive(encoded: &[u8], budget: DecompressionBudget) -> Result<Vec<u8>, String> {
    if encoded.len() < 14 || &encoded[..5] != MAGIC_ADAPTIVE {
        return Err("invalid H3AC adaptive codec header".to_string());
    }
    let flag = encoded[5];
    let expected_len = u32::from_le_bytes(encoded[6..10].try_into().unwrap()) as usize;
    let expected_crc = u32::from_le_bytes(encoded[10..14].try_into().unwrap());
    let payload = &encoded[14..];

    if expected_len > budget.max_output_bytes {
        return Err(format!(
            "decompression bomb guard: declared output {expected_len} exceeds max_output_bytes {}",
            budget.max_output_bytes
        ));
    }
    let compressed_denom = payload.len().max(1) as f64;
    let declared_ratio = expected_len as f64 / compressed_denom;
    if flag == FLAG_DEFLATE && declared_ratio > budget.max_expansion_ratio {
        return Err(format!(
            "decompression bomb guard: expansion ratio {declared_ratio:.1}x exceeds limit {:.1}x",
            budget.max_expansion_ratio
        ));
    }

    let raw = match flag {
        FLAG_RAW => {
            if payload.len() != expected_len {
                return Err("raw adaptive payload length mismatch".to_string());
            }
            payload.to_vec()
        }
        FLAG_DEFLATE => {
            let max_allowed = budget.max_output_bytes.min(
                ((payload.len().max(1) as f64) * budget.max_expansion_ratio).ceil() as usize + 1,
            );
            let mut dec = DeflateDecoder::new(payload).take((max_allowed + 1) as u64);
            let mut buf = Vec::with_capacity(expected_len.min(64 * 1024));
            dec.read_to_end(&mut buf)
                .map_err(|e| format!("deflate decode error: {e}"))?;
            if buf.len() > max_allowed || buf.len() > budget.max_output_bytes {
                return Err("decompression bomb guard: actual stream exceeded budget".to_string());
            }
            if buf.len() != expected_len {
                return Err(format!(
                    "decompressed length mismatch (expected {expected_len}, got {})",
                    buf.len()
                ));
            }
            buf
        }
        other => return Err(format!("unsupported adaptive codec flag {other}")),
    };

    let actual_crc = crc32_ieee(&raw);
    if actual_crc != expected_crc {
        return Err(format!(
            "adaptive codec CRC32 mismatch (expected {expected_crc:08x}, got {actual_crc:08x})"
        ));
    }
    Ok(raw)
}

#[derive(Debug, Clone)]
pub struct StreamCodecSummary {
    pub raw_bytes: u64,
    pub wire_bytes: u64,
    pub blocks: u32,
    pub sha256_hex: String,
}

/// O(1)-RAM `GSTR\x01` 64 KiB block-framed streaming encoder with per-block CRC32 & end-to-end SHA-256.
pub fn encode_gstr_stream<R: Read, W: Write>(
    mut reader: R,
    mut writer: W,
    profile: CompressionProfile,
) -> Result<StreamCodecSummary, String> {
    writer
        .write_all(MAGIC_GSTR)
        .map_err(|e| format!("gstr write header failed: {e}"))?;
    let mut wire_bytes = MAGIC_GSTR.len() as u64;
    let mut raw_bytes = 0u64;
    let mut blocks = 0u32;
    let mut hasher = Sha256::new();
    let mut chunk_buf = vec![0u8; GSTR_BLOCK_SIZE];

    loop {
        let mut filled = 0usize;
        while filled < GSTR_BLOCK_SIZE {
            let n = reader
                .read(&mut chunk_buf[filled..])
                .map_err(|e| format!("gstr read failed: {e}"))?;
            if n == 0 {
                break;
            }
            filled += n;
        }
        if filled == 0 {
            break;
        }
        let slice = &chunk_buf[..filled];
        hasher.update(slice);
        raw_bytes += filled as u64;
        blocks += 1;

        let encoded_block = compress_adaptive(slice, profile);
        let block_len = encoded_block.len() as u32;
        writer
            .write_all(&block_len.to_le_bytes())
            .map_err(|e| format!("gstr write block len failed: {e}"))?;
        writer
            .write_all(&encoded_block)
            .map_err(|e| format!("gstr write block failed: {e}"))?;
        wire_bytes += 4 + encoded_block.len() as u64;
    }

    // Terminal zero-length sentinel + 32-byte raw SHA-256 trailer
    writer
        .write_all(&0u32.to_le_bytes())
        .map_err(|e| format!("gstr write EOF sentinel failed: {e}"))?;
    let digest = hasher.finalize();
    writer
        .write_all(&digest)
        .map_err(|e| format!("gstr write sha256 trailer failed: {e}"))?;
    wire_bytes += 4 + 32;

    Ok(StreamCodecSummary {
        raw_bytes,
        wire_bytes,
        blocks,
        sha256_hex: hex::encode(digest),
    })
}

/// O(1)-RAM `GSTR\x01` streaming decoder enforcing `DecompressionBudget`, per-block CRC32, and final SHA-256.
pub fn decode_gstr_stream<R: Read, W: Write>(
    mut reader: R,
    mut writer: W,
    budget: DecompressionBudget,
) -> Result<StreamCodecSummary, String> {
    let mut magic = [0u8; 5];
    reader
        .read_exact(&mut magic)
        .map_err(|e| format!("gstr read header failed: {e}"))?;
    if &magic != MAGIC_GSTR {
        return Err("invalid GSTR\\x01 stream magic".to_string());
    }
    let mut wire_bytes = 5u64;
    let mut raw_bytes = 0u64;
    let mut blocks = 0u32;
    let mut hasher = Sha256::new();

    loop {
        let mut len_buf = [0u8; 4];
        reader
            .read_exact(&mut len_buf)
            .map_err(|e| format!("gstr read block len failed: {e}"))?;
        wire_bytes += 4;
        let block_len = u32::from_le_bytes(len_buf) as usize;
        if block_len == 0 {
            break;
        }
        if block_len > GSTR_BLOCK_SIZE + 1024 {
            return Err(format!(
                "gstr block length {block_len} exceeds safe frame limit"
            ));
        }
        let mut frame = vec![0u8; block_len];
        reader
            .read_exact(&mut frame)
            .map_err(|e| format!("gstr read block frame failed: {e}"))?;
        wire_bytes += block_len as u64;

        let remaining_budget = DecompressionBudget {
            max_output_bytes: budget.max_output_bytes.saturating_sub(raw_bytes as usize),
            max_expansion_ratio: budget.max_expansion_ratio,
        };
        let decoded = decompress_adaptive(&frame, remaining_budget)?;
        hasher.update(&decoded);
        writer
            .write_all(&decoded)
            .map_err(|e| format!("gstr write decoded block failed: {e}"))?;
        raw_bytes += decoded.len() as u64;
        blocks += 1;
    }

    let mut expected_sha = [0u8; 32];
    reader
        .read_exact(&mut expected_sha)
        .map_err(|e| format!("gstr read sha256 trailer failed: {e}"))?;
    wire_bytes += 32;
    let actual_sha = hasher.finalize();
    if actual_sha.as_slice() != expected_sha {
        return Err("GSTR end-to-end SHA-256 trailer mismatch".to_string());
    }

    Ok(StreamCodecSummary {
        raw_bytes,
        wire_bytes,
        blocks,
        sha256_hex: hex::encode(actual_sha),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adaptive_codec_compresses_text_skips_high_entropy_and_blocks_bombs() {
        let repetitive = "HEAV3NS_ELRIOS_VELDER_LEDGER_ENTRY_".repeat(400);
        let compressed = compress_adaptive(repetitive.as_bytes(), CompressionProfile::Fast);
        assert!(compressed.len() < repetitive.len() / 5);
        let roundtrip = decompress_adaptive(&compressed, DecompressionBudget::default()).unwrap();
        assert_eq!(roundtrip, repetitive.as_bytes());

        // Bomb guard rejects high-expansion payload fail-closed
        let tight_budget = DecompressionBudget {
            max_output_bytes: 1024 * 1024,
            max_expansion_ratio: 5.0,
        };
        let bomb_err = decompress_adaptive(&compressed, tight_budget).unwrap_err();
        assert!(bomb_err.contains("bomb guard"));

        // High-entropy pseudo-random bytes skipped by O(1) entropy pre-screener
        let mut x = 0x1234_5678_9abc_def0u64;
        let random_bytes: Vec<u8> = (0..1024)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                (x & 0xff) as u8
            })
            .collect();
        assert!(is_likely_incompressible(&random_bytes));
        let enc_rand = compress_adaptive(&random_bytes, CompressionProfile::Fast);
        assert_eq!(enc_rand[5], FLAG_RAW);

        // O(1)-RAM GSTR\x01 streaming roundtrip across >2 blocks (160 KiB)
        let big = "VELDER_STREAM_BLOCK_0123456789ABCDEF".repeat(5_000);
        let mut wire = Vec::new();
        let enc_sum =
            encode_gstr_stream(big.as_bytes(), &mut wire, CompressionProfile::Fast).unwrap();
        assert!(enc_sum.blocks >= 3);
        assert!(enc_sum.wire_bytes < enc_sum.raw_bytes / 10);

        let mut restored = Vec::new();
        let dec_sum = decode_gstr_stream(
            wire.as_slice(),
            &mut restored,
            DecompressionBudget {
                max_output_bytes: 1024 * 1024,
                max_expansion_ratio: 200.0,
            },
        )
        .unwrap();
        assert_eq!(restored, big.as_bytes());
        assert_eq!(enc_sum.sha256_hex, dec_sum.sha256_hex);
    }
}
