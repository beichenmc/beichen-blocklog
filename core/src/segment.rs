//! Columnar compressed segment codec (`BCP1`), segment metadata + Bloom index,
//! and crash-safe WAL micro-frame codec.
//!
//! Why BCP1 achieves ~3-6 bytes/event (~20x-40x smaller than conventional row-per-event SQLite):
//! - Events are transposed into 8 separate typed columns (kinds, dt, actor_xor, dx, dy, dz,
//!   old_sym_xor, new_sym_xor, plus sparse amounts & UTF-8 texts only for item/text rows).
//! - Consecutive mining/building/explosion events produce near-zero deltas in `dt`, `actor`,
//!   `dy`, `old_sym`, and `new_sym`, which DEFLATE crushes to sub-byte entropy.
//! - Zero B-tree secondary indexes: every segment carries a compact adaptive chunk/actor/symbol
//!   Bloom filter + 3D bounding box + time range + action bitmask in its manifest entry.

use std::collections::{HashMap, HashSet};
use std::io::{Read, Write};

use flate2::Compression;
use flate2::read::DeflateDecoder;
use flate2::write::DeflateEncoder;

use crate::bloom::{AdaptiveBloom, block_to_chunk, chunk_key};
use crate::model::{ActionKind, RawEvent};

const SEG_MAGIC: &[u8; 4] = b"BCP1";
const SEG_VERSION: u8 = 1;
const CODEC_RAW: u8 = 0;
const CODEC_DEFLATE: u8 = 1;
/// Hard cap on uncompressed segment payload size (64 MiB) to protect WASM heap
/// against corrupted or malicious deflate streams.
const MAX_SEGMENT_DECODED_BYTES: usize = 64 * 1024 * 1024;

const WAL_FRAME_MAGIC: &[u8; 4] = b"BCPW";
const MANIFEST_MAGIC: &[u8; 4] = b"BCPM";
const MANIFEST_VERSION: u8 = 1;

/// Segment index entry stored both inside the `.bcp` header and in `manifest.bin`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentMeta {
    pub world_id: u16,
    pub seq: u32,
    pub event_count: u32,
    pub file_bytes: u32,
    pub first_seq_id: u64,
    pub last_seq_id: u64,
    pub min_time: i64,
    pub max_time: i64,
    pub min_x: i32,
    pub max_x: i32,
    pub min_y: i32,
    pub max_y: i32,
    pub min_z: i32,
    pub max_z: i32,
    pub action_mask: u32,
    pub chunk_bloom: AdaptiveBloom,
    pub actor_bloom: AdaptiveBloom,
    pub symbol_bloom: AdaptiveBloom,
}

impl SegmentMeta {
    pub fn file_path(&self) -> String {
        segment_path(self.world_id, self.seq)
    }

    pub fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.world_id.to_le_bytes());
        out.extend_from_slice(&self.seq.to_le_bytes());
        out.extend_from_slice(&self.event_count.to_le_bytes());
        out.extend_from_slice(&self.file_bytes.to_le_bytes());
        out.extend_from_slice(&self.first_seq_id.to_le_bytes());
        out.extend_from_slice(&self.last_seq_id.to_le_bytes());
        out.extend_from_slice(&self.min_time.to_le_bytes());
        out.extend_from_slice(&self.max_time.to_le_bytes());
        out.extend_from_slice(&self.min_x.to_le_bytes());
        out.extend_from_slice(&self.max_x.to_le_bytes());
        out.extend_from_slice(&self.min_y.to_le_bytes());
        out.extend_from_slice(&self.max_y.to_le_bytes());
        out.extend_from_slice(&self.min_z.to_le_bytes());
        out.extend_from_slice(&self.max_z.to_le_bytes());
        out.extend_from_slice(&self.action_mask.to_le_bytes());
        self.chunk_bloom.encode(out);
        self.actor_bloom.encode(out);
        self.symbol_bloom.encode(out);
    }

    pub fn decode(data: &[u8], c: &mut usize) -> Result<Self, String> {
        if 74 > data.len().saturating_sub(*c) {
            return Err("truncated SegmentMeta".into());
        }
        let world_id = read_u16_le(data, c);
        let seq = read_u32_le(data, c);
        let event_count = read_u32_le(data, c);
        let file_bytes = read_u32_le(data, c);
        let first_seq_id = read_u64_le(data, c);
        let last_seq_id = read_u64_le(data, c);
        let min_time = read_i64_le(data, c);
        let max_time = read_i64_le(data, c);
        let min_x = read_i32_le(data, c);
        let max_x = read_i32_le(data, c);
        let min_y = read_i32_le(data, c);
        let max_y = read_i32_le(data, c);
        let min_z = read_i32_le(data, c);
        let max_z = read_i32_le(data, c);
        let action_mask = read_u32_le(data, c);
        let chunk_bloom = AdaptiveBloom::decode(data, c)?;
        let actor_bloom = AdaptiveBloom::decode(data, c)?;
        let symbol_bloom = AdaptiveBloom::decode(data, c)?;
        Ok(Self {
            world_id,
            seq,
            event_count,
            file_bytes,
            first_seq_id,
            last_seq_id,
            min_time,
            max_time,
            min_x,
            max_x,
            min_y,
            max_y,
            min_z,
            max_z,
            action_mask,
            chunk_bloom,
            actor_bloom,
            symbol_bloom,
        })
    }
}

pub fn segment_path(world_id: u16, seq: u32) -> String {
    format!("w/{world_id}/seg_{seq:08}.bcp")
}

pub fn wal_path(world_id: u16) -> String {
    format!("w/{world_id}/wal.bcp")
}

/// Path of the active WAL file for a world. `base_seq == 0` is the legacy
/// `wal.bcp`; after a seal-session rotation the active file is
/// `wal_<base_seq>.bcp`, where `base_seq` is the first event sequence ID the
/// file may contain. Keeping the pre-rotation file intact until its events
/// are sealed *and* manifest-persisted is what lets a crash mid-session
/// replay every event exactly once (deduplicated by `seq_id` on open).
pub fn wal_path_for_base(world_id: u16, base_seq: u64) -> String {
    if base_seq == 0 {
        wal_path(world_id)
    } else {
        format!("w/{world_id}/wal_{base_seq}.bcp")
    }
}

/// Parse a WAL file basename (`wal.bcp` or `wal_<seq>.bcp`) into its base
/// sequence ID. Returns `None` for any other file name.
pub fn parse_wal_file_name(name: &str) -> Option<u64> {
    if name == "wal.bcp" {
        return Some(0);
    }
    let digits = name.strip_prefix("wal_")?.strip_suffix(".bcp")?;
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse::<u64>().ok().filter(|&n| n > 0)
}

pub fn rb_path(world_id: u16) -> String {
    format!("w/{world_id}/rb.bin")
}

/// Encode a non-empty slice of events for one world into a columnar compressed `.bcp` segment.
pub fn encode_segment(
    world_id: u16,
    seq: u32,
    events: &[RawEvent],
    compression_level: u32,
) -> Result<(SegmentMeta, Vec<u8>), String> {
    if events.is_empty() {
        return Err("cannot encode empty segment".into());
    }

    // 1. Gather bounds and unique keys for adaptive Bloom filters.
    let mut min_time = i64::MAX;
    let mut max_time = i64::MIN;
    let mut min_x = i32::MAX;
    let mut max_x = i32::MIN;
    let mut min_y = i32::MAX;
    let mut max_y = i32::MIN;
    let mut min_z = i32::MAX;
    let mut max_z = i32::MIN;
    let mut action_mask = 0u32;
    let mut first_seq_id = u64::MAX;
    let mut last_seq_id = 0u64;

    let mut chunks: HashSet<u64> = HashSet::new();
    let mut actors: HashSet<u32> = HashSet::new();
    let mut symbols: HashSet<u32> = HashSet::new();

    for ev in events {
        first_seq_id = first_seq_id.min(ev.seq_id);
        last_seq_id = last_seq_id.max(ev.seq_id);
        min_time = min_time.min(ev.time_sec);
        max_time = max_time.max(ev.time_sec);
        min_x = min_x.min(ev.x);
        max_x = max_x.max(ev.x);
        min_y = min_y.min(ev.y);
        max_y = max_y.max(ev.y);
        min_z = min_z.min(ev.z);
        max_z = max_z.max(ev.z);
        action_mask |= ev.kind.bit();
        let (cx, cz) = block_to_chunk(ev.x, ev.z);
        chunks.insert(chunk_key(cx, cz));
        actors.insert(ev.actor_id);
        if ev.kind.has_symbols() {
            symbols.insert(ev.old_sym);
            symbols.insert(ev.new_sym);
        }
    }

    let mut chunk_bloom = AdaptiveBloom::sized_for(chunks.len(), 64, 4096, 4);
    for ck in chunks {
        chunk_bloom.insert_u64(ck);
    }
    let mut actor_bloom = AdaptiveBloom::sized_for(actors.len(), 32, 256, 3);
    for a in actors {
        actor_bloom.insert_u64(u64::from(a));
    }
    let mut symbol_bloom = AdaptiveBloom::sized_for(symbols.len(), 64, 512, 3);
    for s in symbols {
        symbol_bloom.insert_u64(u64::from(s));
    }

    // 2. Columnar transposition (Structure-of-Arrays) with delta/XOR encoding.
    let n = events.len();
    let mut col_seq = Vec::with_capacity(n);
    let mut col_kind = Vec::with_capacity(n);
    let mut col_dt = Vec::with_capacity(n);
    let mut col_actor = Vec::with_capacity(n);
    let mut col_dx = Vec::with_capacity(n * 2);
    let mut col_dy = Vec::with_capacity(n);
    let mut col_dz = Vec::with_capacity(n * 2);
    let mut col_old = Vec::with_capacity(n);
    let mut col_new = Vec::with_capacity(n);
    let mut col_amount = Vec::new();
    let mut col_text = Vec::new();

    // Record exact base values first so non-contiguous seq_ids (after purge/repack) round-trip losslessly.
    // Delta-code `(x, y, z)` per-actor so 50+ interleaved players across distant bases still emit `[-2, +2]` deltas!
    let mut prev_seq = first_seq_id;
    let mut prev_time = events[0].time_sec;
    let mut prev_actor = 0u32;
    let mut actor_last_pos: HashMap<u32, (i32, i32, i32)> = HashMap::new();
    let mut prev_old = 0u32;
    let mut prev_new = 0u32;

    for (idx, ev) in events.iter().enumerate() {
        let dseq = if idx == 0 {
            ev.seq_id.saturating_sub(first_seq_id)
        } else {
            // Usually 1 (delta-1 = 0 for contiguous sequences!).
            ev.seq_id.wrapping_sub(prev_seq).wrapping_sub(1)
        };
        write_varu64(&mut col_seq, dseq);
        prev_seq = ev.seq_id;

        col_kind.push(ev.kind as u8);

        let dt = ev.time_sec.wrapping_sub(prev_time);
        write_vars64(&mut col_dt, dt);
        prev_time = ev.time_sec;

        write_varu32(&mut col_actor, ev.actor_id ^ prev_actor);
        prev_actor = ev.actor_id;

        let (px, py, pz) = actor_last_pos.get(&ev.actor_id).copied().unwrap_or((0, 0, 0));
        write_vars32(&mut col_dx, ev.x.wrapping_sub(px));
        write_vars32(&mut col_dy, ev.y.wrapping_sub(py));
        write_vars32(&mut col_dz, ev.z.wrapping_sub(pz));
        actor_last_pos.insert(ev.actor_id, (ev.x, ev.y, ev.z));

        write_varu32(&mut col_old, ev.old_sym ^ prev_old);
        prev_old = ev.old_sym;

        write_varu32(&mut col_new, ev.new_sym ^ prev_new);
        prev_new = ev.new_sym;

        if ev.kind.has_amount() {
            write_varu32(&mut col_amount, ev.amount);
        }
        if ev.kind.has_text() {
            let bytes = ev.text.as_bytes();
            write_varu32(&mut col_text, bytes.len() as u32);
            col_text.extend_from_slice(bytes);
        }
    }

    // Assemble uncompressed columnar body: base_time + 11 length-prefixed columns.
    let mut raw_body = Vec::with_capacity(
        64 + col_seq.len()
            + col_kind.len()
            + col_dt.len()
            + col_actor.len()
            + col_dx.len()
            + col_dy.len()
            + col_dz.len()
            + col_old.len()
            + col_new.len()
            + col_amount.len()
            + col_text.len(),
    );
    raw_body.extend_from_slice(&events[0].time_sec.to_le_bytes());
    for col in [
        col_seq,
        col_kind,
        col_dt,
        col_actor,
        col_dx,
        col_dy,
        col_dz,
        col_old,
        col_new,
        col_amount,
        col_text,
    ] {
        write_varu32(&mut raw_body, col.len() as u32);
        raw_body.extend_from_slice(&col);
    }

    // 3. Compress with pure-Rust DEFLATE (miniz_oxide). Fall back to raw if incompressible.
    let mut enc = DeflateEncoder::new(Vec::with_capacity(raw_body.len() / 3), Compression::new(compression_level.clamp(1, 9)));
    enc.write_all(&raw_body).map_err(|e| e.to_string())?;
    let deflated = enc.finish().map_err(|e| e.to_string())?;
    let (codec, payload) = if deflated.len() < raw_body.len() {
        (CODEC_DEFLATE, deflated)
    } else {
        (CODEC_RAW, raw_body)
    };

    let mut meta = SegmentMeta {
        world_id,
        seq,
        event_count: n as u32,
        file_bytes: 0,
        first_seq_id,
        last_seq_id,
        min_time,
        max_time,
        min_x,
        max_x,
        min_y,
        max_y,
        min_z,
        max_z,
        action_mask,
        chunk_bloom,
        actor_bloom,
        symbol_bloom,
    };

    // 4. Assemble final `.bcp` file: magic + version + codec + meta + payload_len + payload + CRC32.
    let mut out = Vec::with_capacity(128 + payload.len());
    out.extend_from_slice(SEG_MAGIC);
    out.push(SEG_VERSION);
    out.push(codec);
    let meta_start = out.len();
    meta.encode(&mut out);
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&payload);
    let final_len = (out.len() + 4) as u32;
    meta.file_bytes = final_len;
    // Patch `file_bytes` inside the serialized meta (offset +10 inside SegmentMeta).
    out[meta_start + 10..meta_start + 14].copy_from_slice(&final_len.to_le_bytes());
    let crc = crc32fast::hash(&out);
    out.extend_from_slice(&crc.to_le_bytes());

    Ok((meta, out))
}

/// Decode a `.bcp` segment, verifying magic, version, and CRC32 integrity.
pub fn decode_segment(data: &[u8]) -> Result<(SegmentMeta, Vec<RawEvent>), String> {
    if data.len() < 16 {
        return Err("segment too short".into());
    }
    let body = &data[..data.len() - 4];
    let expected_crc = u32::from_le_bytes(data[data.len() - 4..].try_into().unwrap());
    if crc32fast::hash(body) != expected_crc {
        return Err("segment crc32 mismatch".into());
    }
    if &body[0..4] != SEG_MAGIC {
        return Err("segment bad magic".into());
    }
    if body[4] != SEG_VERSION {
        return Err(format!("segment unsupported version {}", body[4]));
    }
    let codec = body[5];
    let mut c = 6usize;
    let meta = SegmentMeta::decode(body, &mut c)?;
    if 4 > body.len().saturating_sub(c) {
        return Err("segment truncated payload len".into());
    }
    let payload_len = read_u32_le(body, &mut c) as usize;
    if payload_len != body.len().saturating_sub(c) {
        return Err("segment payload length mismatch".into());
    }
    let payload = &body[c..c + payload_len];
    let raw_body = match codec {
        CODEC_RAW => {
            if payload.len() > MAX_SEGMENT_DECODED_BYTES {
                return Err("segment raw body exceeds size limit".into());
            }
            payload.to_vec()
        }
        CODEC_DEFLATE => {
            let dec = DeflateDecoder::new(payload);
            let mut limited = dec.take((MAX_SEGMENT_DECODED_BYTES as u64) + 1);
            let mut out = Vec::new();
            limited
                .read_to_end(&mut out)
                .map_err(|e| format!("segment deflate decode failed: {e}"))?;
            if out.len() > MAX_SEGMENT_DECODED_BYTES {
                return Err("segment deflated body exceeds size limit".into());
            }
            out
        }
        other => return Err(format!("segment unsupported codec {other}")),
    };

    if raw_body.len() < 8 {
        return Err("segment body truncated".into());
    }
    let mut bc = 0usize;
    let base_time = read_i64_le(&raw_body, &mut bc);
    let mut cols: [&[u8]; 11] = [&[]; 11];
    for slot in &mut cols {
        let len = read_varu32(&raw_body, &mut bc)? as usize;
        if len > raw_body.len().saturating_sub(bc) {
            return Err("segment column truncated".into());
        }
        *slot = &raw_body[bc..bc + len];
        bc += len;
    }

    let n = meta.event_count as usize;
    if cols[1].len() != n {
        return Err("segment kind column length mismatch".into());
    }
    let mut events = Vec::with_capacity(n);
    let mut c_seq = 0;
    let mut c_dt = 0;
    let mut c_actor = 0;
    let mut c_dx = 0;
    let mut c_dy = 0;
    let mut c_dz = 0;
    let mut c_old = 0;
    let mut c_new = 0;
    let mut c_amt = 0;
    let mut c_txt = 0;

    let mut prev_seq = meta.first_seq_id;
    let mut prev_time = base_time;
    let mut prev_actor = 0u32;
    let mut actor_last_pos: HashMap<u32, (i32, i32, i32)> = HashMap::new();
    let mut prev_old = 0u32;
    let mut prev_new = 0u32;

    for i in 0..n {
        let dseq = read_varu64(cols[0], &mut c_seq)?;
        let seq_id = if i == 0 {
            meta.first_seq_id.wrapping_add(dseq)
        } else {
            prev_seq.wrapping_add(1).wrapping_add(dseq)
        };
        prev_seq = seq_id;

        let kind = ActionKind::from_u8(cols[1][i])
            .ok_or_else(|| format!("unknown ActionKind {}", cols[1][i]))?;

        let dt = read_vars64(cols[2], &mut c_dt)?;
        let time_sec = prev_time.wrapping_add(dt);
        prev_time = time_sec;

        let actor_id = prev_actor ^ read_varu32(cols[3], &mut c_actor)?;
        prev_actor = actor_id;

        let (px, py, pz) = actor_last_pos.get(&actor_id).copied().unwrap_or((0, 0, 0));
        let x = px.wrapping_add(read_vars32(cols[4], &mut c_dx)?);
        let y = py.wrapping_add(read_vars32(cols[5], &mut c_dy)?);
        let z = pz.wrapping_add(read_vars32(cols[6], &mut c_dz)?);
        actor_last_pos.insert(actor_id, (x, y, z));

        let old_sym = prev_old ^ read_varu32(cols[7], &mut c_old)?;
        prev_old = old_sym;

        let new_sym = prev_new ^ read_varu32(cols[8], &mut c_new)?;
        prev_new = new_sym;

        let amount = if kind.has_amount() {
            read_varu32(cols[9], &mut c_amt)?
        } else {
            0
        };
        let text = if kind.has_text() {
            let tlen = read_varu32(cols[10], &mut c_txt)? as usize;
            if tlen > cols[10].len().saturating_sub(c_txt) {
                return Err("segment text truncated".into());
            }
            let s = std::str::from_utf8(&cols[10][c_txt..c_txt + tlen])
                .map_err(|_| "segment invalid utf-8")?
                .to_string();
            c_txt += tlen;
            s
        } else {
            String::new()
        };

        events.push(RawEvent {
            seq_id,
            time_sec,
            actor_id,
            x,
            y,
            z,
            kind,
            old_sym,
            new_sym,
            amount,
            text,
        });
    }

    Ok((meta, events))
}

// ---------------------------------------------------------------------------
// Crash-safe WAL micro-frame codec (appended every N seconds, replayed on boot)
// ---------------------------------------------------------------------------

/// Encode a batch of recent events as one self-checking WAL frame.
pub fn encode_wal_frame(events: &[RawEvent]) -> Vec<u8> {
    if events.is_empty() {
        return Vec::new();
    }
    let mut payload = Vec::with_capacity(events.len() * 24);
    write_varu32(&mut payload, events.len() as u32);
    for ev in events {
        write_varu64(&mut payload, ev.seq_id);
        write_vars64(&mut payload, ev.time_sec);
        write_varu32(&mut payload, ev.actor_id);
        write_vars32(&mut payload, ev.x);
        write_vars32(&mut payload, ev.y);
        write_vars32(&mut payload, ev.z);
        payload.push(ev.kind as u8);
        write_varu32(&mut payload, ev.old_sym);
        write_varu32(&mut payload, ev.new_sym);
        if ev.kind.has_amount() {
            write_varu32(&mut payload, ev.amount);
        }
        if ev.kind.has_text() {
            let b = ev.text.as_bytes();
            write_varu32(&mut payload, b.len() as u32);
            payload.extend_from_slice(b);
        }
    }
    let crc = crc32fast::hash(&payload);
    let mut frame = Vec::with_capacity(12 + payload.len());
    frame.extend_from_slice(WAL_FRAME_MAGIC);
    frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    frame.extend_from_slice(&payload);
    frame.extend_from_slice(&crc.to_le_bytes());
    frame
}

/// Replay all complete, CRC-valid WAL frames; gracefully stops at any truncated tail.
pub fn decode_wal_tolerant(data: &[u8]) -> Vec<RawEvent> {
    decode_wal_with_status(data).0
}

/// Replay all complete, CRC-valid WAL frames and report whether trailing truncated or
/// corrupted bytes were encountered (`had_trailing_garbage == true`).
///
/// When `had_trailing_garbage` is true, the caller must rewrite (not append to) `wal.bcp`
/// on the next flush so newly appended frames are never stranded behind torn bytes.
pub fn decode_wal_with_status(data: &[u8]) -> (Vec<RawEvent>, bool) {
    let mut out = Vec::new();
    let mut c = 0usize;
    while 12 <= data.len().saturating_sub(c) {
        if &data[c..c + 4] != WAL_FRAME_MAGIC {
            break;
        }
        let len = u32::from_le_bytes(data[c + 4..c + 8].try_into().unwrap()) as usize;
        if len > data.len().saturating_sub(c + 12) {
            break;
        }
        let payload = &data[c + 8..c + 8 + len];
        let expected_crc =
            u32::from_le_bytes(data[c + 8 + len..c + 12 + len].try_into().unwrap());
        if crc32fast::hash(payload) != expected_crc {
            break;
        }
        if let Ok(mut batch) = decode_wal_payload(payload) {
            out.append(&mut batch);
        } else {
            break;
        }
        c += 12 + len;
    }
    let had_trailing_garbage = c < data.len();
    (out, had_trailing_garbage)
}

fn decode_wal_payload(p: &[u8]) -> Result<Vec<RawEvent>, String> {
    let mut c = 0usize;
    let count = read_varu32(p, &mut c)? as usize;
    let mut out = Vec::with_capacity(count.min(65_536));
    for _ in 0..count {
        let seq_id = read_varu64(p, &mut c)?;
        let time_sec = read_vars64(p, &mut c)?;
        let actor_id = read_varu32(p, &mut c)?;
        let x = read_vars32(p, &mut c)?;
        let y = read_vars32(p, &mut c)?;
        let z = read_vars32(p, &mut c)?;
        if c >= p.len() {
            return Err("wal truncated kind".into());
        }
        let kind = ActionKind::from_u8(p[c]).ok_or_else(|| "wal bad kind".to_string())?;
        c += 1;
        let old_sym = read_varu32(p, &mut c)?;
        let new_sym = read_varu32(p, &mut c)?;
        let amount = if kind.has_amount() {
            read_varu32(p, &mut c)?
        } else {
            0
        };
        let text = if kind.has_text() {
            let tlen = read_varu32(p, &mut c)? as usize;
            if tlen > p.len().saturating_sub(c) {
                return Err("wal truncated text".into());
            }
            let s = std::str::from_utf8(&p[c..c + tlen])
                .map_err(|_| "wal invalid utf8")?
                .to_string();
            c += tlen;
            s
        } else {
            String::new()
        };
        out.push(RawEvent {
            seq_id,
            time_sec,
            actor_id,
            x,
            y,
            z,
            kind,
            old_sym,
            new_sym,
            amount,
            text,
        });
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Manifest codec (`manifest.bin`) — keeps all SegmentMetas in memory for O(1) pruning
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default)]
pub struct Manifest {
    /// Per-world next segment sequence number (`world_id -> next_seq`).
    pub next_seg_seq: Vec<(u16, u32)>,
    /// Per-world next event sequence ID (`world_id -> next_event_id`).
    pub next_event_id: Vec<(u16, u64)>,
    /// All live immutable segments across all worlds.
    pub segments: Vec<SegmentMeta>,
}

/// Incremental `manifest.bin` encoder.
///
/// Encoding a loaded manifest (thousands of segments, each carrying Bloom
/// filters) in one guest callback could by itself exceed a 25 ms CPU budget,
/// so the store advances this job a bounded number of bytes per maintenance
/// step. The byte stream (and therefore the on-disk format) is identical to
/// [`Manifest::encode`]; the CRC is maintained incrementally with
/// `crc32fast::Hasher` so finalizing a job is O(1) instead of a second full
/// pass over every segment. The job snapshots the segment *count* and the
/// per-world next-id lists at start: segments appended afterwards are not
/// encoded by this job and keep the manifest dirty for the next one.
pub struct ManifestEncodeJob {
    buf: Vec<u8>,
    hasher: crc32fast::Hasher,
    seg_idx: usize,
    snapshot_segments: usize,
    snapshot_next_seg_seq: Vec<(u16, u32)>,
    snapshot_next_event_id: Vec<(u16, u64)>,
    done: bool,
}

impl ManifestEncodeJob {
    pub fn start(
        next_seg_seq: Vec<(u16, u32)>,
        next_event_id: Vec<(u16, u64)>,
        segment_count: usize,
    ) -> Self {
        let mut job = Self {
            // Cap the upfront reserve: with a huge loaded history, a
            // `segments * 512` reservation would itself spike allocation.
            buf: Vec::with_capacity(4096),
            hasher: crc32fast::Hasher::new(),
            seg_idx: 0,
            snapshot_segments: segment_count,
            snapshot_next_seg_seq: next_seg_seq,
            snapshot_next_event_id: next_event_id,
            done: false,
        };
        job.push(MANIFEST_MAGIC);
        job.push(&[MANIFEST_VERSION]);
        let n = job.snapshot_next_seg_seq.len() as u32;
        job.push(&n.to_le_bytes());
        for i in 0..job.snapshot_next_seg_seq.len() {
            let (wid, seq) = job.snapshot_next_seg_seq[i];
            job.push(&wid.to_le_bytes());
            job.push(&seq.to_le_bytes());
        }
        let n = job.snapshot_next_event_id.len() as u32;
        job.push(&n.to_le_bytes());
        for i in 0..job.snapshot_next_event_id.len() {
            let (wid, eid) = job.snapshot_next_event_id[i];
            job.push(&wid.to_le_bytes());
            job.push(&eid.to_le_bytes());
        }
        let n = segment_count as u32;
        job.push(&n.to_le_bytes());
        job
    }

    fn push(&mut self, bytes: &[u8]) {
        self.hasher.update(bytes);
        self.buf.extend_from_slice(bytes);
    }

    /// Encode up to roughly `budget_bytes` more segment metadata. Always
    /// encodes at least one segment (unless none remain) so callers make
    /// progress. Returns `true` once the CRC trailer has been appended.
    pub fn advance(&mut self, segments: &[SegmentMeta], budget_bytes: usize) -> bool {
        if self.done {
            return true;
        }
        let start_len = self.buf.len();
        while self.seg_idx < self.snapshot_segments {
            let before = self.buf.len();
            if let Some(seg) = segments.get(self.seg_idx) {
                seg.encode(&mut self.buf);
                self.hasher.update(&self.buf[before..]);
            }
            self.seg_idx += 1;
            if self.buf.len().saturating_sub(start_len) >= budget_bytes {
                break;
            }
        }
        if self.seg_idx >= self.snapshot_segments {
            let crc = std::mem::take(&mut self.hasher).finalize();
            self.buf.extend_from_slice(&crc.to_le_bytes());
            self.done = true;
        }
        self.done
    }

    pub fn buf_len(&self) -> usize {
        self.buf.len()
    }

    pub fn snapshot_segments(&self) -> usize {
        self.snapshot_segments
    }

    pub fn snapshot_next_seg_seq(&self) -> &[(u16, u32)] {
        &self.snapshot_next_seg_seq
    }

    pub fn snapshot_next_event_id(&self) -> &[(u16, u64)] {
        &self.snapshot_next_event_id
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.buf
    }
}

impl Manifest {
    pub fn encode(&self) -> Vec<u8> {
        let mut job = ManifestEncodeJob::start(
            self.next_seg_seq.clone(),
            self.next_event_id.clone(),
            self.segments.len(),
        );
        while !job.advance(&self.segments, usize::MAX) {}
        job.into_bytes()
    }

    pub fn decode(data: &[u8]) -> Result<Self, String> {
        if data.len() < 13 {
            return Err("manifest.bin too short".into());
        }
        let body = &data[..data.len() - 4];
        let expected_crc = u32::from_le_bytes(data[data.len() - 4..].try_into().unwrap());
        if crc32fast::hash(body) != expected_crc {
            return Err("manifest.bin crc mismatch".into());
        }
        if &body[0..4] != MANIFEST_MAGIC || body[4] != MANIFEST_VERSION {
            return Err("manifest.bin bad header".into());
        }
        let mut c = 5usize;
        if 4 > body.len().saturating_sub(c) {
            return Err("manifest truncated".into());
        }
        let n_seg_seq = read_u32_le(body, &mut c) as usize;
        let mut next_seg_seq = Vec::with_capacity(n_seg_seq.min(4096));
        for _ in 0..n_seg_seq {
            if 6 > body.len().saturating_sub(c) {
                return Err("manifest truncated next_seg_seq".into());
            }
            let wid = read_u16_le(body, &mut c);
            let seq = read_u32_le(body, &mut c);
            next_seg_seq.push((wid, seq));
        }

        if 4 > body.len().saturating_sub(c) {
            return Err("manifest truncated next_event_id count".into());
        }
        let n_eids = read_u32_le(body, &mut c) as usize;
        let mut next_event_id = Vec::with_capacity(n_eids.min(4096));
        for _ in 0..n_eids {
            if 10 > body.len().saturating_sub(c) {
                return Err("manifest truncated next_event_id".into());
            }
            let wid = read_u16_le(body, &mut c);
            let eid = read_u64_le(body, &mut c);
            next_event_id.push((wid, eid));
        }

        if 4 > body.len().saturating_sub(c) {
            return Err("manifest truncated segment count".into());
        }
        let n_segs = read_u32_le(body, &mut c) as usize;
        let mut segments = Vec::with_capacity(n_segs.min(100_000));
        for _ in 0..n_segs {
            segments.push(SegmentMeta::decode(body, &mut c)?);
        }
        Ok(Self {
            next_seg_seq,
            next_event_id,
            segments,
        })
    }
}

// ---------------------------------------------------------------------------
// LEB128 / ZigZag primitive helpers
// ---------------------------------------------------------------------------

#[inline]
fn write_varu32(out: &mut Vec<u8>, mut v: u32) {
    while v >= 0x80 {
        out.push(((v as u8) & 0x7F) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[inline]
fn write_varu64(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(((v as u8) & 0x7F) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[inline]
fn write_vars32(out: &mut Vec<u8>, v: i32) {
    let zz = ((v << 1) ^ (v >> 31)) as u32;
    write_varu32(out, zz);
}

#[inline]
fn write_vars64(out: &mut Vec<u8>, v: i64) {
    let zz = ((v << 1) ^ (v >> 63)) as u64;
    write_varu64(out, zz);
}

#[inline]
fn read_varu32(data: &[u8], c: &mut usize) -> Result<u32, String> {
    let mut res = 0u32;
    let mut shift = 0u32;
    loop {
        if *c >= data.len() || shift >= 35 {
            return Err("invalid varu32".into());
        }
        let b = data[*c];
        *c += 1;
        res |= u32::from(b & 0x7F) << shift;
        if (b & 0x80) == 0 {
            return Ok(res);
        }
        shift += 7;
    }
}

#[inline]
fn read_varu64(data: &[u8], c: &mut usize) -> Result<u64, String> {
    let mut res = 0u64;
    let mut shift = 0u32;
    loop {
        if *c >= data.len() || shift >= 70 {
            return Err("invalid varu64".into());
        }
        let b = data[*c];
        *c += 1;
        res |= u64::from(b & 0x7F) << shift;
        if (b & 0x80) == 0 {
            return Ok(res);
        }
        shift += 7;
    }
}

#[inline]
fn read_vars32(data: &[u8], c: &mut usize) -> Result<i32, String> {
    let zz = read_varu32(data, c)?;
    Ok(((zz >> 1) as i32) ^ (-((zz & 1) as i32)))
}

#[inline]
fn read_vars64(data: &[u8], c: &mut usize) -> Result<i64, String> {
    let zz = read_varu64(data, c)?;
    Ok(((zz >> 1) as i64) ^ (-((zz & 1) as i64)))
}

#[inline]
fn read_u16_le(d: &[u8], c: &mut usize) -> u16 {
    let v = u16::from_le_bytes(d[*c..*c + 2].try_into().unwrap());
    *c += 2;
    v
}

#[inline]
fn read_u32_le(d: &[u8], c: &mut usize) -> u32 {
    let v = u32::from_le_bytes(d[*c..*c + 4].try_into().unwrap());
    *c += 4;
    v
}

#[inline]
fn read_i32_le(d: &[u8], c: &mut usize) -> i32 {
    let v = i32::from_le_bytes(d[*c..*c + 4].try_into().unwrap());
    *c += 4;
    v
}

#[inline]
fn read_u64_le(d: &[u8], c: &mut usize) -> u64 {
    let v = u64::from_le_bytes(d[*c..*c + 8].try_into().unwrap());
    *c += 8;
    v
}

#[inline]
fn read_i64_le(d: &[u8], c: &mut usize) -> i64 {
    let v = i64::from_le_bytes(d[*c..*c + 8].try_into().unwrap());
    *c += 8;
    v
}
