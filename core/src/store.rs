//! Host-agnostic columnar store (`BlockLogStore`) + incremental scan cursor.
//!
//! All I/O passes through [`FileBackend`], so unit tests run directly against an
//! in-memory or tempdir backend while the WASM guest delegates 1:1 to `storage.wit`.

use std::collections::{BTreeMap, HashMap};

use crate::config::BlockLogConfig;
use crate::dict::GlobalDict;
use crate::model::{ActionKind, RawEvent, ResolvedEvent};
use crate::query::{LookupQuery, event_matches, segment_may_match};
use crate::rollback_log::RollbackLedger;
use crate::segment::{
    Manifest, SegmentMeta, decode_segment, decode_wal_with_status, encode_segment,
    encode_wal_frame, rb_path, segment_path, wal_path,
};

pub const DICT_FILE: &str = "dict.bin";
pub const MANIFEST_FILE: &str = "manifest.bin";
/// Linear growth step for the per-world hot buffer once past small initial capacity,
/// preventing multi-MiB contiguous `Vec` doubling spikes in WASM linear memory.
const HOT_EVENTS_GROW_STEP: usize = 4_096;
/// Maximum events serialized into a single WAL frame so burst flushes stay bounded in RAM.
const WAL_FRAME_CHUNK_EVENTS: usize = 4_096;

#[inline]
fn push_bounded_event(buf: &mut Vec<RawEvent>, ev: RawEvent) {
    if buf.len() == buf.capacity() {
        let cap = buf.capacity();
        let add = if cap == 0 {
            256
        } else if cap < HOT_EVENTS_GROW_STEP {
            cap
        } else {
            HOT_EVENTS_GROW_STEP
        };
        buf.reserve_exact(add);
    }
    buf.push(ev);
}

/// Minimal file I/O abstraction matching `beichenmc:plugin@0.14.0::storage`.
pub trait FileBackend {
    fn read_file(&self, path: &str) -> Option<Vec<u8>>;
    fn write_file(&mut self, path: &str, data: Vec<u8>) -> Result<(), String>;
    fn append_file(&mut self, path: &str, data: &[u8]) -> Result<(), String>;
    fn remove_file(&mut self, path: &str) -> bool;
    fn list_files(&self, prefix: &str) -> Vec<String>;
}

/// In-memory [`FileBackend`] for fast native tests and size benchmarks.
#[derive(Debug, Default, Clone)]
pub struct MemFileBackend {
    pub files: BTreeMap<String, Vec<u8>>,
}

impl MemFileBackend {
    pub fn total_bytes(&self) -> usize {
        self.files.values().map(Vec::len).sum()
    }
}

impl FileBackend for MemFileBackend {
    fn read_file(&self, path: &str) -> Option<Vec<u8>> {
        self.files.get(path).cloned()
    }

    fn write_file(&mut self, path: &str, data: Vec<u8>) -> Result<(), String> {
        self.files.insert(path.to_string(), data);
        Ok(())
    }

    fn append_file(&mut self, path: &str, data: &[u8]) -> Result<(), String> {
        self.files
            .entry(path.to_string())
            .or_default()
            .extend_from_slice(data);
        Ok(())
    }

    fn remove_file(&mut self, path: &str) -> bool {
        self.files.remove(path).is_some()
    }

    fn list_files(&self, prefix: &str) -> Vec<String> {
        let norm = prefix.trim_end_matches('/');
        let mut out = Vec::new();
        for k in self.files.keys() {
            let rest = if norm.is_empty() {
                Some(k.as_str())
            } else {
                k.strip_prefix(norm).and_then(|r| r.strip_prefix('/'))
            };
            if let Some(r) = rest
                && !r.contains('/')
            {
                out.push(r.to_string());
            }
        }
        out.sort();
        out
    }
}

/// Write `events` to `wal.bcp` in bounded `WAL_FRAME_CHUNK_EVENTS` frames, returning total bytes written.
fn write_chunked_wal<B: FileBackend>(
    backend: &mut B,
    world_id: u16,
    events: &[RawEvent],
) -> Result<u64, String> {
    let path = wal_path(world_id);
    let mut total_bytes = 0u64;
    for (idx, chunk) in events.chunks(WAL_FRAME_CHUNK_EVENTS).enumerate() {
        let frame = encode_wal_frame(chunk);
        if frame.is_empty() {
            continue;
        }
        total_bytes = total_bytes.saturating_add(frame.len() as u64);
        if idx == 0 {
            backend.write_file(&path, frame)?;
        } else {
            backend.append_file(&path, &frame)?;
        }
    }
    Ok(total_bytes)
}

#[derive(Debug, Default)]
struct WorldHotState {
    /// Uncompacted events kept in RAM (also appended to `w/<wid>/wal.bcp` every few seconds).
    events: Vec<RawEvent>,
    /// Index into `events` of the first event not yet appended to `wal.bcp`.
    wal_flushed_len: usize,
    /// Approximate on-disk size of `wal.bcp`.
    wal_bytes: u64,
    /// True when `wal.bcp` had a torn tail or stale already-sealed frames on startup and
    /// must be rewritten (not appended to) on the next flush.
    wal_needs_rewrite: bool,
    /// Next event sequence ID to assign in this world.
    next_seq_id: u64,
    /// Next immutable segment sequence number to assign in this world.
    next_seg_seq: u32,
}

#[derive(Debug, Clone)]
pub struct WorldStats {
    pub world_id: u16,
    pub world_key: String,
    pub world_name: String,
    pub segment_count: usize,
    pub segment_events: u64,
    pub hot_events: usize,
    pub segment_bytes: u64,
    pub wal_bytes: u64,
}

#[derive(Debug, Clone)]
pub struct StoreStats {
    pub total_events: u64,
    pub segment_count: usize,
    pub hot_events: usize,
    pub segment_bytes: u64,
    pub wal_bytes: u64,
    pub meta_bytes: u64,
    pub total_disk_bytes: u64,
    pub bytes_per_event: f64,
    pub worlds: Vec<WorldStats>,
    pub actor_count: usize,
    pub symbol_count: usize,
}

#[derive(Debug, Clone, Default)]
pub struct PurgeReport {
    pub segments_dropped: usize,
    pub segments_repacked: usize,
    pub events_removed: u64,
    pub bytes_freed: u64,
}

/// Incremental multi-segment scan job (processes `segments_per_tick` segments per server tick
/// so even a large historical lookup or rollback never stalls TPS).
#[derive(Debug, Clone)]
pub struct ScanJob {
    pub query: LookupQuery,
    /// Candidate `(world_id, seq, max_time)` tuples (sorted oldest-to-newest so `pop()` visits
    /// newest first) whose Bloom filters & bounds matched `query`. Avoids cloning Bloom buffers.
    pending_segments: Vec<(u16, u32, i64)>,
    /// Total candidate segments queued at start (for progress / stats).
    pub candidate_segments: usize,
    /// Total immutable segments skipped via Bloom / bounds pruning.
    pub pruned_segments: usize,
    /// Segments decoded so far.
    pub scanned_segments: usize,
    /// Matching events accumulated so far (newest first).
    pub matches: Vec<ResolvedEvent>,
    /// Total count of matches (useful for `#count` or when `limit` truncates storage).
    pub total_matched: u64,
    /// True if `query.limit` stopped collection before all matching events/segments were scanned.
    pub truncated: bool,
    /// Set once hot buffers have been scanned.
    hot_scanned: bool,
}

impl ScanJob {
    pub fn is_done(&self) -> bool {
        self.hot_scanned && self.pending_segments.is_empty()
    }
}

pub struct BlockLogStore {
    pub dict: GlobalDict,
    pub config: BlockLogConfig,
    segments: Vec<SegmentMeta>,
    hot: HashMap<u16, WorldHotState>,
    rollbacks: HashMap<u16, RollbackLedger>,
    manifest_dirty: bool,
    dict_bytes: u64,
    manifest_bytes: u64,
}

impl BlockLogStore {
    /// Open or initialize the columnar store from `backend`, replaying any uncompacted WALs.
    pub fn open<B: FileBackend>(backend: &B, config: BlockLogConfig) -> Self {
        let (dict, dict_bytes) = match backend.read_file(DICT_FILE) {
            Some(bytes) => {
                let len = bytes.len() as u64;
                match GlobalDict::decode(&bytes) {
                    Ok(d) => (d, len),
                    Err(_) => (GlobalDict::new(), 0),
                }
            }
            None => (GlobalDict::new(), 0),
        };

        let (manifest, manifest_bytes) = match backend.read_file(MANIFEST_FILE) {
            Some(bytes) => {
                let len = bytes.len() as u64;
                match Manifest::decode(&bytes) {
                    Ok(m) => (m, len),
                    Err(_) => (Manifest::default(), 0),
                }
            }
            None => (Manifest::default(), 0),
        };

        let mut hot: HashMap<u16, WorldHotState> = HashMap::new();
        for &(wid, seq) in &manifest.next_seg_seq {
            hot.entry(wid).or_default().next_seg_seq = seq;
        }
        for &(wid, eid) in &manifest.next_event_id {
            hot.entry(wid).or_default().next_seq_id = eid;
        }
        let mut max_sealed_seq_by_world: HashMap<u16, u64> = HashMap::new();
        for seg in &manifest.segments {
            let entry = hot.entry(seg.world_id).or_default();
            entry.next_seg_seq = entry.next_seg_seq.max(seg.seq.saturating_add(1));
            entry.next_seq_id = entry.next_seq_id.max(seg.last_seq_id.saturating_add(1));
            let max_s = max_sealed_seq_by_world.entry(seg.world_id).or_insert(0);
            *max_s = (*max_s).max(seg.last_seq_id);
        }

        // Load rollback ledgers and replay crash-safe WAL files for every known world.
        let mut rollbacks: HashMap<u16, RollbackLedger> = HashMap::new();
        for w in dict.worlds() {
            if let Some(rb_bytes) = backend.read_file(&rb_path(w.id))
                && let Ok(ledger) = RollbackLedger::decode(&rb_bytes)
            {
                rollbacks.insert(w.id, ledger);
            }
            if let Some(wal_bytes) = backend.read_file(&wal_path(w.id)) {
                let wal_len = wal_bytes.len() as u64;
                let max_sealed = max_sealed_seq_by_world.get(&w.id).copied().unwrap_or(0);
                let (mut replayed, had_trailing_garbage) = decode_wal_with_status(&wal_bytes);
                let raw_replayed_len = replayed.len();
                // Deduplicate any WAL events already persisted inside a sealed segment
                // (e.g., if a crash occurred after writing manifest.bin but before unlinking wal.bcp).
                if max_sealed > 0 {
                    replayed.retain(|e| e.seq_id > max_sealed);
                }
                let had_stale_events = replayed.len() < raw_replayed_len;
                let needs_rewrite = had_trailing_garbage || had_stale_events || (replayed.is_empty() && wal_len > 0);
                if !replayed.is_empty() {
                    let entry = hot.entry(w.id).or_default();
                    let max_id = replayed.iter().map(|e| e.seq_id).max().unwrap_or(0);
                    entry.next_seq_id = entry.next_seq_id.max(max_id.saturating_add(1));
                    entry.wal_flushed_len = replayed.len();
                    entry.wal_bytes = wal_len;
                    entry.wal_needs_rewrite = needs_rewrite;
                    entry.events = replayed;
                } else if needs_rewrite {
                    let entry = hot.entry(w.id).or_default();
                    entry.wal_bytes = wal_len;
                    entry.wal_needs_rewrite = true;
                }
            }
        }

        Self {
            dict,
            config,
            segments: manifest.segments,
            hot,
            rollbacks,
            manifest_dirty: false,
            dict_bytes,
            manifest_bytes,
        }
    }

    /// Record one event into the world's O(1) hot RAM buffer (zero disk I/O on hot path).
    #[allow(clippy::too_many_arguments)]
    pub fn record(
        &mut self,
        world_id: u16,
        time_sec: i64,
        actor_id: u32,
        x: i32,
        y: i32,
        z: i32,
        kind: ActionKind,
        old_sym: u32,
        new_sym: u32,
        amount: u32,
        text: String,
    ) -> u64 {
        let entry = self.hot.entry(world_id).or_default();
        if entry.next_seq_id == 0 {
            entry.next_seq_id = 1;
        }
        let seq_id = entry.next_seq_id;
        entry.next_seq_id += 1;
        push_bounded_event(
            &mut entry.events,
            RawEvent {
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
            },
        );
        seq_id
    }

    /// Append any newly buffered events to per-world WAL files and persist `dict.bin` / `rb.bin`
    /// if dirty. Called on a periodic timer (every `wal_flush_seconds`), never per event.
    pub fn flush_wal<B: FileBackend>(&mut self, backend: &mut B) -> Result<usize, String> {
        let mut flushed_events = 0usize;
        if self.dict.is_dirty() {
            let encoded = self.dict.encode();
            self.dict_bytes = encoded.len() as u64;
            backend.write_file(DICT_FILE, encoded)?;
            self.dict.clear_dirty();
        }
        for (&wid, entry) in &mut self.hot {
            if entry.wal_needs_rewrite {
                let new_events = entry.events.len().saturating_sub(entry.wal_flushed_len);
                if entry.events.is_empty() {
                    backend.remove_file(&wal_path(wid));
                    entry.wal_flushed_len = 0;
                    entry.wal_bytes = 0;
                } else {
                    let new_len = write_chunked_wal(backend, wid, &entry.events)?;
                    entry.wal_flushed_len = entry.events.len();
                    entry.wal_bytes = new_len;
                }
                entry.wal_needs_rewrite = false;
                flushed_events += new_events;
            } else if entry.wal_flushed_len < entry.events.len() {
                let path = wal_path(wid);
                let pending_len = entry.events.len() - entry.wal_flushed_len;
                for chunk in entry.events[entry.wal_flushed_len..].chunks(WAL_FRAME_CHUNK_EVENTS) {
                    let frame = encode_wal_frame(chunk);
                    if !frame.is_empty() {
                        backend.append_file(&path, &frame)?;
                        entry.wal_bytes = entry.wal_bytes.saturating_add(frame.len() as u64);
                    }
                }
                flushed_events += pending_len;
                entry.wal_flushed_len = entry.events.len();
            }
        }
        self.flush_dirty_rollbacks(backend)?;
        if self.manifest_dirty {
            self.persist_manifest(backend)?;
        }
        Ok(flushed_events)
    }

    /// Seal at most ONE world whose hot buffer reached `segment_target_events` into an
    /// immutable columnar DEFLATE `.bcp` segment. Bounding to 1 segment per tick guarantees
    /// smooth TPS even under heavy bulk-edit/explosion bursts.
    pub fn maybe_seal_one<B: FileBackend>(&mut self, backend: &mut B) -> Result<Option<SegmentMeta>, String> {
        let target = self.config.segment_target_events;
        let ready_world = self
            .hot
            .iter()
            .find(|(_, st)| st.events.len() >= target)
            .map(|(&wid, _)| wid);
        let Some(wid) = ready_world else {
            return Ok(None);
        };
        self.seal_world(backend, wid)
    }

    /// Force-seal all currently buffered events of `world_id` into an immutable `.bcp` segment.
    pub fn seal_world<B: FileBackend>(
        &mut self,
        backend: &mut B,
        world_id: u16,
    ) -> Result<Option<SegmentMeta>, String> {
        let Some(entry) = self.hot.get_mut(&world_id) else {
            return Ok(None);
        };
        if entry.events.is_empty() {
            return Ok(None);
        }
        let seq = entry.next_seg_seq;
        let (meta, bytes) =
            encode_segment(world_id, seq, &entry.events, self.config.compression_level)?;
        let path = segment_path(world_id, seq);
        backend.write_file(&path, bytes)?;
        entry.next_seg_seq = seq.saturating_add(1);
        entry.events.clear();
        if entry.events.capacity() > HOT_EVENTS_GROW_STEP {
            entry.events.shrink_to(HOT_EVENTS_GROW_STEP);
        }
        entry.wal_flushed_len = 0;
        entry.wal_bytes = 0;
        entry.wal_needs_rewrite = false;
        self.segments.push(meta.clone());
        self.manifest_dirty = true;

        if self.dict.is_dirty() {
            let encoded = self.dict.encode();
            self.dict_bytes = encoded.len() as u64;
            backend.write_file(DICT_FILE, encoded)?;
            self.dict.clear_dirty();
        }
        // Persist manifest BEFORE unlinking WAL so a crash mid-seal never loses events;
        // if a crash occurs after manifest write and before WAL unlink, `open()` deduplicates
        // WAL events by `seq_id > max_sealed_seq_id`.
        self.persist_manifest(backend)?;
        backend.remove_file(&wal_path(world_id));
        Ok(Some(meta))
    }

    /// Flush all buffered events & metadata cleanly on plugin shutdown.
    /// Seals worlds that have accumulated >= 1024 hot events (for compact cold storage),
    /// and flushes smaller hot tails to WAL so tiny restarts don't create tiny segments.
    pub fn flush_on_shutdown<B: FileBackend>(&mut self, backend: &mut B) -> Result<(), String> {
        let sealable: Vec<u16> = self
            .hot
            .iter()
            .filter(|(_, st)| st.events.len() >= 1024)
            .map(|(&wid, _)| wid)
            .collect();
        for wid in sealable {
            let _ = self.seal_world(backend, wid)?;
        }
        self.flush_wal(backend)?;
        self.persist_manifest(backend)?;
        Ok(())
    }

    /// Begin an incremental scan job (newest events first).
    pub fn start_scan(&self, query: LookupQuery) -> ScanJob {
        let mut candidates: Vec<(i64, u64, u16, u32)> = Vec::new();
        let mut pruned = 0usize;
        for seg in &self.segments {
            if segment_may_match(seg, &query) {
                candidates.push((seg.max_time, seg.last_seq_id, seg.world_id, seg.seq));
            } else {
                pruned += 1;
            }
        }
        // Sort ascending by `(max_time, last_seq_id)` so `pop()` from the end visits newest first.
        candidates.sort_unstable_by_key(|&(max_time, last_seq_id, _, _)| (max_time, last_seq_id));
        let pending_segments: Vec<(u16, u32, i64)> = candidates
            .into_iter()
            .map(|(max_time, _, world_id, seq)| (world_id, seq, max_time))
            .collect();
        let candidate_segments = pending_segments.len();
        ScanJob {
            query,
            pending_segments,
            candidate_segments,
            pruned_segments: pruned,
            scanned_segments: 0,
            matches: Vec::new(),
            total_matched: 0,
            truncated: false,
            hot_scanned: false,
        }
    }

    /// Advance a [`ScanJob`] by scanning hot RAM buffers (first call) and up to
    /// `max_segments` immutable `.bcp` segments. Returns `true` when finished.
    pub fn step_scan<B: FileBackend>(
        &self,
        backend: &B,
        job: &mut ScanJob,
        max_segments: usize,
    ) -> bool {
        if job.query.is_unsatisfiable() {
            job.hot_scanned = true;
            job.pending_segments.clear();
            return true;
        }

        let sort_and_trim = |job: &mut ScanJob| {
            if job.matches.len() > 1 {
                job.matches.sort_by(|a, b| {
                    b.time_sec
                        .cmp(&a.time_sec)
                        .then_with(|| b.seq_id.cmp(&a.seq_id))
                });
            }
            if let Some(limit) = job.query.limit
                && !job.query.count_only
                && job.matches.len() > limit
            {
                job.matches.truncate(limit);
                job.truncated = true;
            }
        };

        if !job.hot_scanned {
            job.hot_scanned = true;
            let mut world_ids: Vec<u16> = match job.query.target_world_id() {
                Some(wid) => vec![wid],
                None => self.hot.keys().copied().collect(),
            };
            world_ids.sort_unstable();
            for wid in world_ids {
                if let Some(st) = self.hot.get(&wid) {
                    let mut min_kept = if let Some(limit) = job.query.limit
                        && !job.query.count_only
                        && job.matches.len() >= limit
                    {
                        job.matches.last().map(|e| e.time_sec)
                    } else {
                        None
                    };
                    let mut pushed_any = false;
                    for ev in st.events.iter().rev() {
                        if event_matches(wid, ev, &job.query) {
                            job.total_matched += 1;
                            if !job.query.count_only {
                                if min_kept.is_some_and(|mk| ev.time_sec < mk) {
                                    job.truncated = true;
                                } else {
                                    job.matches.push(self.resolve(wid, ev));
                                    pushed_any = true;
                                    if let Some(limit) = job.query.limit
                                        && (min_kept.is_none() && job.matches.len() == limit
                                            || job.matches.len() >= limit.saturating_mul(2))
                                    {
                                        sort_and_trim(job);
                                        min_kept = job.matches.last().map(|e| e.time_sec);
                                        pushed_any = false;
                                    }
                                }
                            }
                        }
                    }
                    if pushed_any && job.query.limit.is_some_and(|l| job.matches.len() >= l) {
                        sort_and_trim(job);
                    }
                }
            }
            if !job.query.count_only && job.matches.len() > 1 {
                sort_and_trim(job);
            }
        }

        let budget = max_segments.max(1);
        for _ in 0..budget {
            let mut min_kept = if let Some(limit) = job.query.limit
                && !job.query.count_only
                && job.matches.len() >= limit
            {
                job.matches.last().map(|e| e.time_sec)
            } else {
                None
            };
            if let Some(mk) = min_kept
                && let Some(&(_, _, next_max_time)) = job.pending_segments.last()
                && next_max_time < mk
            {
                job.truncated = true;
                job.pending_segments.clear();
                break;
            }
            let Some((world_id, seq, _)) = job.pending_segments.pop() else {
                break;
            };
            job.scanned_segments += 1;
            let Some(bytes) = backend.read_file(&segment_path(world_id, seq)) else {
                continue;
            };
            let Ok((_, events)) = decode_segment(&bytes) else {
                continue;
            };
            let mut pushed_any = false;
            for ev in events.iter().rev() {
                if event_matches(world_id, ev, &job.query) {
                    job.total_matched += 1;
                    if !job.query.count_only {
                        if min_kept.is_some_and(|mk| ev.time_sec < mk) {
                            job.truncated = true;
                        } else {
                            job.matches.push(self.resolve(world_id, ev));
                            pushed_any = true;
                            if let Some(limit) = job.query.limit
                                && (min_kept.is_none() && job.matches.len() == limit
                                    || job.matches.len() >= limit.saturating_mul(2))
                            {
                                sort_and_trim(job);
                                min_kept = job.matches.last().map(|e| e.time_sec);
                                pushed_any = false;
                            }
                        }
                    }
                }
            }
            if pushed_any && job.query.limit.is_some_and(|l| job.matches.len() >= l) {
                sort_and_trim(job);
            }
        }

        if job.is_done() && job.matches.len() > 1 {
            // Ensure deterministic newest-first order across multiple worlds/segments.
            sort_and_trim(job);
        }
        job.is_done()
    }

    /// Run a scan to completion synchronously (ideal for unit tests and single-block `/co inspect`).
    pub fn query_sync<B: FileBackend>(&self, backend: &B, query: LookupQuery) -> ScanJob {
        let mut job = self.start_scan(query);
        while !self.step_scan(backend, &mut job, 16) {}
        job
    }

    pub fn is_rolled_back(&self, world_id: u16, seq_id: u64) -> bool {
        self.rollbacks
            .get(&world_id)
            .is_some_and(|l| l.is_rolled_back(seq_id))
    }

    pub fn mark_rolled_back<B: FileBackend>(
        &mut self,
        backend: &mut B,
        world_id: u16,
        seq_ids: &[u64],
    ) -> Result<(), String> {
        let ledger = self.rollbacks.entry(world_id).or_default();
        ledger.mark_many(seq_ids);
        self.flush_dirty_rollbacks(backend)
    }

    pub fn clear_rolled_back<B: FileBackend>(
        &mut self,
        backend: &mut B,
        world_id: u16,
        seq_ids: &[u64],
    ) -> Result<(), String> {
        if let Some(ledger) = self.rollbacks.get_mut(&world_id) {
            ledger.clear_many(seq_ids);
        }
        self.flush_dirty_rollbacks(backend)
    }

    /// Purge events strictly older than `cutoff_sec` (optionally scoped to `world_filter`).
    ///
    /// Whole segments with `max_time < cutoff_sec` are unlinked in O(1) — zero VACUUM needed.
    /// When `optimize` is true, boundary segments straddling `cutoff_sec` are repacked cleanly.
    pub fn purge<B: FileBackend>(
        &mut self,
        backend: &mut B,
        cutoff_sec: i64,
        world_filter: Option<u16>,
        optimize: bool,
    ) -> Result<PurgeReport, String> {
        let mut report = PurgeReport::default();
        let mut kept: Vec<SegmentMeta> = Vec::with_capacity(self.segments.len());

        let old_segments = std::mem::take(&mut self.segments);
        for seg in old_segments {
            let matches_world = world_filter.is_none_or(|w| w == seg.world_id);
            if !matches_world {
                kept.push(seg);
                continue;
            }
            if seg.max_time < cutoff_sec {
                backend.remove_file(&seg.file_path());
                report.segments_dropped += 1;
                report.events_removed += u64::from(seg.event_count);
                report.bytes_freed += u64::from(seg.file_bytes);
            } else if optimize && seg.min_time < cutoff_sec {
                if let Some(raw) = backend.read_file(&seg.file_path())
                    && let Ok((_, evs)) = decode_segment(&raw)
                {
                    let orig_count = evs.len() as u64;
                    let surviving: Vec<RawEvent> =
                        evs.into_iter().filter(|e| e.time_sec >= cutoff_sec).collect();
                    let removed = orig_count.saturating_sub(surviving.len() as u64);
                    if surviving.is_empty() {
                        backend.remove_file(&seg.file_path());
                        report.segments_dropped += 1;
                        report.events_removed += orig_count;
                        report.bytes_freed += u64::from(seg.file_bytes);
                    } else if removed > 0 {
                        let (new_meta, new_bytes) = encode_segment(
                            seg.world_id,
                            seg.seq,
                            &surviving,
                            self.config.compression_level,
                        )?;
                        let freed = u64::from(seg.file_bytes).saturating_sub(new_bytes.len() as u64);
                        backend.write_file(&seg.file_path(), new_bytes)?;
                        report.segments_repacked += 1;
                        report.events_removed += removed;
                        report.bytes_freed += freed;
                        kept.push(new_meta);
                    } else {
                        kept.push(seg);
                    }
                } else {
                    kept.push(seg);
                }
            } else {
                kept.push(seg);
            }
        }
        self.segments = kept;

        // Also trim matching hot buffers + rewrite their WAL cleanly.
        let hot_wids: Vec<u16> = self.hot.keys().copied().collect();
        for wid in hot_wids {
            if world_filter.is_some_and(|w| w != wid) {
                continue;
            }
            if let Some(st) = self.hot.get_mut(&wid) {
                let before = st.events.len();
                st.events.retain(|e| e.time_sec >= cutoff_sec);
                let removed = before.saturating_sub(st.events.len());
                if removed > 0 {
                    report.events_removed += removed as u64;
                    let old_wal = st.wal_bytes;
                    if st.events.is_empty() {
                        backend.remove_file(&wal_path(wid));
                        st.events.shrink_to_fit();
                        st.wal_flushed_len = 0;
                        st.wal_bytes = 0;
                        st.wal_needs_rewrite = false;
                        report.bytes_freed += old_wal;
                    } else {
                        if st.events.capacity() > HOT_EVENTS_GROW_STEP
                            && st.events.len() <= HOT_EVENTS_GROW_STEP
                        {
                            st.events.shrink_to(HOT_EVENTS_GROW_STEP);
                        }
                        let new_len = write_chunked_wal(backend, wid, &st.events)?;
                        st.wal_flushed_len = st.events.len();
                        st.wal_bytes = new_len;
                        st.wal_needs_rewrite = false;
                        report.bytes_freed += old_wal.saturating_sub(new_len);
                    }
                }
            }
        }

        // Prune rollback ledgers below each world's oldest surviving seq_id.
        for w in self.dict.worlds() {
            if world_filter.is_some_and(|wf| wf != w.id) {
                continue;
            }
            let min_seg = self
                .segments
                .iter()
                .filter(|s| s.world_id == w.id)
                .map(|s| s.first_seq_id)
                .min();
            let min_hot = self
                .hot
                .get(&w.id)
                .and_then(|st| st.events.first().map(|e| e.seq_id));
            let min_surviving = match (min_seg, min_hot) {
                (Some(a), Some(b)) => a.min(b),
                (Some(a), None) => a,
                (None, Some(b)) => b,
                (None, None) => u64::MAX,
            };
            if let Some(ledger) = self.rollbacks.get_mut(&w.id) {
                ledger.prune_below(min_surviving);
            }
        }

        self.flush_dirty_rollbacks(backend)?;
        self.persist_manifest(backend)?;
        Ok(report)
    }

    /// Instantly drop ALL history for a single world (O(segments_in_world) unlink, zero VACUUM).
    pub fn drop_world_history<B: FileBackend>(
        &mut self,
        backend: &mut B,
        world_id: u16,
    ) -> Result<PurgeReport, String> {
        self.purge(backend, i64::MAX, Some(world_id), false)
    }

    pub fn stats(&self) -> StoreStats {
        let mut by_world: BTreeMap<u16, WorldStats> = BTreeMap::new();
        for w in self.dict.worlds() {
            by_world.insert(
                w.id,
                WorldStats {
                    world_id: w.id,
                    world_key: w.key.clone(),
                    world_name: w.name.clone(),
                    segment_count: 0,
                    segment_events: 0,
                    hot_events: 0,
                    segment_bytes: 0,
                    wal_bytes: 0,
                },
            );
        }
        let mut segment_events = 0u64;
        let mut segment_bytes = 0u64;
        for seg in &self.segments {
            segment_events += u64::from(seg.event_count);
            segment_bytes += u64::from(seg.file_bytes);
            if let Some(ws) = by_world.get_mut(&seg.world_id) {
                ws.segment_count += 1;
                ws.segment_events += u64::from(seg.event_count);
                ws.segment_bytes += u64::from(seg.file_bytes);
            }
        }
        let mut hot_events = 0usize;
        let mut wal_bytes = 0u64;
        for (&wid, st) in &self.hot {
            hot_events += st.events.len();
            wal_bytes += st.wal_bytes;
            if let Some(ws) = by_world.get_mut(&wid) {
                ws.hot_events += st.events.len();
                ws.wal_bytes += st.wal_bytes;
            }
        }
        let total_events = segment_events + hot_events as u64;
        let meta_bytes = self.dict_bytes + self.manifest_bytes;
        let total_disk_bytes = segment_bytes + wal_bytes + meta_bytes;
        let bytes_per_event = if total_events > 0 {
            total_disk_bytes as f64 / total_events as f64
        } else {
            0.0
        };
        StoreStats {
            total_events,
            segment_count: self.segments.len(),
            hot_events,
            segment_bytes,
            wal_bytes,
            meta_bytes,
            total_disk_bytes,
            bytes_per_event,
            worlds: by_world.into_values().collect(),
            actor_count: self.dict.actor_count(),
            symbol_count: self.dict.symbol_count(),
        }
    }

    fn resolve(&self, world_id: u16, ev: &RawEvent) -> ResolvedEvent {
        let (world_key, world_name) = self
            .dict
            .world(world_id)
            .map(|w| (w.key.clone(), w.name.clone()))
            .unwrap_or_else(|| (format!("world_{world_id}"), format!("world_{world_id}")));
        ResolvedEvent {
            world_id,
            world_key,
            world_name,
            seq_id: ev.seq_id,
            time_sec: ev.time_sec,
            actor_id: ev.actor_id,
            actor_name: self.dict.actor_name(ev.actor_id).to_string(),
            x: ev.x,
            y: ev.y,
            z: ev.z,
            kind: ev.kind,
            old_symbol: self.dict.symbol(ev.old_sym).to_string(),
            new_symbol: self.dict.symbol(ev.new_sym).to_string(),
            amount: ev.amount,
            text: ev.text.clone(),
            rolled_back: self.is_rolled_back(world_id, ev.seq_id),
        }
    }

    fn flush_dirty_rollbacks<B: FileBackend>(&mut self, backend: &mut B) -> Result<(), String> {
        for (&wid, ledger) in &mut self.rollbacks {
            if ledger.is_dirty() {
                backend.write_file(&rb_path(wid), ledger.encode())?;
                ledger.clear_dirty();
            }
        }
        Ok(())
    }

    fn persist_manifest<B: FileBackend>(&mut self, backend: &mut B) -> Result<(), String> {
        let mut next_seg_seq: Vec<(u16, u32)> = self
            .hot
            .iter()
            .map(|(&wid, st)| (wid, st.next_seg_seq))
            .collect();
        next_seg_seq.sort_unstable();
        let mut next_event_id: Vec<(u16, u64)> = self
            .hot
            .iter()
            .map(|(&wid, st)| (wid, st.next_seq_id))
            .collect();
        next_event_id.sort_unstable();
        let m = Manifest {
            next_seg_seq,
            next_event_id,
            segments: self.segments.clone(),
        };
        let encoded = m.encode();
        self.manifest_bytes = encoded.len() as u64;
        backend.write_file(MANIFEST_FILE, encoded)?;
        self.manifest_dirty = false;
        Ok(())
    }
}
