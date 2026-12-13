//! Host-agnostic columnar store (`BlockLogStore`) + incremental scan cursor.
//!
//! All I/O passes through [`FileBackend`], so unit tests run directly against an
//! in-memory or tempdir backend while the WASM guest delegates 1:1 to `storage.wit`.

use std::collections::{BTreeMap, HashMap};

use crate::config::BlockLogConfig;
use crate::dict::{DictEncodeJob, GlobalDict};
use crate::model::{ActionKind, RawEvent, ResolvedEvent};
use crate::query::{LookupQuery, event_matches, segment_may_match};
use crate::rollback_log::RollbackLedger;
use crate::segment::{
    Manifest, ManifestEncodeJob, SegmentMeta, decode_segment, decode_wal_with_status,
    encode_segment, encode_wal_frame, parse_wal_file_name, rb_path, segment_path, wal_path,
    wal_path_for_base,
};

pub const DICT_FILE: &str = "dict.bin";
pub const MANIFEST_FILE: &str = "manifest.bin";
/// Linear growth step for the per-world hot buffer once past small initial capacity,
/// preventing multi-MiB contiguous `Vec` doubling spikes in WASM linear memory.
const HOT_EVENTS_GROW_STEP: usize = 4_096;
/// Maximum events serialized into a single WAL frame so burst flushes stay bounded in RAM.
const WAL_FRAME_CHUNK_EVENTS: usize = 4_096;

/// Hard per-callback maintenance budgets. One [`BlockLogStore::step_maintenance`]
/// call performs at most one unit of work, each bounded by one of these, so a
/// single housekeeping/task callback on a loaded history stays well inside a
/// 25 ms guest-CPU budget no matter how many events or segments are stored.
/// The synchronous `flush_wal` / `seal_world` / `flush_on_shutdown` drivers
/// loop the same steps to completion for callers (tests, manual compact)
/// that are not on a bounded callback.
pub const MAINTENANCE_WAL_CHUNK_EVENTS: usize = WAL_FRAME_CHUNK_EVENTS;
/// Events column-encoded + DEFLATE-compressed into one `.bcp` segment chunk
/// per maintenance step. A full `segment_target_events` buffer (live: 65,536)
/// is sealed as a session of these chunks across successive steps; each
/// chunk is one ordinary, readable `BCP1` segment file.
pub const MAINTENANCE_SEAL_CHUNK_EVENTS: usize = 2_048;
/// Approximate output bytes encoded per dict/manifest maintenance step.
pub const MAINTENANCE_ENCODE_BUDGET_BYTES: usize = 64 * 1024;
/// Segment metadata entries examined (drop/keep decisions) per purge step.
/// Metadata-only decisions are cheap; a boundary-segment decode/repack or a
/// repacked chunk encode always ends the step early (see the purge job).
pub const MAINTENANCE_PURGE_SEGMENTS_PER_STEP: usize = 16;
/// Hot-buffer events trimmed (filtered) per purge step.
pub const MAINTENANCE_PURGE_HOT_CHUNK_EVENTS: usize = 4_096;
/// Hot-buffer events examined per `step_scan` call (the scan-stepper ticks
/// once per server tick, so a huge hot buffer is drained over many ticks).
const HOT_SCAN_CHUNK_EVENTS: usize = 4_096;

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

#[derive(Debug, Default)]
struct WorldHotState {
    /// Uncompacted events kept in RAM (also appended to `w/<wid>/wal.bcp` every few seconds).
    events: Vec<RawEvent>,
    /// Index into `events` of the first event not yet appended to `wal.bcp`.
    wal_flushed_len: usize,
    /// Approximate on-disk size of `wal.bcp`.
    wal_bytes: u64,
    /// True when the active WAL had a torn tail or stale already-sealed frames
    /// on startup and must be rewritten (not appended to) until the rewrite
    /// snapshot has been fully re-encoded.
    wal_needs_rewrite: bool,
    /// Base sequence of the active WAL file (`0` = legacy `wal.bcp`). Rotated
    /// when a seal session starts so appends during sealing land in a new
    /// file while the old file (holding the session's events) stays intact
    /// until those segments are manifest-persisted.
    wal_base_seq: u64,
    /// Incremental WAL-rewrite progress: events `[0..rewrite_len]` of the hot
    /// buffer are being re-encoded into the active WAL, `rewrite_cursor`
    /// events done. Events recorded during a rewrite sit past `rewrite_len`
    /// and are appended normally once the rewrite completes.
    rewrite_active: bool,
    rewrite_cursor: usize,
    rewrite_len: usize,
    /// Base sequence of the scratch WAL generation an in-progress rewrite
    /// is encoding into. The pre-existing generation(s) stay byte-for-byte
    /// intact until the scratch file is complete; only then does
    /// `wal_base_seq` switch and the old generations get removed, so a
    /// crash or write error mid-rewrite can never tear the live WAL.
    rewrite_base_seq: Option<u64>,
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
    /// Candidate `(world_id, seq)` pairs (sorted oldest-to-newest so `pop()` visits newest first)
    /// whose Bloom filters & bounds matched `query`. Avoids cloning per-segment Bloom buffers.
    pending_segments: Vec<(u16, u32)>,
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
    /// Hot-scan progress. Stage 0 = seal-session remainder (if any), stage 1
    /// = per-world hot buffers, stage 2 = done. `hot_pos` counts events
    /// already examined from the *end* of the current buffer, so a hot
    /// buffer of any size is drained `HOT_SCAN_CHUNK_EVENTS` at a time
    /// instead of in one stepper call.
    hot_stage: u8,
    hot_worlds: Vec<u16>,
    hot_world_idx: usize,
    hot_pos: usize,
}

impl ScanJob {
    pub fn is_done(&self) -> bool {
        self.hot_stage >= 2 && self.pending_segments.is_empty()
    }
}

/// One bounded unit of background maintenance performed by
/// [`BlockLogStore::step_maintenance`]. Callers that must stay inside a
/// per-callback CPU budget loop this until `Idle` or their budget expires.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MaintenanceStep {
    /// No dict/WAL/seal/manifest/rollback work is pending.
    Idle,
    /// Advanced the incremental `dict.bin` encode by `bytes` output bytes.
    DictEncodeProgress { bytes: usize, done: bool },
    /// Re-encoded `events` hot events of a WAL rewrite chunk.
    WalRewriteProgress { world_id: u16, events: usize, done: bool },
    /// Appended `events` pending hot events to a world's WAL.
    WalAppended { world_id: u16, events: usize },
    /// Sealed one chunk (`events` <= `MAINTENANCE_SEAL_CHUNK_EVENTS`) of a
    /// seal session into a new `.bcp` segment file.
    SegmentSealed {
        world_id: u16,
        segment_seq: u32,
        events: usize,
        session_done: bool,
        session_segments: usize,
        session_events: usize,
    },
    /// Advanced the incremental `manifest.bin` encode by `bytes` output bytes.
    ManifestEncodeProgress { bytes: usize, done: bool },
    /// One bounded purge unit: `segments_examined` segment metadata
    /// decisions plus at most one decode/repack/hot chunk of `events`
    /// encoded or trimmed events. `done` marks the finishing step.
    PurgeProgress {
        segments_examined: usize,
        events: usize,
        done: bool,
    },
    /// Persisted one world's dirty rollback ledger.
    RollbacksPersisted { worlds: usize },
}

/// In-flight chunked sealing of one world's frozen hot buffer.
///
/// Created by moving the world's whole hot `Vec` into the session (O(1));
/// events recorded afterwards start a fresh hot buffer. The unsealed
/// remainder stays queryable through `step_scan` exactly once (sealed
/// chunks are ordinary segments, the remainder is scanned as a pseudo-hot
/// buffer), so lookups never miss or double-count events mid-session.
struct SealSession {
    world_id: u16,
    events: Vec<RawEvent>,
    cursor: usize,
    /// WAL file holding this session's (already flushed) events. Removed
    /// only after the session's segments are in a persisted manifest.
    old_wal_path: String,
    sealed_segments: usize,
    sealed_events: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PurgePhase {
    /// Drive any in-flight seal session to completion first so its events
    /// become ordinary segments the segment phase can drop/repack.
    Seal,
    Segments,
    Hot,
    Prune,
    Done,
}

/// In-flight repack of one boundary segment: survivors are encoded in
/// `MAINTENANCE_SEAL_CHUNK_EVENTS` chunks into NEW segment files and only
/// swapped into the segment list once every chunk is written. The old
/// segment file stays intact (and listed) until the swap, and its removal
/// is deferred until a clean manifest persists the replacement — a crash
/// mid-repack orphans the new chunk files (ignored on open) and loses
/// nothing.
struct RepackJob {
    seg_index: usize,
    survivors: Vec<RawEvent>,
    cursor: usize,
    new_metas: Vec<SegmentMeta>,
}

/// Incremental purge job stepped by [`BlockLogStore::step_maintenance`]:
/// one bounded unit per step, so `/co purge` over a loaded history runs
/// across callbacks instead of inside whichever callback issued it.
struct PurgeJob {
    cutoff_sec: i64,
    world_filter: Option<u16>,
    optimize: bool,
    report: PurgeReport,
    phase: PurgePhase,
    seg_cursor: usize,
    repack: Option<RepackJob>,
    hot_worlds: Vec<u16>,
    hot_idx: usize,
    /// Snapshot prefix length (`[0..hot_snapshot_len]`) being compacted in
    /// the current world; events appended at `>= hot_snapshot_len` during
    /// purge remain intact after the compacted prefix.
    hot_snapshot_len: usize,
    /// Read cursor within `[0..hot_snapshot_len]`: indices `[0..hot_read]`
    /// have been examined.
    hot_read: usize,
    /// Write cursor within `[0..hot_read]`: indices `[0..hot_write]` hold
    /// compacted survivors in original order, while `[hot_write..hot_read]`
    /// is the uncollapsed gap of removed events drained once at world finish.
    hot_write: usize,
    hot_started: bool,
    hot_removed_world: usize,
    hot_wal_invalidated: bool,
    prune_worlds: Vec<u16>,
    prune_idx: usize,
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
    seal_session: Option<SealSession>,
    /// Set by the plugin while a scan job is active: chunk sealing pauses so
    /// a scan's segment snapshot and its chunked hot/session scan observe
    /// each event exactly once. Cleared when the scan finishes (and forced
    /// off by `flush_on_shutdown`).
    seal_paused: bool,
    /// Worlds queued by `request_seal` (manual compact) ahead of the
    /// size-triggered seal candidate.
    seal_queue: Vec<u16>,
    /// Pre-rotation WAL files to unlink once a clean manifest (with no
    /// active session for that world) has been persisted.
    pending_wal_removals: Vec<(u16, String)>,
    /// Retired segment files to unlink only once a clean manifest has
    /// committed the purge, including wholly expired segments.
    pending_segment_removals: Vec<String>,
    purge_job: Option<PurgeJob>,
    completed_purge_report: Option<PurgeReport>,
    dict_enc: Option<DictEncodeJob>,
    manifest_enc: Option<ManifestEncodeJob>,
    /// Round-robin cursor over maintenance categories / WAL worlds.
    maintenance_cursor: usize,
    wal_cursor: Option<u16>,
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
            // Replay every WAL generation for this world in base order: the
            // legacy wal.bcp plus any wal_<seq>.bcp rotated in by seal
            // sessions. Generations partition the sequence range, but a
            // crash mid-rewrite can leave overlapping frames, so the merge
            // is sorted and deduplicated by seq_id regardless.
            let mut wal_files: Vec<(u64, Vec<u8>)> = Vec::new();
            for name in backend.list_files(&format!("w/{}", w.id)) {
                if let Some(base) = parse_wal_file_name(&name) {
                    let path = format!("w/{}/{name}", w.id);
                    if let Some(bytes) = backend.read_file(&path) {
                        wal_files.push((base, bytes));
                    }
                }
            }
            if wal_files.is_empty()
                && let Some(bytes) = backend.read_file(&wal_path(w.id))
            {
                wal_files.push((0, bytes));
            }
            wal_files.sort_by_key(|(base, _)| *base);
            if !wal_files.is_empty() {
                let total_wal_len: u64 = wal_files.iter().map(|(_, b)| b.len() as u64).sum();
                let active_base = wal_files.last().map(|(b, _)| *b).unwrap_or(0);
                let active_len = wal_files.last().map(|(_, b)| b.len() as u64).unwrap_or(0);
                let max_sealed = max_sealed_seq_by_world.get(&w.id).copied().unwrap_or(0);
                let mut replayed: Vec<RawEvent> = Vec::new();
                let mut had_trailing_garbage = false;
                for (_, bytes) in &wal_files {
                    let (mut evs, garbage) = decode_wal_with_status(bytes);
                    had_trailing_garbage |= garbage;
                    replayed.append(&mut evs);
                }
                let raw_replayed_len = replayed.len();
                replayed.sort_unstable_by_key(|e| e.seq_id);
                replayed.dedup_by(|a, b| a.seq_id == b.seq_id);
                // Deduplicate any WAL events already persisted inside a sealed segment
                // (e.g., if a crash occurred after writing manifest.bin but before unlinking wal.bcp).
                if max_sealed > 0 {
                    replayed.retain(|e| e.seq_id > max_sealed);
                }
                let had_stale_events = replayed.len() < raw_replayed_len;
                let needs_rewrite = had_trailing_garbage
                    || had_stale_events
                    || wal_files.len() > 1
                    || (replayed.is_empty() && total_wal_len > 0);
                if !replayed.is_empty() {
                    let entry = hot.entry(w.id).or_default();
                    let max_id = replayed.iter().map(|e| e.seq_id).max().unwrap_or(0);
                    entry.next_seq_id = entry.next_seq_id.max(max_id.saturating_add(1));
                    entry.wal_flushed_len = replayed.len();
                    entry.wal_bytes = active_len;
                    entry.wal_base_seq = active_base;
                    entry.wal_needs_rewrite = needs_rewrite;
                    entry.events = replayed;
                } else if needs_rewrite {
                    let entry = hot.entry(w.id).or_default();
                    entry.wal_bytes = total_wal_len;
                    entry.wal_base_seq = active_base;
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
            seal_paused: false,
            seal_session: None,
            seal_queue: Vec::new(),
            pending_wal_removals: Vec::new(),
            pending_segment_removals: Vec::new(),
            purge_job: None,
            completed_purge_report: None,
            dict_enc: None,
            manifest_enc: None,
            maintenance_cursor: 0,
            wal_cursor: None,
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

    // -----------------------------------------------------------------------
    // Bounded maintenance engine
    //
    // Every housekeeping callback must finish inside the guest CPU budget
    // (25 ms by default) even on a loaded history: a 65,536-event seal, a
    // multi-megabyte manifest encode, and a whole-dict encode are each far
    // over budget as single units. `step_maintenance` performs exactly one
    // bounded unit per call (round-robin across categories so no category
    // starves); the synchronous drivers below loop the same units to
    // completion. On-disk formats are unchanged: chunks are ordinary
    // WAL frames / BCP1 segments, dict and manifest encoders are
    // byte-identical to the historical whole-buffer encoders.
    // -----------------------------------------------------------------------

    fn dict_pending(&self) -> bool {
        self.dict_enc.is_some() || self.dict.is_dirty()
    }

    fn rewrite_pending(&self) -> bool {
        self.hot.values().any(|st| st.wal_needs_rewrite)
    }

    fn append_pending(&self) -> bool {
        self.hot
            .values()
            .any(|st| !st.wal_needs_rewrite && st.wal_flushed_len < st.events.len())
    }

    fn manifest_pending(&self) -> bool {
        self.manifest_enc.is_some()
            || self.manifest_dirty
            || !self.pending_segment_removals.is_empty()
            || self
                .pending_wal_removals
                .iter()
                .any(|(wid, _)| self.seal_session.as_ref().is_none_or(|s| s.world_id != *wid))
    }

    fn rollbacks_pending(&self) -> bool {
        self.rollbacks.values().any(|l| l.is_dirty())
    }

    /// True when no maintenance unit is pending (housekeeping can idle).
    pub fn is_maintenance_idle(&self) -> bool {
        !self.dict_pending()
            && !self.rewrite_pending()
            && !self.append_pending()
            && !self.manifest_pending()
            && !self.rollbacks_pending()
            && self.purge_job.is_none()
            && (self.seal_paused || (self.seal_session.is_none() && self.seal_candidate().is_none()))
    }

    pub fn set_seal_paused(&mut self, paused: bool) {
        self.seal_paused = paused;
    }

    pub fn seal_paused(&self) -> bool {
        self.seal_paused
    }

    pub fn has_seal_session(&self) -> bool {
        self.seal_session.is_some()
    }

    /// Queue `world_id` for a seal session ahead of the size-triggered
    /// candidate (used by manual `/co compact` on large buffers).
    pub fn request_seal(&mut self, world_id: u16) {
        if self.seal_session.as_ref().is_some_and(|s| s.world_id == world_id)
            || self.seal_queue.contains(&world_id)
        {
            return;
        }
        if self
            .hot
            .get(&world_id)
            .is_some_and(|st| !st.events.is_empty())
        {
            self.seal_queue.push(world_id);
        }
    }

    fn seal_candidate(&self) -> Option<u16> {
        for &wid in &self.seal_queue {
            if let Some(st) = self.hot.get(&wid)
                && !st.events.is_empty()
                && !st.wal_needs_rewrite
                && st.wal_flushed_len >= st.events.len()
            {
                return Some(wid);
            }
        }
        self.ready_world(true)
    }

    /// Largest hot buffer at or over the segment target (ties: smallest
    /// world id, for determinism). With `wal_clean`, only worlds whose hot
    /// events are fully WAL-flushed and not awaiting a rewrite qualify.
    fn ready_world(&self, wal_clean: bool) -> Option<u16> {
        let target = self.config.segment_target_events;
        let mut best: Option<(usize, u16)> = None;
        for (&wid, st) in &self.hot {
            if st.events.len() < target {
                continue;
            }
            if wal_clean && (st.wal_needs_rewrite || st.wal_flushed_len < st.events.len()) {
                continue;
            }
            match best {
                None => best = Some((st.events.len(), wid)),
                Some((blen, bwid)) if st.events.len() > blen || (st.events.len() == blen && wid < bwid) => {
                    best = Some((st.events.len(), wid));
                }
                _ => {}
            }
        }
        best.map(|(_, wid)| wid)
    }

    /// Move one world's whole hot buffer into a new seal session and rotate
    /// its active WAL to a fresh generation file. Requires the world's hot
    /// events to be fully WAL-flushed (they then live in the old WAL file,
    /// which is retained until the session's segments are persisted).
    fn start_seal_session(&mut self, wid: u16) -> bool {
        let Some(entry) = self.hot.get_mut(&wid) else {
            return false;
        };
        if entry.events.is_empty()
            || entry.wal_needs_rewrite
            || entry.wal_flushed_len < entry.events.len()
        {
            return false;
        }
        let events = std::mem::take(&mut entry.events);
        let old_base = entry.wal_base_seq;
        let new_base = entry.next_seq_id;
        let old_path = if new_base == old_base {
            String::new()
        } else {
            wal_path_for_base(wid, old_base)
        };
        entry.wal_base_seq = new_base;
        entry.wal_flushed_len = 0;
        entry.wal_bytes = 0;
        entry.rewrite_base_seq = None;
        if let Some(pos) = self.seal_queue.iter().position(|w| *w == wid) {
            self.seal_queue.remove(pos);
        }
        self.seal_session = Some(SealSession {
            world_id: wid,
            events,
            cursor: 0,
            old_wal_path: old_path,
            sealed_segments: 0,
            sealed_events: 0,
        });
        true
    }

    /// Seal the next chunk of the active (or newly started) seal session.
    fn seal_next_chunk<B: FileBackend>(
        &mut self,
        backend: &mut B,
    ) -> Result<Option<(SegmentMeta, MaintenanceStep)>, String> {
        if self.seal_session.is_none() {
            let Some(wid) = self.seal_candidate() else {
                return Ok(None);
            };
            if !self.start_seal_session(wid) {
                return Ok(None);
            }
        }
        let mut sess = self.seal_session.take().unwrap();
        let wid = sess.world_id;
        let start = sess.cursor;
        let end = (start + MAINTENANCE_SEAL_CHUNK_EVENTS).min(sess.events.len());
        let chunk_len = end.saturating_sub(start);
        let Some(entry) = self.hot.get_mut(&wid) else {
            self.seal_session = Some(sess);
            return Err("seal session world missing from hot state".into());
        };
        let seq = entry.next_seg_seq;
        let (meta, bytes) = encode_segment(
            wid,
            seq,
            &sess.events[start..end],
            self.config.compression_level,
        )?;
        backend.write_file(&segment_path(wid, seq), bytes)?;
        entry.next_seg_seq = seq.saturating_add(1);
        sess.cursor = end;
        sess.sealed_segments += 1;
        sess.sealed_events += chunk_len;
        let done = sess.cursor >= sess.events.len();
        let step = MaintenanceStep::SegmentSealed {
            world_id: wid,
            segment_seq: seq,
            events: chunk_len,
            session_done: done,
            session_segments: sess.sealed_segments,
            session_events: sess.sealed_events,
        };
        self.segments.push(meta.clone());
        self.manifest_dirty = true;
        if done {
            if !sess.old_wal_path.is_empty() {
                self.pending_wal_removals.push((wid, sess.old_wal_path));
            }
        } else {
            self.seal_session = Some(sess);
        }
        Ok(Some((meta, step)))
    }

    fn step_dict_encode<B: FileBackend>(
        &mut self,
        backend: &mut B,
    ) -> Result<Option<MaintenanceStep>, String> {
        if self.dict_enc.is_none() && !self.dict.is_dirty() {
            return Ok(None);
        }
        let mut job = match self.dict_enc.take() {
            Some(j) => j,
            None => self.dict.encode_start(),
        };
        let before = job.buf_len();
        let done = self.dict.advance_encode(&mut job, MAINTENANCE_ENCODE_BUDGET_BYTES);
        let bytes = job.buf_len().saturating_sub(before);
        if done {
            let epoch_ok = self.dict.mutation_epoch() == job.epoch();
            let buf = job.into_bytes();
            self.dict_bytes = buf.len() as u64;
            backend.write_file(DICT_FILE, buf)?;
            if epoch_ok {
                self.dict.clear_dirty();
            }
        } else {
            self.dict_enc = Some(job);
        }
        Ok(Some(MaintenanceStep::DictEncodeProgress { bytes, done }))
    }

    fn manifest_lists(&self) -> (Vec<(u16, u32)>, Vec<(u16, u64)>) {
        let mut next_seg_seq: Vec<(u16, u32)> =
            self.hot.iter().map(|(&wid, st)| (wid, st.next_seg_seq)).collect();
        next_seg_seq.sort_unstable();
        let mut next_event_id: Vec<(u16, u64)> =
            self.hot.iter().map(|(&wid, st)| (wid, st.next_seq_id)).collect();
        next_event_id.sort_unstable();
        (next_seg_seq, next_event_id)
    }

    /// WAL file paths for `wid` that still back unmanifested sealed/sealing
    /// events and must not be unlinked until `drain_pending_wal_removals`
    /// runs after a clean manifest commit.
    fn protected_wal_paths(&self, wid: u16) -> Vec<String> {
        let mut protected = Vec::new();
        if let Some(sess) = &self.seal_session
            && sess.world_id == wid
            && !sess.old_wal_path.is_empty()
        {
            protected.push(sess.old_wal_path.clone());
        }
        for (w, path) in &self.pending_wal_removals {
            if *w == wid && !path.is_empty() {
                protected.push(path.clone());
            }
        }
        protected
    }

    /// If an incremental hot purge currently holds an uncollapsed gap
    /// `[hot_write..hot_read)` inside `wid`'s hot buffer, return that range.
    fn hot_purge_gap(&self, wid: u16) -> Option<(usize, usize)> {
        let job = self.purge_job.as_ref()?;
        if job.phase == PurgePhase::Hot
            && job.hot_started
            && job.hot_worlds.get(job.hot_idx) == Some(&wid)
            && job.hot_write < job.hot_read
        {
            Some((job.hot_write, job.hot_read))
        } else {
            None
        }
    }

    fn drain_pending_wal_removals<B: FileBackend>(&mut self, backend: &mut B) {
        let pending = std::mem::take(&mut self.pending_wal_removals);
        for (wid, path) in pending {
            let session_active = self
                .seal_session
                .as_ref()
                .is_some_and(|s| s.world_id == wid);
            if session_active {
                self.pending_wal_removals.push((wid, path));
            } else if !path.is_empty() {
                backend.remove_file(&path);
            }
        }
    }

    fn drain_pending_segment_removals<B: FileBackend>(&mut self, backend: &mut B) {
        for _ in 0..MAINTENANCE_PURGE_SEGMENTS_PER_STEP {
            let Some(path) = self.pending_segment_removals.pop() else { break };
            backend.remove_file(&path);
        }
    }

    fn step_manifest_encode<B: FileBackend>(
        &mut self,
        backend: &mut B,
    ) -> Result<Option<MaintenanceStep>, String> {
        // The purge job mutates the segment list (drop/repack-swap) across
        // steps; an encode snapshotting it mid-job could persist a mixed
        // list. Manifest work resumes once the job completes.
        if self.purge_job.is_some() {
            return Ok(None);
        }
        if self.manifest_enc.is_none() && !self.manifest_dirty {
            // Nothing to encode; still drain removals that a clean manifest
            // completed earlier deferred behind an active session.
            if !self.pending_segment_removals.is_empty()
                || self
                    .pending_wal_removals
                    .iter()
                    .any(|(wid, _)| self.seal_session.as_ref().is_none_or(|s| s.world_id != *wid))
            {
                self.drain_pending_wal_removals(backend);
                self.drain_pending_segment_removals(backend);
                return Ok(Some(MaintenanceStep::ManifestEncodeProgress { bytes: 0, done: true }));
            }
            return Ok(None);
        }
        // A manifest must never be persisted ahead of the dict its segments
        // reference by ID.
        if self.dict_enc.is_some() || self.dict.is_dirty() {
            return Ok(None);
        }
        let mut job = match self.manifest_enc.take() {
            Some(j) => j,
            None => {
                let (nss, nei) = self.manifest_lists();
                ManifestEncodeJob::start(nss, nei, self.segments.len())
            }
        };
        let before = job.buf_len();
        let done = job.advance(&self.segments, MAINTENANCE_ENCODE_BUDGET_BYTES);
        let bytes = job.buf_len().saturating_sub(before);
        if done {
            let (cur_nss, cur_nei) = self.manifest_lists();
            let clean = job.snapshot_segments() == self.segments.len()
                && job.snapshot_next_seg_seq() == cur_nss.as_slice()
                && job.snapshot_next_event_id() == cur_nei.as_slice();
            let buf = job.into_bytes();
            self.manifest_bytes = buf.len() as u64;
            backend.write_file(MANIFEST_FILE, buf)?;
            self.manifest_dirty = !clean;
            if clean {
                // All segments (including any finished seal sessions) are
                // now referenced by a persisted manifest; their old WAL
                // generations and repacked-away segment files can finally
                // be unlinked.
                self.drain_pending_wal_removals(backend);
                self.drain_pending_segment_removals(backend);
            }
        } else {
            self.manifest_enc = Some(job);
        }
        Ok(Some(MaintenanceStep::ManifestEncodeProgress { bytes, done }))
    }

    fn pick_wal_world(&self, rewrite: bool) -> Option<u16> {
        let mut candidates: Vec<u16> = self
            .hot
            .iter()
            .filter(|(wid, st)| {
                if self.hot_purge_gap(**wid).is_some() {
                    return false;
                }
                if rewrite {
                    st.wal_needs_rewrite
                } else {
                    !st.wal_needs_rewrite && st.wal_flushed_len < st.events.len()
                }
            })
            .map(|(&wid, _)| wid)
            .collect();
        candidates.sort_unstable();
        if candidates.is_empty() {
            return None;
        }
        match self.wal_cursor {
            Some(last) => candidates
                .iter()
                .copied()
                .find(|&wid| wid > last)
                .or_else(|| candidates.first().copied()),
            None => candidates.first().copied(),
        }
    }

    fn step_wal_rewrite_one<B: FileBackend>(
        &mut self,
        backend: &mut B,
    ) -> Result<Option<MaintenanceStep>, String> {
        let Some(wid) = self.pick_wal_world(true) else {
            return Ok(None);
        };
        self.wal_cursor = Some(wid);
        // The rewrite encodes into a SCRATCH generation file; the live
        // generation(s) stay intact until the scratch file is complete
        // (and only then become active + get removed). A crash or write
        // error mid-rewrite therefore loses nothing: `open()` merges the
        // intact old generation with any partial scratch frames and
        // deduplicates by seq_id. A failed chunk resets the cursor so the
        // retry re-truncates the scratch file instead of appending a good
        // frame behind possibly torn bytes (which would strand every
        // later frame at the first bad frame on decode).
        let outcome = {
            let entry = self.hot.get_mut(&wid).expect("wal world present");
            if !entry.rewrite_active {
                entry.rewrite_len = entry.events.len();
                entry.rewrite_cursor = 0;
                entry.rewrite_active = true;
                entry.wal_bytes = 0;
                if entry.rewrite_len > 0 {
                    // Pick a generation base no existing WAL file uses
                    // (first unused seq id, bumped past any abandoned
                    // scratch file a crashed attempt left behind).
                    let mut candidate = entry.next_seq_id.max(1);
                    let existing: Vec<u64> = backend
                        .list_files(&format!("w/{wid}"))
                        .iter()
                        .filter_map(|n| parse_wal_file_name(n))
                        .collect();
                    while existing.contains(&candidate) {
                        candidate = candidate.saturating_add(1).max(1);
                    }
                    entry.rewrite_base_seq = Some(candidate);
                } else {
                    entry.rewrite_base_seq = None;
                }
            }
            if entry.rewrite_len == 0 {
                entry.wal_needs_rewrite = false;
                entry.rewrite_active = false;
                entry.rewrite_base_seq = None;
                entry.wal_flushed_len = 0;
                entry.wal_bytes = 0;
                Ok((0usize, true, None))
            } else {
                let start = entry.rewrite_cursor.min(entry.rewrite_len);
                let end = (start + MAINTENANCE_WAL_CHUNK_EVENTS)
                    .min(entry.rewrite_len)
                    .min(entry.events.len());
                let frame = encode_wal_frame(&entry.events[start..end]);
                let scratch_base = entry.rewrite_base_seq.unwrap_or_else(|| {
                    entry.rewrite_base_seq = Some(entry.next_seq_id.max(1));
                    entry.rewrite_base_seq.unwrap()
                });
                let path = wal_path_for_base(wid, scratch_base);
                let written = if start == 0 {
                    backend.write_file(&path, frame.clone())
                } else {
                    backend.append_file(&path, &frame)
                };
                match written {
                    Err(e) => {
                        entry.rewrite_cursor = 0;
                        entry.wal_bytes = 0;
                        Err(e)
                    }
                    Ok(()) => {
                        entry.wal_bytes = entry.wal_bytes.saturating_add(frame.len() as u64);
                        entry.rewrite_cursor = end;
                        let done = end >= entry.rewrite_len;
                        if done {
                            entry.wal_base_seq = scratch_base;
                            entry.wal_needs_rewrite = false;
                            entry.rewrite_active = false;
                            entry.rewrite_base_seq = None;
                            entry.wal_flushed_len = entry.rewrite_len;
                        }
                        Ok((end.saturating_sub(start), done, Some(path)))
                    }
                }
            }
        };
        let (chunk_len, done, active_path) = outcome?;
        if chunk_len == 0 && done {
            // Nothing survived in the hot buffer to re-encode; unlink old
            // generations except any pre-rotation WAL still backing an
            // active or unmanifested seal session.
            let protected = self.protected_wal_paths(wid);
            remove_all_wal_files(backend, wid, &protected);
        } else if done {
            if let Some(path) = &active_path {
                let protected = self.protected_wal_paths(wid);
                remove_other_wal_files(backend, wid, path, &protected);
            }
        }
        Ok(Some(MaintenanceStep::WalRewriteProgress {
            world_id: wid,
            events: chunk_len,
            done,
        }))
    }

    fn step_wal_append_one<B: FileBackend>(
        &mut self,
        backend: &mut B,
    ) -> Result<Option<MaintenanceStep>, String> {
        let Some(wid) = self.pick_wal_world(false) else {
            return Ok(None);
        };
        self.wal_cursor = Some(wid);
        let entry = self.hot.get_mut(&wid).expect("wal world present");
        let start = entry.wal_flushed_len;
        let end = (start + MAINTENANCE_WAL_CHUNK_EVENTS).min(entry.events.len());
        let frame = encode_wal_frame(&entry.events[start..end]);
        let path = wal_path_for_base(wid, entry.wal_base_seq);
        if !frame.is_empty() {
            // A failed append may have landed torn bytes; retrying the
            // same frame behind them would strand it (decode stops at the
            // first bad frame). Poison the WAL instead: the next units
            // re-encode the whole hot buffer into a scratch generation
            // with the old file intact until that rewrite completes.
            if let Err(e) = backend.append_file(&path, &frame) {
                entry.wal_needs_rewrite = true;
                entry.rewrite_active = false;
                entry.rewrite_base_seq = None;
                entry.rewrite_cursor = 0;
                entry.rewrite_len = 0;
                entry.wal_flushed_len = 0;
                return Err(e);
            }
            entry.wal_bytes = entry.wal_bytes.saturating_add(frame.len() as u64);
        }
        entry.wal_flushed_len = end;
        Ok(Some(MaintenanceStep::WalAppended {
            world_id: wid,
            events: end.saturating_sub(start),
        }))
    }

    fn step_rollbacks_one<B: FileBackend>(
        &mut self,
        backend: &mut B,
    ) -> Result<Option<MaintenanceStep>, String> {
        let Some(wid) = self
            .rollbacks
            .iter()
            .filter(|(_, l)| l.is_dirty())
            .map(|(&wid, _)| wid)
            .min() else {
            return Ok(None);
        };
        let encoded = self.rollbacks.get(&wid).expect("ledger present").encode();
        backend.write_file(&rb_path(wid), encoded)?;
        if let Some(ledger) = self.rollbacks.get_mut(&wid) {
            ledger.clear_dirty();
        }
        Ok(Some(MaintenanceStep::RollbacksPersisted { worlds: 1 }))
    }

    /// Perform ONE bounded durability unit in strict shutdown priority order:
    /// `dict` -> WAL rewrite -> WAL append -> `rollbacks` -> `manifest`.
    /// Callers with a tight wall budget (such as `on_disable`) drive this
    /// until `Idle` before spending remaining budget on sealing or purge work.
    pub fn step_durability<B: FileBackend>(
        &mut self,
        backend: &mut B,
    ) -> Result<MaintenanceStep, String> {
        if self.dict_pending()
            && let Some(step) = self.step_dict_encode(backend)?
        {
            return Ok(step);
        }
        if self.rewrite_pending()
            && let Some(step) = self.step_wal_rewrite_one(backend)?
        {
            return Ok(step);
        }
        if self.append_pending()
            && let Some(step) = self.step_wal_append_one(backend)?
        {
            return Ok(step);
        }
        if self.rollbacks_pending()
            && let Some(step) = self.step_rollbacks_one(backend)?
        {
            return Ok(step);
        }
        if self.manifest_pending()
            && let Some(step) = self.step_manifest_encode(backend)?
        {
            return Ok(step);
        }
        Ok(MaintenanceStep::Idle)
    }

    /// Perform ONE bounded maintenance unit (round-robin across dict encode,
    /// WAL rewrite, WAL append, seal chunk, manifest encode, rollback
    /// persist). With `allow_wal == false` WAL units are skipped, preserving
    /// the configured `wal-flush-seconds` append cadence while dict/seal/
    /// manifest chunk work still progresses.
    pub fn step_maintenance<B: FileBackend>(
        &mut self,
        backend: &mut B,
        allow_wal: bool,
    ) -> Result<MaintenanceStep, String> {
        // A pending category may be blocked (e.g. the manifest waits on
        // a purge). Advance the next call's cursor, not this scan's origin:
        // otherwise the blocked category can skip its own prerequisite.
        let origin = self.maintenance_cursor;
        for i in 0..7usize {
            let cat = (origin + i) % 7;
            match cat {
                0 if self.dict_pending() => {
                    self.maintenance_cursor = (cat + 1) % 7;
                    if let Some(step) = self.step_dict_encode(backend)? {
                        return Ok(step);
                    }
                }
                1 if allow_wal && self.rewrite_pending() => {
                    self.maintenance_cursor = (cat + 1) % 7;
                    if let Some(step) = self.step_wal_rewrite_one(backend)? {
                        return Ok(step);
                    }
                }
                2 if allow_wal && self.append_pending() => {
                    self.maintenance_cursor = (cat + 1) % 7;
                    if let Some(step) = self.step_wal_append_one(backend)? {
                        return Ok(step);
                    }
                }
                3 if !self.seal_paused
                    && (self.seal_session.is_some()
                        // No NEW seal sessions while a purge owns the
                        // segment list; an in-flight session may finish.
                        || (self.purge_job.is_none() && self.seal_candidate().is_some())) =>
                {
                    self.maintenance_cursor = (cat + 1) % 7;
                    if let Some((_, step)) = self.seal_next_chunk(backend)? {
                        return Ok(step);
                    }
                }
                4 if self.manifest_pending() => {
                    self.maintenance_cursor = (cat + 1) % 7;
                    if let Some(step) = self.step_manifest_encode(backend)? {
                        return Ok(step);
                    }
                }
                5 if self.rollbacks_pending() => {
                    self.maintenance_cursor = (cat + 1) % 7;
                    if let Some(step) = self.step_rollbacks_one(backend)? {
                        return Ok(step);
                    }
                }
                6 if self.purge_job.is_some() => {
                    self.maintenance_cursor = (cat + 1) % 7;
                    if let Some(step) = self.step_purge_one(backend)? {
                        return Ok(step);
                    }
                }
                _ => {}
            }
        }
        Ok(MaintenanceStep::Idle)
    }

    fn drive_dict<B: FileBackend>(&mut self, backend: &mut B) -> Result<(), String> {
        while self.step_dict_encode(backend)?.is_some() {}
        Ok(())
    }

    fn drive_manifest<B: FileBackend>(&mut self, backend: &mut B) -> Result<(), String> {
        while self.step_manifest_encode(backend)?.is_some() {}
        Ok(())
    }

    /// Drive WAL rewrite/append units to completion; returns how many hot
    /// events moved from unflushed to flushed (rewrite snapshots count the
    /// post-snapshot events they carry, matching the historical contract).
    fn drive_wal<B: FileBackend>(&mut self, backend: &mut B) -> Result<usize, String> {
        let before: usize = self.hot.values().map(|st| st.wal_flushed_len).sum();
        loop {
            if self.step_wal_rewrite_one(backend)?.is_some() {
                continue;
            }
            if self.step_wal_append_one(backend)?.is_some() {
                continue;
            }
            break;
        }
        let after: usize = self.hot.values().map(|st| st.wal_flushed_len).sum();
        Ok(after.saturating_sub(before))
    }

    /// Append any newly buffered events to per-world WAL files and persist
    /// `dict.bin` / `rb.bin` / `manifest.bin` if dirty, driving the bounded
    /// maintenance units to completion. Synchronous: prefer
    /// [`Self::step_maintenance`] on bounded guest callbacks (housekeeping).
    pub fn flush_wal<B: FileBackend>(&mut self, backend: &mut B) -> Result<usize, String> {
        self.drive_dict(backend)?;
        let flushed_events = self.drive_wal(backend)?;
        self.flush_dirty_rollbacks(backend)?;
        if self.manifest_dirty || self.manifest_enc.is_some() {
            self.drive_manifest(backend)?;
        }
        Ok(flushed_events)
    }

    /// Seal ONE chunk (at most `MAINTENANCE_SEAL_CHUNK_EVENTS` events) of the
    /// in-flight session for a world whose hot buffer reached
    /// `segment_target_events`, starting the session if needed. Returns the
    /// chunk's segment metadata. Bounded: safe on a housekeeping callback
    /// when the caller also bounds how many chunks it drives.
    pub fn maybe_seal_one<B: FileBackend>(&mut self, backend: &mut B) -> Result<Option<SegmentMeta>, String> {
        if self.seal_session.is_none() && self.purge_job.is_some() {
            return Ok(None);
        }
        if self.seal_session.is_none() {
            let queued = self
                .seal_queue
                .iter()
                .copied()
                .find(|&wid| self.hot.get(&wid).is_some_and(|st| !st.events.is_empty()));
            let Some(wid) = queued.or_else(|| self.ready_world(false)) else {
                return Ok(None);
            };
            // A session may only start once the world's events are durable
            // in the pre-rotation WAL; drive its WAL units first.
            loop {
                let clean = self.hot.get(&wid).is_some_and(|st| {
                    !st.wal_needs_rewrite && st.wal_flushed_len >= st.events.len()
                });
                if clean {
                    break;
                }
                let budged = self.step_wal_rewrite_one(backend)?.is_some()
                    || self.step_wal_append_one(backend)?.is_some();
                if !budged {
                    break;
                }
            }
        }
        match self.seal_next_chunk(backend)? {
            Some((meta, _)) => Ok(Some(meta)),
            None => Ok(None),
        }
    }

    /// Force-seal all currently buffered events of `world_id` into ONE
    /// immutable `.bcp` segment (synchronous; historical semantics). Any
    /// in-flight seal session for this world is folded in: its unsealed
    /// remainder precedes the hot buffer, preserving event order. Prefer
    /// chunked sessions (`step_maintenance`) on bounded callbacks.
    pub fn seal_world<B: FileBackend>(
        &mut self,
        backend: &mut B,
        world_id: u16,
    ) -> Result<Option<SegmentMeta>, String> {
        let mut events: Vec<RawEvent> = Vec::new();
        let mut remove_paths: Vec<String> = Vec::new();
        if self
            .seal_session
            .as_ref()
            .is_some_and(|s| s.world_id == world_id)
        {
            let sess = self.seal_session.take().unwrap();
            events.extend_from_slice(&sess.events[sess.cursor..]);
            if !sess.old_wal_path.is_empty() {
                remove_paths.push(sess.old_wal_path);
            }
            self.pending_wal_removals.retain(|(w, _)| *w != world_id);
        }
        let seq = {
            let Some(entry) = self.hot.get_mut(&world_id) else {
                if events.is_empty() {
                    return Ok(None);
                }
                return Err("seal world missing from hot state".into());
            };
            let hot_events = std::mem::take(&mut entry.events);
            events.extend(hot_events);
            if events.is_empty() {
                return Ok(None);
            }
            remove_paths.push(wal_path_for_base(world_id, entry.wal_base_seq));
            let seq = entry.next_seg_seq;
            entry.next_seg_seq = seq.saturating_add(1);
            entry.wal_flushed_len = 0;
            entry.wal_bytes = 0;
            entry.wal_needs_rewrite = false;
            entry.rewrite_active = false;
            entry.rewrite_cursor = 0;
            entry.rewrite_len = 0;
            entry.rewrite_base_seq = None;
            seq
        };
        // In-flight incremental encodes snapshot segment/dict state this
        // synchronous seal replaces; restart them fresh afterwards.
        self.dict_enc = None;
        self.manifest_enc = None;
        let (meta, bytes) =
            encode_segment(world_id, seq, &events, self.config.compression_level)?;
        backend.write_file(&segment_path(world_id, seq), bytes)?;
        self.segments.push(meta.clone());
        self.manifest_dirty = true;
        self.drive_dict(backend)?;
        // Persist manifest BEFORE unlinking WAL so a crash mid-seal never loses events;
        // if a crash occurs after manifest write and before WAL unlink, `open()` deduplicates
        // WAL events by `seq_id > max_sealed_seq_id`.
        self.drive_manifest(backend)?;
        for path in &remove_paths {
            backend.remove_file(path);
        }
        Ok(Some(meta))
    }

    /// Flush all buffered events & metadata cleanly on plugin shutdown,
    /// driving bounded maintenance units to completion. Worlds with >= 1024
    /// hot events are sealed (in chunks); smaller tails stay in WAL.
    /// Synchronous and unbounded in total work: bounded callbacks (guest
    /// `on_disable`) should loop `step_maintenance` under a wall budget and
    /// abandon the rest, relying on WAL durability for the tail.
    pub fn flush_on_shutdown<B: FileBackend>(&mut self, backend: &mut B) -> Result<(), String> {
        self.seal_paused = false;
        let mut sealable: Vec<u16> = self
            .hot
            .iter()
            .filter(|(_, st)| st.events.len() >= 1024)
            .map(|(&wid, _)| wid)
            .collect();
        sealable.sort_unstable();
        for wid in sealable {
            self.request_seal(wid);
        }
        loop {
            match self.step_maintenance(backend, true)? {
                MaintenanceStep::Idle => break,
                _ => {}
            }
        }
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
        let pending_segments: Vec<(u16, u32)> = candidates
            .into_iter()
            .map(|(_, _, world_id, seq)| (world_id, seq))
            .collect();
        let candidate_segments = pending_segments.len();
        let mut hot_worlds: Vec<u16> = match query.target_world_id() {
            Some(wid) => vec![wid],
            None => self.hot.keys().copied().collect(),
        };
        hot_worlds.sort_unstable();
        ScanJob {
            query,
            pending_segments,
            candidate_segments,
            pruned_segments: pruned,
            scanned_segments: 0,
            matches: Vec::new(),
            total_matched: 0,
            truncated: false,
            hot_stage: 0,
            hot_worlds,
            hot_world_idx: 0,
            hot_pos: 0,
        }
    }

    fn absorb_scan_match(&self, job: &mut ScanJob, wid: u16, ev: &RawEvent) {
        if event_matches(wid, ev, &job.query) {
            job.total_matched += 1;
            if !job.query.count_only {
                let capped = job.query.limit.is_some_and(|l| job.matches.len() >= l);
                if !capped {
                    job.matches.push(self.resolve(wid, ev));
                } else {
                    job.truncated = true;
                }
            }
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
            job.hot_stage = 2;
            job.pending_segments.clear();
            return true;
        }

        // Chunked hot scan: at most HOT_SCAN_CHUNK_EVENTS examined per call,
        // newest-first across the seal-session remainder (stage 0) and then
        // each hot buffer (stage 1). The guest pauses sealing while a scan
        // is active, so buffers do not move under the scan.
        if job.hot_stage < 2 {
            let mut budget = HOT_SCAN_CHUNK_EVENTS;
            if job.hot_stage == 0 {
                let session_range = self.seal_session.as_ref().and_then(|s| {
                    let applies = match job.query.target_world_id() {
                        None => true,
                        Some(w) => w == s.world_id,
                    };
                    applies.then(|| (s.world_id, s.cursor, s.events.len()))
                });
                match session_range {
                    Some((wid, begin, len)) => {
                        while budget > 0 && job.hot_pos < len.saturating_sub(begin) {
                            let idx = len - 1 - job.hot_pos;
                            if idx < begin {
                                break;
                            }
                            let ev = &self.seal_session.as_ref().unwrap().events[idx];
                            self.absorb_scan_match(job, wid, ev);
                            job.hot_pos += 1;
                            budget -= 1;
                        }
                        if job.hot_pos >= len.saturating_sub(begin) {
                            job.hot_stage = 1;
                            job.hot_pos = 0;
                        }
                    }
                    None => {
                        job.hot_stage = 1;
                        job.hot_pos = 0;
                    }
                }
            }
            if job.hot_stage == 1 {
                while budget > 0 && job.hot_world_idx < job.hot_worlds.len() {
                    let wid = job.hot_worlds[job.hot_world_idx];
                    let Some(st) = self.hot.get(&wid) else {
                        job.hot_world_idx += 1;
                        job.hot_pos = 0;
                        continue;
                    };
                    if job.hot_pos >= st.events.len() {
                        job.hot_world_idx += 1;
                        job.hot_pos = 0;
                        continue;
                    }
                    let idx = st.events.len() - 1 - job.hot_pos;
                    if let Some((gap_start, gap_end)) = self.hot_purge_gap(wid)
                        && idx >= gap_start
                        && idx < gap_end
                    {
                        // Jump straight past an uncollapsed mid-purge gap so
                        // scans never see already-removed events.
                        job.hot_pos = st.events.len() - gap_start;
                        continue;
                    }
                    let ev = &st.events[idx];
                    self.absorb_scan_match(job, wid, ev);
                    job.hot_pos += 1;
                    budget -= 1;
                }
                if job.hot_world_idx >= job.hot_worlds.len() {
                    job.hot_stage = 2;
                }
            }
        }

        let budget = max_segments.max(1);
        for _ in 0..budget {
            if let Some(limit) = job.query.limit
                && !job.query.count_only
                && job.matches.len() >= limit
            {
                if !job.pending_segments.is_empty() {
                    job.truncated = true;
                }
                job.pending_segments.clear();
                break;
            }
            let Some((world_id, seq)) = job.pending_segments.pop() else {
                break;
            };
            job.scanned_segments += 1;
            let Some(bytes) = backend.read_file(&segment_path(world_id, seq)) else {
                continue;
            };
            let Ok((_, events)) = decode_segment(&bytes) else {
                continue;
            };
            for ev in events.iter().rev() {
                if event_matches(world_id, ev, &job.query) {
                    job.total_matched += 1;
                    if !job.query.count_only {
                        let capped = job.query.limit.is_some_and(|l| job.matches.len() >= l);
                        if !capped {
                            job.matches.push(self.resolve(world_id, ev));
                        } else {
                            job.truncated = true;
                        }
                    }
                }
            }
        }

        if job.is_done() && job.matches.len() > 1 {
            // Ensure deterministic newest-first order across multiple worlds/segments.
            job.matches
                .sort_by(|a, b| b.time_sec.cmp(&a.time_sec).then_with(|| b.seq_id.cmp(&a.seq_id)));
            if let Some(limit) = job.query.limit {
                job.matches.truncate(limit);
            }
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

    /// Mark events rolled back in memory only; the ledger is persisted by
    /// the bounded maintenance rotation (one world per step) instead of
    /// synchronously in the caller's callback.
    pub fn mark_rolled_back<B: FileBackend>(
        &mut self,
        _backend: &mut B,
        world_id: u16,
        seq_ids: &[u64],
    ) -> Result<(), String> {
        let ledger = self.rollbacks.entry(world_id).or_default();
        ledger.mark_many(seq_ids);
        Ok(())
    }

    pub fn clear_rolled_back<B: FileBackend>(
        &mut self,
        _backend: &mut B,
        world_id: u16,
        seq_ids: &[u64],
    ) -> Result<(), String> {
        if let Some(ledger) = self.rollbacks.get_mut(&world_id) {
            ledger.clear_many(seq_ids);
        }
        Ok(())
    }

    /// Queue an incremental purge (see [`PurgeJob`]) stepped by
    /// [`Self::step_maintenance`]. Returns `false` when a purge is already
    /// in progress. Bounded callbacks (the guest `/co purge` command)
    /// drive it under a wall budget and let housekeeping finish the rest;
    /// the synchronous [`Self::purge`] wrapper drives it to completion.
    pub fn request_purge(
        &mut self,
        cutoff_sec: i64,
        world_filter: Option<u16>,
        optimize: bool,
    ) -> bool {
        if self.purge_job.is_some() {
            return false;
        }
        // An in-flight manifest encode snapshots the segment list this
        // purge is about to mutate; cancel it (step_manifest_encode also
        // refuses to start while a purge job is active).
        self.manifest_enc = None;
        self.completed_purge_report = None;
        self.purge_job = Some(PurgeJob {
            cutoff_sec,
            world_filter,
            optimize,
            report: PurgeReport::default(),
            phase: PurgePhase::Seal,
            seg_cursor: 0,
            repack: None,
            hot_worlds: Vec::new(),
            hot_idx: 0,
            hot_snapshot_len: 0,
            hot_read: 0,
            hot_write: 0,
            hot_started: false,
            hot_removed_world: 0,
            hot_wal_invalidated: false,
            prune_worlds: Vec::new(),
            prune_idx: 0,
        });
        true
    }

    pub fn purge_in_progress(&self) -> bool {
        self.purge_job.is_some()
    }

    /// Report of the most recently completed purge job, once.
    pub fn take_purge_report(&mut self) -> Option<PurgeReport> {
        self.completed_purge_report.take()
    }

    fn step_purge_one<B: FileBackend>(
        &mut self,
        backend: &mut B,
    ) -> Result<Option<MaintenanceStep>, String> {
        // While a scan is active (`seal_paused`) the segment list and hot
        // buffers are the scan's snapshot; never mutate them underneath
        // it. The job simply waits for a later step.
        if self.seal_paused {
            return Ok(None);
        }
        let Some(mut job) = self.purge_job.take() else {
            return Ok(None);
        };
        let result = self.step_purge_job(backend, &mut job);
        if job.phase == PurgePhase::Done {
            self.completed_purge_report = Some(std::mem::take(&mut job.report));
        } else {
            self.purge_job = Some(job);
        }
        result
    }

    fn step_purge_job<B: FileBackend>(
        &mut self,
        backend: &mut B,
        job: &mut PurgeJob,
    ) -> Result<Option<MaintenanceStep>, String> {
        if job.phase == PurgePhase::Seal {
            if self.seal_session.is_some() {
                match self.seal_next_chunk(backend)? {
                    Some((_, step)) => {
                        let events = match step {
                            MaintenanceStep::SegmentSealed { events, .. } => events,
                            _ => 0,
                        };
                        return Ok(Some(MaintenanceStep::PurgeProgress {
                            segments_examined: 0,
                            events,
                            done: false,
                        }));
                    }
                    None => {}
                }
            }
            job.phase = PurgePhase::Segments;
        }

        if job.phase == PurgePhase::Segments {
            if let Some(mut repack) = job.repack.take() {
                let seg_index = repack.seg_index;
                let world_id = self.segments[seg_index].world_id;
                let start = repack.cursor;
                let end = (start + MAINTENANCE_SEAL_CHUNK_EVENTS).min(repack.survivors.len());
                let seq = self.hot.entry(world_id).or_default().next_seg_seq;
                let (meta, bytes) = encode_segment(
                    world_id,
                    seq,
                    &repack.survivors[start..end],
                    self.config.compression_level,
                )?;
                // On error the chunk seq is not consumed and the partial
                // file is not listed anywhere; the taken repack (with any
                // already-written orphan chunks) is dropped here and the
                // next step re-decodes the still-intact old segment.
                backend.write_file(&segment_path(world_id, seq), bytes)?;
                self.hot
                    .entry(world_id)
                    .or_default()
                    .next_seg_seq = seq.saturating_add(1);
                repack.new_metas.push(meta);
                repack.cursor = end;
                let chunk_len = end.saturating_sub(start);
                if repack.cursor < repack.survivors.len() {
                    job.repack = Some(repack);
                    return Ok(Some(MaintenanceStep::PurgeProgress {
                        segments_examined: 1,
                        events: chunk_len,
                        done: false,
                    }));
                }
                let old = self.segments.remove(seg_index);
                let new_metas = std::mem::take(&mut repack.new_metas);
                let new_count = new_metas.len();
                let new_bytes: u64 =
                    new_metas.iter().map(|m| u64::from(m.file_bytes)).sum();
                for (i, meta) in new_metas.into_iter().enumerate() {
                    self.segments.insert(seg_index + i, meta);
                }
                self.pending_segment_removals.push(old.file_path());
                self.manifest_dirty = true;
                job.report.segments_repacked += 1;
                job.report.bytes_freed +=
                    u64::from(old.file_bytes).saturating_sub(new_bytes);
                job.seg_cursor = seg_index + new_count;
                return Ok(Some(MaintenanceStep::PurgeProgress {
                    segments_examined: 1,
                    events: chunk_len,
                    done: false,
                }));
            }

            let mut examined = 0usize;
            while examined < MAINTENANCE_PURGE_SEGMENTS_PER_STEP {
                if job.seg_cursor >= self.segments.len() {
                    job.phase = PurgePhase::Hot;
                    job.hot_worlds = self
                        .hot
                        .keys()
                        .copied()
                        .filter(|wid| job.world_filter.is_none_or(|w| w == *wid))
                        .collect();
                    job.hot_worlds.sort_unstable();
                    job.hot_idx = 0;
                    job.hot_started = false;
                    job.hot_snapshot_len = 0;
                    job.hot_read = 0;
                    job.hot_write = 0;
                    job.hot_removed_world = 0;
                    job.hot_wal_invalidated = false;
                    break;
                }
                let seg = self.segments[job.seg_cursor].clone();
                examined += 1;
                if job.world_filter.is_some_and(|w| w != seg.world_id) {
                    job.seg_cursor += 1;
                    continue;
                }
                if seg.max_time < job.cutoff_sec {
                    self.pending_segment_removals.push(seg.file_path());
                    self.segments.remove(job.seg_cursor);
                    self.manifest_dirty = true;
                    job.report.segments_dropped += 1;
                    job.report.events_removed += u64::from(seg.event_count);
                    job.report.bytes_freed += u64::from(seg.file_bytes);
                    continue;
                }
                if job.optimize && seg.min_time < job.cutoff_sec {
                    // Decoding (and filtering) a boundary segment is this
                    // step's bounded unit; its survivor chunks are then
                    // encoded one per step by the repack branch above.
                    let decoded = backend
                        .read_file(&seg.file_path())
                        .and_then(|raw| decode_segment(&raw).ok());
                    match decoded {
                        Some((_, evs)) => {
                            let orig_count = evs.len() as u64;
                            let survivors: Vec<RawEvent> = evs
                                .into_iter()
                                .filter(|e| e.time_sec >= job.cutoff_sec)
                                .collect();
                            let removed =
                                orig_count.saturating_sub(survivors.len() as u64);
                            if survivors.is_empty() {
                                self.pending_segment_removals.push(seg.file_path());
                                self.segments.remove(job.seg_cursor);
                                self.manifest_dirty = true;
                                job.report.segments_dropped += 1;
                                job.report.events_removed += orig_count;
                                job.report.bytes_freed += u64::from(seg.file_bytes);
                            } else if removed > 0 {
                                job.report.events_removed += removed;
                                job.repack = Some(RepackJob {
                                    seg_index: job.seg_cursor,
                                    survivors,
                                    cursor: 0,
                                    new_metas: Vec::new(),
                                });
                            } else {
                                job.seg_cursor += 1;
                            }
                        }
                        None => {
                            job.seg_cursor += 1;
                        }
                    }
                    break;
                }
                job.seg_cursor += 1;
            }
            return Ok(Some(MaintenanceStep::PurgeProgress {
                segments_examined: examined,
                events: 0,
                done: false,
            }));
        }

        if job.phase == PurgePhase::Hot {
            if job.hot_idx >= job.hot_worlds.len() {
                job.phase = PurgePhase::Prune;
                job.prune_worlds = self
                    .dict
                    .worlds()
                    .iter()
                    .map(|w| w.id)
                    .filter(|wid| job.world_filter.is_none_or(|w| w == *wid))
                    .collect();
                job.prune_idx = 0;
            } else {
                let wid = job.hot_worlds[job.hot_idx];
                enum HotAction {
                    Progress(usize),
                    WorldDone,
                    WorldDoneRemoveWals,
                }
                let action = {
                    let Some(entry) = self.hot.get_mut(&wid) else {
                        job.hot_idx += 1;
                        job.hot_started = false;
                        return Ok(Some(MaintenanceStep::PurgeProgress {
                            segments_examined: 0,
                            events: 0,
                            done: false,
                        }));
                    };
                    if !job.hot_started {
                        job.hot_snapshot_len = entry.events.len();
                        job.hot_read = 0;
                        job.hot_write = 0;
                        job.hot_removed_world = 0;
                        job.hot_wal_invalidated = false;
                        job.hot_started = true;
                    }
                    if job.hot_read >= job.hot_snapshot_len {
                        // Collapse the in-place compaction gap once per world,
                        // preserving any events appended after the snapshot prefix.
                        if job.hot_write < job.hot_snapshot_len {
                            let end = job.hot_snapshot_len.min(entry.events.len());
                            let start = job.hot_write.min(end);
                            entry.events.drain(start..end);
                        }
                        if job.hot_removed_world > 0 && entry.events.is_empty() {
                            entry.events.shrink_to_fit();
                            entry.wal_flushed_len = 0;
                            entry.wal_bytes = 0;
                            entry.wal_needs_rewrite = false;
                            entry.rewrite_active = false;
                            entry.rewrite_cursor = 0;
                            entry.rewrite_len = 0;
                            entry.rewrite_base_seq = None;
                            HotAction::WorldDoneRemoveWals
                        } else if job.hot_removed_world > 0 {
                            // Survivors are re-encoded by the chunked
                            // scratch-generation WAL rewrite unit.
                            entry.wal_flushed_len = 0;
                            entry.wal_bytes = 0;
                            entry.wal_needs_rewrite = true;
                            entry.rewrite_active = false;
                            entry.rewrite_cursor = 0;
                            entry.rewrite_len = 0;
                            entry.rewrite_base_seq = None;
                            HotAction::WorldDone
                        } else {
                            HotAction::WorldDone
                        }
                    } else {
                        let snap_end = job.hot_snapshot_len.min(entry.events.len());
                        let start = job.hot_read;
                        let end = (start + MAINTENANCE_PURGE_HOT_CHUNK_EVENTS).min(snap_end);
                        let examined = end.saturating_sub(start);
                        if examined == 0 {
                            job.hot_read = job.hot_snapshot_len;
                            HotAction::Progress(0)
                        } else {
                            let mut write = job.hot_write;
                            let mut removed = 0usize;
                            for read in start..end {
                                if entry.events[read].time_sec >= job.cutoff_sec {
                                    if write != read {
                                        entry.events.swap(write, read);
                                    }
                                    write += 1;
                                } else {
                                    removed += 1;
                                }
                            }
                            job.hot_write = write;
                            job.hot_read = end;
                            if removed > 0 {
                                job.report.events_removed += removed as u64;
                                job.hot_removed_world += removed;
                                if !job.hot_wal_invalidated {
                                    // First removal in this world shifts
                                    // every wal_flushed index: poison the
                                    // WAL now (rewrite re-encodes later)
                                    // so no append unit can slice a
                                    // shifted buffer meanwhile.
                                    job.report.bytes_freed += entry.wal_bytes;
                                    entry.wal_bytes = 0;
                                    entry.wal_flushed_len = 0;
                                    entry.wal_needs_rewrite = true;
                                    entry.rewrite_active = false;
                                    entry.rewrite_base_seq = None;
                                    entry.rewrite_cursor = 0;
                                    entry.rewrite_len = 0;
                                    job.hot_wal_invalidated = true;
                                }
                            }
                            HotAction::Progress(examined)
                        }
                    }
                };
                match action {
                    HotAction::Progress(events) => {
                        return Ok(Some(MaintenanceStep::PurgeProgress {
                            segments_examined: 0,
                            events,
                            done: false,
                        }));
                    }
                    HotAction::WorldDone => {
                        job.hot_idx += 1;
                        job.hot_started = false;
                        return Ok(Some(MaintenanceStep::PurgeProgress {
                            segments_examined: 0,
                            events: 0,
                            done: false,
                        }));
                    }
                    HotAction::WorldDoneRemoveWals => {
                        let protected = self.protected_wal_paths(wid);
                        remove_all_wal_files(backend, wid, &protected);
                        job.hot_idx += 1;
                        job.hot_started = false;
                        return Ok(Some(MaintenanceStep::PurgeProgress {
                            segments_examined: 0,
                            events: 0,
                            done: false,
                        }));
                    }
                }
            }
        }

        if job.phase == PurgePhase::Prune {
            if job.prune_idx >= job.prune_worlds.len() {
                job.phase = PurgePhase::Done;
                self.manifest_dirty = true;
                return Ok(Some(MaintenanceStep::PurgeProgress {
                    segments_examined: 0,
                    events: 0,
                    done: true,
                }));
            }
            let wid = job.prune_worlds[job.prune_idx];
            let min_seg = self
                .segments
                .iter()
                .filter(|s| s.world_id == wid)
                .map(|s| s.first_seq_id)
                .min();
            let min_hot = self
                .hot
                .get(&wid)
                .and_then(|st| st.events.first().map(|e| e.seq_id));
            let min_surviving = match (min_seg, min_hot) {
                (Some(a), Some(b)) => a.min(b),
                (Some(a), None) => a,
                (None, Some(b)) => b,
                (None, None) => u64::MAX,
            };
            if let Some(ledger) = self.rollbacks.get_mut(&wid) {
                ledger.prune_below(min_surviving);
            }
            job.prune_idx += 1;
            return Ok(Some(MaintenanceStep::PurgeProgress {
                segments_examined: 0,
                events: 0,
                done: false,
            }));
        }

        Ok(None)
    }

    /// Purge events strictly older than `cutoff_sec` (optionally scoped to `world_filter`).
    ///
    /// Whole segments with `max_time < cutoff_sec` are unlinked in O(1) — zero VACUUM needed.
    /// When `optimize` is true, boundary segments straddling `cutoff_sec` are repacked cleanly.
    ///
    /// Synchronous driver over the incremental purge job (same bounded
    /// units as [`Self::step_maintenance`], looped to completion) plus
    /// the historical trailing `flush_wal`. Bounded guest callbacks must
    /// use [`Self::request_purge`] instead.
    pub fn purge<B: FileBackend>(
        &mut self,
        backend: &mut B,
        cutoff_sec: i64,
        world_filter: Option<u16>,
        optimize: bool,
    ) -> Result<PurgeReport, String> {
        // Historical contract: a synchronous purge drives any seal
        // session to completion regardless of a scan pause.
        self.seal_paused = false;
        if !self.request_purge(cutoff_sec, world_filter, optimize) {
            // Another caller's job is active; finish it (discarding its
            // report) before queueing this one.
            while self.step_purge_one(backend)?.is_some() {}
            let _ = self.take_purge_report();
            if !self.request_purge(cutoff_sec, world_filter, optimize) {
                return Err("purge already in progress".into());
            }
        }
        while self.step_purge_one(backend)?.is_some() {}
        let report = self.take_purge_report().unwrap_or_default();
        self.flush_wal(backend)?;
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
            let gap = self.hot_purge_gap(wid).map_or(0, |(s, e)| e.saturating_sub(s));
            let live = st.events.len().saturating_sub(gap);
            hot_events += live;
            wal_bytes += st.wal_bytes;
            if let Some(ws) = by_world.get_mut(&wid) {
                ws.hot_events += live;
                ws.wal_bytes += st.wal_bytes;
            }
        }
        // Unsealed seal-session events are still live history.
        if let Some(sess) = &self.seal_session {
            let remaining = sess.events.len() - sess.cursor;
            hot_events += remaining;
            if let Some(ws) = by_world.get_mut(&sess.world_id) {
                ws.hot_events += remaining;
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

}

fn is_protected_wal(path: &str, protected: &[String]) -> bool {
    protected.iter().any(|p| p == path)
}

/// Remove every non-protected WAL generation file of one world (rewrite or
/// hot-purge cleanup when the hot buffer is empty). Unmanifested pre-rotation
/// WALs in `protected` stay intact until `drain_pending_wal_removals` runs
/// after a clean manifest persist.
fn remove_all_wal_files<B: FileBackend>(backend: &mut B, wid: u16, protected: &[String]) {
    for name in backend.list_files(&format!("w/{wid}")) {
        if parse_wal_file_name(&name).is_some() {
            let path = format!("w/{wid}/{name}");
            if !is_protected_wal(&path, protected) {
                backend.remove_file(&path);
            }
        }
    }
}

/// Remove a world's non-active, non-protected WAL generations after a rewrite
/// completed (their hot events are now re-encoded in the active file, while
/// unmanifested pre-rotation WALs remain protected until manifest commit).
fn remove_other_wal_files<B: FileBackend>(
    backend: &mut B,
    wid: u16,
    active_path: &str,
    protected: &[String],
) {
    let active_name = active_path.rsplit('/').next().unwrap_or(active_path);
    for name in backend.list_files(&format!("w/{wid}")) {
        if name != active_name && parse_wal_file_name(&name).is_some() {
            let path = format!("w/{wid}/{name}");
            if !is_protected_wal(&path, protected) {
                backend.remove_file(&path);
            }
        }
    }
}
