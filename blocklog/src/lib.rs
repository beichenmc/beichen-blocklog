#![forbid(unsafe_code)]
//! `blocklog` — Independent Rust/WASM block-logging plugin for BeichenMC.
//!
//! Pure-WASM implementation over standard `beichenmc:plugin@0.14.0` (zero host/core changes):
//! - Columnar DEFLATE segments (`BCP1`) with adaptive chunk/actor/symbol Bloom filters (~20x-40x
//!   smaller on disk than conventional row-per-event SQLite/MySQL logs).
//! - Per-world storage layout with default ephemeral-world skipping (`uhc*`, `arena*`, `meetup*`,
//!   etc.) and O(1) segment unlinking on `/co purge`.
//! - Performance gate (50+ players, 20.0 TPS):
//!   * Event logging is O(1) push to in-memory buffer (zero disk I/O or compression on events).
//!   * `EventKind::InventoryChanged` is dynamically muted via `events::set_listening` whenever
//!     0 players have a container open (0.000 ms/tick idle overhead).
//!   * WAL appends flush every `wal-flush-seconds` (default 2s) onto the host's off-tick
//!     `beichen_world::fswriter` queue; sealing, dict/manifest encoding and WAL rewrites
//!     run as bounded chunks under a per-callback wall budget (see
//!     `blocklog_core::store::MAINTENANCE_*`), so a full 65,536-event segment or a
//!     loaded-history manifest can never trap a housekeeping/shutdown callback.
//!   * Multi-segment historical scans and large rollbacks/restores run incrementally on a
//!     dynamic 1-tick stepper (`segments-per-tick` / `blocks-per-tick`) that cancels itself
//!     as soon as the queue drains.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::LazyLock;

use beichen_plugin_bindings::Guest;
use beichen_plugin_bindings::bindings;
use beichen_plugin_bindings::bindings::beichenmc::plugin::commands::{CommandSender, SenderKind};
use beichen_plugin_bindings::bindings::beichenmc::plugin::events::{
    self, BlockFace, Event, EventKind, InteractAction,
};
use beichen_plugin_bindings::bindings::beichenmc::plugin::types::{
    BlockPos, ChatTarget, Location, Priority, Vec3,
};
use beichen_plugin_bindings::bindings::beichenmc::plugin::{
    clock, entity, inventory, log, player, scheduler, server, storage, world,
};
use blocklog_core::config::BlockLogConfig;
use blocklog_core::dict::AIR_SYMBOL_ID;
use blocklog_core::format::{
    PREFIX, escape_mm, format_help, format_page_with_cap, format_purge, format_status,
};
use blocklog_core::model::{ActionKind, ResolvedEvent};
use blocklog_core::query::{
    LOOKUP_PERMISSION_MASKS, LookupQuery, QueryMode, QueryOrigin, SpatialFilter,
    apply_lookup_permission_mask, parse_action_mask, parse_query,
};
use blocklog_core::store::{BlockLogStore, FileBackend, MaintenanceStep, ScanJob};
use parking_lot::Mutex;
use uuid::Uuid;

const CONFIG_FILE: &str = "config.yml";
const COMMANDS: &[&str] = &["co", "core", "coreprotect"];
/// Wall-clock budget for one housekeeping/on_disable/compact callback's
/// maintenance loop. The guest CPU budget is 25 ms by default; stopping the
/// loop at 12 ms of wall time (plus at most one bounded chunk overrun)
/// keeps a loaded history (65,536-event seals, multi-MB manifest/dict
/// encodes) from trapping the callback, instead of raising the CPU guard.
const MAINTENANCE_WALL_BUDGET_MS: i64 = 12;
/// Slightly larger allowance for the final `on_disable` flush loop.
const SHUTDOWN_WALL_BUDGET_MS: i64 = 15;
const MAX_CACHED_LOOKUPS: usize = 32;
const MAX_CACHED_UNDOS: usize = 16;

// ---------------------------------------------------------------------------
// Host storage adapter
// ---------------------------------------------------------------------------

struct WasmStorageBackend;

impl FileBackend for WasmStorageBackend {
    fn read_file(&self, path: &str) -> Option<Vec<u8>> {
        storage::read_file(path)
    }

    fn write_file(&mut self, path: &str, data: Vec<u8>) -> Result<(), String> {
        storage::write_file(path, &data)
    }

    fn append_file(&mut self, path: &str, data: &[u8]) -> Result<(), String> {
        storage::append_file(path, data)
    }

    fn remove_file(&mut self, path: &str) -> bool {
        storage::remove_file(path)
    }

    fn list_files(&self, prefix: &str) -> Vec<String> {
        storage::list_files(prefix)
    }
}

// ---------------------------------------------------------------------------
// Handler IDs & runtime state
// ---------------------------------------------------------------------------

#[derive(Default)]
struct HandlerIds {
    inspect_interact: u32,
    inspect_break: u32,
    inspect_place: u32,
    log_break: u32,
    log_place: u32,
    log_explode: u32,
    log_leaves: u32,
    log_portal: u32,
    log_interact: u32,
    log_container_open: u32,
    log_inv_changed: u32,
    log_menu_close: u32,
    log_drop: u32,
    log_pickup: u32,
    log_entity_death: u32,
    log_player_death: u32,
    log_chat: u32,
    log_cmd: u32,
    log_join: u32,
    log_quit: u32,
    log_dim_change: u32,
    log_world_load: u32,
}

#[derive(Clone)]
struct CachedWorld {
    world_id: Option<u16>,
    tracked: bool,
}

#[derive(Clone)]
struct CachedPlayer {
    actor_id: u32,
    world_key: String,
}

#[derive(Clone)]
struct OpenContainer {
    world_id: u16,
    pos: BlockPos,
    container_sym: u32,
    /// Item ID -> total count across player's 46 slots + cursor, kept in sync via InventoryChanged.
    baseline_counts: HashMap<String, i64>,
    /// Last observed item carried on the cursor `(item_id, count)` so cursor pickups/placements
    /// inside the player's own inventory are not misattributed to the open container.
    cursor_item: Option<(String, i64)>,
    /// Counts dropped/picked up via DropItem/PickupItem since last diff so ground drops aren't
    /// misattributed to the open container.
    ground_delta: HashMap<String, i64>,
}

#[derive(Clone)]
struct CachedLookup {
    header: String,
    events: Vec<ResolvedEvent>,
    show_coords: bool,
    page_cmd_prefix: String,
    truncated: bool,
}

#[derive(Clone)]
struct UndoBatch {
    was_rollback: bool,
    /// Per-world sequence IDs whose rolled-back flags were toggled.
    by_world_seqs: BTreeMap<u16, Vec<u64>>,
    /// Block writes to execute to undo (`(world_key, pos, state_to_write)`).
    undo_writes: Vec<(String, BlockPos, String)>,
    /// Block writes to re-apply if undone again.
    redo_writes: Vec<(String, BlockPos, String)>,
}

#[derive(Clone)]
enum JobOwner {
    Console,
    Player(String),
}

impl JobOwner {
    fn key(&self) -> &str {
        match self {
            Self::Console => "CONSOLE",
            Self::Player(u) => u.as_str(),
        }
    }

    fn chat_target(&self) -> ChatTarget {
        match self {
            Self::Console => ChatTarget::Console,
            Self::Player(u) => ChatTarget::Player(u.clone()),
        }
    }
}

enum ActiveJob {
    Scan {
        owner: JobOwner,
        mode: QueryMode,
        header: String,
        show_coords: bool,
        page_cmd_prefix: String,
        scan: Box<ScanJob>,
    },
    ApplyBlocks {
        owner: JobOwner,
        is_rollback: bool,
        silent: bool,
        /// Grouped `(world_key, pos, state)` changes remaining.
        pending: Vec<(String, BlockPos, String)>,
        cursor: usize,
        total_blocks: usize,
        entities_respawned: usize,
        by_world_seqs: BTreeMap<u16, Vec<u64>>,
        undo_batch: UndoBatch,
        started_ms: i64,
    },
}

struct Runtime {
    store: BlockLogStore,
    handlers: HandlerIds,
    worlds: HashMap<String, CachedWorld>,
    players: HashMap<String, CachedPlayer>,
    inspectors: HashSet<String>,
    #[cfg(feature = "fast-batch")]
    inspect_handlers_listening: bool,
    open_containers: HashMap<String, OpenContainer>,
    last_lookup: HashMap<String, CachedLookup>,
    last_undo: HashMap<String, UndoBatch>,
    active_jobs: Vec<ActiveJob>,
    housekeeping_task: Option<u32>,
    stepper_task: Option<u32>,
    hk_seconds: u64,
}

static RUNTIME: LazyLock<Mutex<Option<Runtime>>> = LazyLock::new(|| Mutex::new(None));

// ---------------------------------------------------------------------------
// Helper utilities
// ---------------------------------------------------------------------------

fn now_sec() -> i64 {
    clock::now_millis() / 1000
}

fn send_mm(target: &ChatTarget, mm: &str) {
    let json = blocklog_core::format::minimessage_to_json(mm);
    server::send_chat(target, &json);
}

fn send_lines(target: &ChatTarget, lines: &[String]) {
    for line in lines {
        send_mm(target, line);
    }
}

fn sender_target(sender: &CommandSender) -> ChatTarget {
    match sender.kind {
        SenderKind::Console => ChatTarget::Console,
        SenderKind::Player => match &sender.player {
            Some(uid) => ChatTarget::Player(uid.clone()),
            None => ChatTarget::Console,
        },
    }
}

fn sender_owner(sender: &CommandSender) -> JobOwner {
    match sender.kind {
        SenderKind::Console => JobOwner::Console,
        SenderKind::Player => match &sender.player {
            Some(uid) => JobOwner::Player(uid.clone()),
            None => JobOwner::Console,
        },
    }
}

fn has_perm(sender: &CommandSender, node: &str) -> bool {
    if sender.kind == SenderKind::Console {
        return true;
    }
    let Some(uid) = sender.player.as_deref() else {
        return false;
    };
    // Ask the host resolver for the exact node only. Its verdict already
    // applies LuckPerms precedence end to end: an explicit snapshot
    // verdict for `node` (exact key first, then the closest wildcard,
    // then `*`) wins over everything, so `coreprotect.lookup=false`
    // refuses lookup even under `*` / `coreprotect.*` grants, and a
    // denied `coreprotect.*` refuses every child. With no explicit
    // verdict the manifest `op` defaults in plugin.toml still grant
    // ops. Re-granting `coreprotect.*` or op status here by hand would
    // override those explicit denies, so this guest never does.
    player::has_permission(uid, node)
}

fn allowed_lookup_mask(sender: &CommandSender) -> u32 {
    if has_perm(sender, "coreprotect.lookup") {
        return ActionKind::ALL_MASK;
    }
    if let Some(uid) = sender.player.as_deref()
        && player::explicit_permission(uid, "coreprotect.lookup") == Some(false)
    {
        return 0;
    }
    let mut mask = 0u32;
    for &(node, bits) in LOOKUP_PERMISSION_MASKS {
        if has_perm(sender, node) {
            mask |= bits;
        }
    }
    mask
}

fn is_container_block(state: &str) -> bool {
    let base = state.split_once('[').map(|(b, _)| b).unwrap_or(state);
    matches!(
        base,
        "minecraft:chest"
            | "minecraft:trapped_chest"
            | "minecraft:barrel"
            | "minecraft:ender_chest"
            | "minecraft:hopper"
            | "minecraft:dispenser"
            | "minecraft:dropper"
            | "minecraft:furnace"
            | "minecraft:blast_furnace"
            | "minecraft:smoker"
            | "minecraft:brewing_stand"
            | "minecraft:crafter"
            | "minecraft:chiseled_bookshelf"
    ) || base.contains("shulker_box")
        || base.contains("copper_chest")
}

fn is_interactive_block(state: &str) -> bool {
    if is_container_block(state) {
        return true;
    }
    let base = state.split_once('[').map(|(b, _)| b).unwrap_or(state);
    base.ends_with("_door")
        || base.ends_with("_trapdoor")
        || base.ends_with("_fence_gate")
        || base.ends_with("_button")
        || base.ends_with("_sign")
        || base.ends_with("_bed")
        || matches!(
            base,
            "minecraft:lever"
                | "minecraft:anvil"
                | "minecraft:chipped_anvil"
                | "minecraft:damaged_anvil"
                | "minecraft:crafting_table"
                | "minecraft:enchanting_table"
                | "minecraft:grindstone"
                | "minecraft:smithing_table"
                | "minecraft:stonecutter"
                | "minecraft:cartography_table"
                | "minecraft:loom"
                | "minecraft:lectern"
                | "minecraft:beacon"
                | "minecraft:jukebox"
                | "minecraft:note_block"
                | "minecraft:repeater"
                | "minecraft:comparator"
                | "minecraft:bell"
        )
}

fn offset_block(pos: BlockPos, face: BlockFace) -> BlockPos {
    match face {
        BlockFace::Down => BlockPos { x: pos.x, y: pos.y - 1, z: pos.z },
        BlockFace::Up => BlockPos { x: pos.x, y: pos.y + 1, z: pos.z },
        BlockFace::North => BlockPos { x: pos.x, y: pos.y, z: pos.z - 1 },
        BlockFace::South => BlockPos { x: pos.x, y: pos.y, z: pos.z + 1 },
        BlockFace::West => BlockPos { x: pos.x - 1, y: pos.y, z: pos.z },
        BlockFace::East => BlockPos { x: pos.x + 1, y: pos.y, z: pos.z },
    }
}

fn read_cursor_item(pid: &str) -> Option<(String, i64)> {
    let cur = player::get_cursor_stack(pid)?;
    if cur.is_empty() {
        return None;
    }
    let id = inventory::item_id(&cur);
    let c = i64::from(inventory::item_count(&cur));
    if !id.is_empty() && c > 0 {
        Some((id, c))
    } else {
        None
    }
}

fn snapshot_player_item_counts(pid: &str) -> (HashMap<String, i64>, Option<(String, i64)>) {
    let mut counts: HashMap<String, i64> = HashMap::new();
    #[cfg(feature = "fast-batch")]
    {
        for summary in bindings::fast_batch::get_item_summaries(pid) {
            if !summary.item_id.is_empty() && summary.count > 0 {
                *counts.entry(summary.item_id).or_insert(0) += i64::from(summary.count);
            }
        }
    }
    #[cfg(not(feature = "fast-batch"))]
    {
        for stack in inventory::get_contents(pid) {
            if !stack.is_empty() {
                let id = inventory::item_id(&stack);
                let c = i64::from(inventory::item_count(&stack));
                if !id.is_empty() && c > 0 {
                    *counts.entry(id).or_insert(0) += c;
                }
            }
        }
    }
    let cursor = read_cursor_item(pid);
    if let Some((ref id, c)) = cursor {
        *counts.entry(id.clone()).or_insert(0) += c;
    }
    (counts, cursor)
}

impl Runtime {
    fn refresh_worlds(&mut self) {
        for wi in world::list_worlds() {
            let tracked = self.store.config.is_world_tracked(&wi.id, &wi.name);
            let wid = if tracked {
                Some(self.store.dict.intern_world(&wi.id, &wi.name))
            } else {
                self.store.dict.find_world(&wi.id)
            };
            self.worlds.insert(
                wi.id.clone(),
                CachedWorld {
                    world_id: wid,
                    tracked,
                },
            );
        }
        self.sync_event_listeners();
    }

    fn tracked_world_id(&mut self, world_key: &str) -> Option<u16> {
        if let Some(cw) = self.worlds.get(world_key) {
            return if cw.tracked { cw.world_id } else { None };
        }
        self.refresh_worlds();
        if let Some(cw) = self.worlds.get(world_key) {
            return if cw.tracked { cw.world_id } else { None };
        }
        // Fallback for dynamically created world not yet in cache.
        let tracked = self.store.config.is_world_tracked(world_key, world_key);
        let wid = if tracked {
            Some(self.store.dict.intern_world(world_key, ""))
        } else {
            None
        };
        self.worlds.insert(
            world_key.to_string(),
            CachedWorld {
                world_id: wid,
                tracked,
            },
        );
        wid
    }

    fn ensure_player(&mut self, pid: &str) -> Option<CachedPlayer> {
        if let Some(cp) = self.players.get(pid) {
            return Some(cp.clone());
        }
        let info = server::get_player_info(pid)?;
        let uuid = Uuid::parse_str(&info.uuid).ok()?;
        let ts = now_sec();
        let actor_id = self.store.dict.intern_player(
            uuid,
            &info.name,
            ts,
            self.store.config.username_changes,
        );
        let cp = CachedPlayer {
            actor_id,
            world_key: info.world,
        };
        self.players.insert(pid.to_string(), cp.clone());
        Some(cp)
    }

    fn ensure_stepper_active(&mut self) {
        if self.stepper_task.is_none() && !self.active_jobs.is_empty() {
            self.stepper_task = Some(scheduler::run_task_timer(1, 1));
        }
    }

    fn maybe_stop_stepper(&mut self) {
        if self.active_jobs.is_empty()
            && let Some(id) = self.stepper_task.take()
        {
            scheduler::cancel_task(id);
        }
    }

    fn sync_inv_listener(&self) {
        let has_open = self.store.config.item_transactions && !self.open_containers.is_empty();
        let any_tracked = self.worlds.values().any(|w| w.tracked);
        let cfg = &self.store.config;
        events::set_listening(EventKind::InventoryChanged, has_open);
        events::set_listening(EventKind::MenuClose, has_open);
        events::set_listening(EventKind::DropItem, (any_tracked && cfg.item_drops) || has_open);
        events::set_listening(EventKind::PickupItem, (any_tracked && cfg.item_pickups) || has_open);
    }

    fn sync_config_listeners(&mut self) {
        self.sync_event_listeners();
    }

    fn store_last_lookup(&mut self, key: String, lookup: CachedLookup) {
        if !self.last_lookup.contains_key(&key)
            && self.last_lookup.len() >= MAX_CACHED_LOOKUPS
            && let Some(evict_key) = self.last_lookup.keys().next().cloned()
        {
            self.last_lookup.remove(&evict_key);
        }
        self.last_lookup.insert(key, lookup);
    }

    fn store_last_undo(&mut self, key: String, batch: UndoBatch) {
        if !self.last_undo.contains_key(&key)
            && self.last_undo.len() >= MAX_CACHED_UNDOS
            && let Some(evict_key) = self.last_undo.keys().next().cloned()
        {
            self.last_undo.remove(&evict_key);
        }
        self.last_undo.insert(key, batch);
    }

    fn sync_event_listeners(&mut self) {
        let any_tracked = self.worlds.values().any(|w| w.tracked);
        let any_inspector = !self.inspectors.is_empty();
        let has_open = self.store.config.item_transactions && !self.open_containers.is_empty();
        let cfg = &self.store.config;

        #[cfg(feature = "fast-batch")]
        if self.inspect_handlers_listening != any_inspector {
            bindings::fast_batch::set_handler_listening(self.handlers.inspect_interact, any_inspector);
            bindings::fast_batch::set_handler_listening(self.handlers.inspect_break, any_inspector);
            bindings::fast_batch::set_handler_listening(self.handlers.inspect_place, any_inspector);
            self.inspect_handlers_listening = any_inspector;
        }

        events::set_listening(EventKind::BlockBreak, (any_tracked && cfg.block_break) || any_inspector);
        events::set_listening(EventKind::BlockPlace, (any_tracked && cfg.block_place) || any_inspector);
        events::set_listening(EventKind::PlayerInteract, (any_tracked && cfg.player_interactions) || any_inspector);
        events::set_listening(EventKind::Explode, any_tracked && cfg.explosions);
        events::set_listening(EventKind::LeavesDecay, any_tracked && cfg.leaf_decay);
        events::set_listening(EventKind::PortalCreate, any_tracked && cfg.portals);
        events::set_listening(EventKind::ContainerOpen, any_tracked && cfg.item_transactions);
        events::set_listening(EventKind::InventoryChanged, has_open);
        events::set_listening(EventKind::MenuClose, has_open);
        events::set_listening(EventKind::DropItem, (any_tracked && cfg.item_drops) || has_open);
        events::set_listening(EventKind::PickupItem, (any_tracked && cfg.item_pickups) || has_open);
        events::set_listening(EventKind::EntityDeath, any_tracked && cfg.entity_kills);
        events::set_listening(EventKind::PlayerDeath, any_tracked && cfg.entity_kills);
        events::set_listening(EventKind::AsyncChat, any_tracked && cfg.player_messages);
        events::set_listening(EventKind::PlayerCommandPreprocess, any_tracked && cfg.player_commands);
    }

    fn tracked_and_skipped_world_counts(&self) -> (usize, usize) {
        let tracked = self.worlds.values().filter(|w| w.tracked).count();
        let skipped = self.worlds.values().filter(|w| !w.tracked).count();
        (tracked, skipped)
    }

    /// Execute or enqueue a scan job. Small queries (<= `segments_per_tick` candidate segments)
    /// finish immediately on the spot so `/co inspect`, recent `/co lookup`, and console queries
    /// reply instantaneously; larger scans stream across ticks via `stepper_task`.
    fn submit_scan_job(
        &mut self,
        owner: JobOwner,
        mode: QueryMode,
        header: String,
        show_coords: bool,
        page_cmd_prefix: String,
        query: LookupQuery,
    ) {
        let mut scan = self.store.start_scan(query);
        let budget = self.store.config.segments_per_tick;
        let backend = WasmStorageBackend;
        // Fast path only when one bounded step finishes the whole scan
        // (candidate segments alone no longer guarantee that: the hot scan
        // is chunked too). Anything unfinished queues on the stepper.
        if scan.candidate_segments <= budget {
            let _ = self.store.step_scan(&backend, &mut scan, budget.max(1));
            if scan.is_done() {
                self.finish_scan(owner, mode, header, show_coords, page_cmd_prefix, scan);
                self.refresh_seal_pause();
                return;
            }
            // Fell through: hot buffers need more chunked steps.
        }
        {
            let target = owner.chat_target();
            send_mm(
                &target,
                &format!(
                    "{PREFIX}<gray>Scanning {} segments ({} skipped via Bloom index)...</gray>",
                    scan.candidate_segments, scan.pruned_segments
                ),
            );
            self.active_jobs.push(ActiveJob::Scan {
                owner,
                mode,
                header,
                show_coords,
                page_cmd_prefix,
                scan: Box::new(scan),
            });
            self.refresh_seal_pause();
            self.ensure_stepper_active();
        }
    }

    fn finish_scan(
        &mut self,
        owner: JobOwner,
        mode: QueryMode,
        header: String,
        show_coords: bool,
        page_cmd_prefix: String,
        scan: ScanJob,
    ) {
        let target = owner.chat_target();
        let ts = now_sec();
        match mode {
            QueryMode::Lookup => {
                if scan.query.count_only {
                    send_mm(
                        &target,
                        &format!(
                            "{PREFIX}<white>{}</white> <gray>matching events ({} segments scanned, {} pruned).</gray>",
                            scan.total_matched, scan.scanned_segments, scan.pruned_segments
                        ),
                    );
                    return;
                }
                let lines = format_page_with_cap(
                    &header,
                    &scan.matches,
                    scan.query.page,
                    self.store.config.page_size,
                    ts,
                    show_coords,
                    &page_cmd_prefix,
                    scan.truncated,
                );
                send_lines(&target, &lines);
                self.store_last_lookup(
                    owner.key().to_string(),
                    CachedLookup {
                        header,
                        events: scan.matches,
                        show_coords,
                        page_cmd_prefix,
                        truncated: scan.truncated,
                    },
                );
            }
            QueryMode::Rollback | QueryMode::Restore => {
                let is_rollback = mode == QueryMode::Rollback;
                self.prepare_and_run_mutation(owner, is_rollback, scan);
            }
            QueryMode::Purge => {}
        }
    }

    fn prepare_and_run_mutation(&mut self, owner: JobOwner, is_rollback: bool, scan: ScanJob) {
        let target = owner.chat_target();
        let label = if is_rollback { "Rollback" } else { "Restore" };

        if scan.truncated {
            let cap = scan.query.limit.unwrap_or(scan.matches.len());
            send_mm(
                &target,
                &format!(
                    "{PREFIX}<red>{label} matched more than {cap} events (scan safety cap) and was aborted to avoid a partial/inconsistent state. Narrow r:/t:/u:.</red>"
                ),
            );
            return;
        }

        // Filter eligible events:
        // - Rollback touches un-rolled-back block mutations (+ entity kills if configured).
        // - Restore touches already-rolled-back block mutations.
        let mut eligible: Vec<ResolvedEvent> = scan
            .matches
            .into_iter()
            .filter(|ev| {
                let state_ok = if is_rollback { !ev.rolled_back } else { ev.rolled_back };
                if !state_ok {
                    return false;
                }
                ev.kind.is_block_mutation()
                    || (is_rollback
                        && self.store.config.rollback_entities
                        && ev.kind == ActionKind::EntityKill
                        && ev.old_symbol != "minecraft:player")
            })
            .collect();

        if eligible.is_empty() {
            send_mm(
                &target,
                &format!("{PREFIX}<white>No eligible changes found to {}.</white>", label.to_ascii_lowercase()),
            );
            return;
        }

        // Order matters:
        // - Rollback: newest -> oldest (oldest matching `old_symbol` wins for each (world, x, y, z)).
        // - Restore:  oldest -> newest (newest matching `new_symbol` wins for each (world, x, y, z)).
        if is_rollback {
            eligible.sort_by(|a, b| b.time_sec.cmp(&a.time_sec).then_with(|| b.seq_id.cmp(&a.seq_id)));
        } else {
            eligible.sort_by(|a, b| a.time_sec.cmp(&b.time_sec).then_with(|| a.seq_id.cmp(&b.seq_id)));
        }

        // Deduplicate block writes per coordinate while keeping the exact pre/post pair for /co undo.
        type PosKey = (u16, i32, i32, i32);
        type PosWrite = (String, String, String);
        let mut by_pos: BTreeMap<PosKey, PosWrite> = BTreeMap::new();
        let mut by_world_seqs: BTreeMap<u16, Vec<u64>> = BTreeMap::new();
        let mut entity_respawns: Vec<(String, String, Vec3, u16, u64)> = Vec::new();

        for ev in &eligible {
            if ev.kind.is_block_mutation() {
                by_world_seqs.entry(ev.world_id).or_default().push(ev.seq_id);
                let key = (ev.world_id, ev.x, ev.y, ev.z);
                let desired = if is_rollback {
                    ev.old_symbol.clone()
                } else {
                    ev.new_symbol.clone()
                };
                let inverse = if is_rollback {
                    ev.new_symbol.clone()
                } else {
                    ev.old_symbol.clone()
                };
                by_pos
                    .entry(key)
                    .and_modify(|entry| {
                        // Later entry in our walk overrides desired final state.
                        entry.1 = desired.clone();
                    })
                    .or_insert((ev.world_key.clone(), desired, inverse));
            } else if is_rollback && ev.kind == ActionKind::EntityKill {
                entity_respawns.push((
                    ev.world_key.clone(),
                    ev.old_symbol.clone(),
                    Vec3 {
                        x: f64::from(ev.x) + 0.5,
                        y: f64::from(ev.y),
                        z: f64::from(ev.z) + 0.5,
                    },
                    ev.world_id,
                    ev.seq_id,
                ));
            }
        }

        let total_changes = by_pos.len().saturating_add(entity_respawns.len());
        if total_changes > self.store.config.max_rollback_blocks {
            send_mm(
                &target,
                &format!(
                    "{PREFIX}<red>{label} affects {} changes ({} blocks, {} entities), exceeding max-rollback-blocks ({}). Narrow r:/t:/u:.</red>",
                    total_changes,
                    by_pos.len(),
                    entity_respawns.len(),
                    self.store.config.max_rollback_blocks
                ),
            );
            return;
        }

        if scan.query.preview {
            send_mm(
                &target,
                &format!(
                    "{PREFIX}<yellow>[Preview]</yellow> <white>{label}</white> <gray>would modify</gray> <white>{}</white> <gray>blocks ({} events, {} entities).</gray>",
                    by_pos.len(),
                    eligible.len(),
                    entity_respawns.len()
                ),
            );
            return;
        }

        // Respawn killed entities immediately (bounded small count).
        let mut entities_respawned = 0usize;
        for (wkey, kind, pos, wid, seq) in entity_respawns {
            if entity::summon(&wkey, &kind, pos).is_some() {
                entities_respawned += 1;
                by_world_seqs.entry(wid).or_default().push(seq);
            }
        }

        let mut pending: Vec<(String, BlockPos, String)> = Vec::with_capacity(by_pos.len());
        let mut undo_writes: Vec<(String, BlockPos, String)> = Vec::with_capacity(by_pos.len());
        for ((_, x, y, z), (wkey, desired, inverse)) in by_pos {
            let pos = BlockPos { x, y, z };
            pending.push((wkey.clone(), pos, desired));
            undo_writes.push((wkey, pos, inverse));
        }

        let total_blocks = pending.len();
        let undo_batch = UndoBatch {
            was_rollback: is_rollback,
            by_world_seqs: by_world_seqs.clone(),
            undo_writes,
            redo_writes: pending.clone(),
        };

        let started_ms = clock::now_millis();
        let mut job = ActiveJob::ApplyBlocks {
            owner,
            is_rollback,
            silent: scan.query.silent,
            pending,
            cursor: 0,
            total_blocks,
            entities_respawned,
            by_world_seqs,
            undo_batch,
            started_ms,
        };

        // Small rollbacks (<= blocks_per_tick) finish synchronously in one tick!
        if total_blocks <= self.store.config.blocks_per_tick {
            self.step_apply_blocks(&mut job);
        } else {
            if !scan.query.silent {
                send_mm(
                    &target,
                    &format!(
                        "{PREFIX}<white>{label} started:</white> <gray>pacing {} blocks ({} blocks/tick)...</gray>",
                        total_blocks, self.store.config.blocks_per_tick
                    ),
                );
            }
            self.active_jobs.push(job);
            self.ensure_stepper_active();
        }
    }

    /// Apply up to `blocks_per_tick` block changes for an `ApplyBlocks` job. Returns `true` when done.
    fn step_apply_blocks(&mut self, job: &mut ActiveJob) -> bool {
        let ActiveJob::ApplyBlocks {
            owner,
            is_rollback,
            silent,
            pending,
            cursor,
            total_blocks,
            entities_respawned,
            by_world_seqs,
            undo_batch,
            started_ms,
        } = job
        else {
            return true;
        };

        let budget = self.store.config.blocks_per_tick;
        let end = (*cursor + budget).min(pending.len());
        if *cursor < end {
            // Group slice by world_key so each world executes in a single `world::set_blocks` call.
            let mut per_world: BTreeMap<&str, Vec<(BlockPos, String)>> = BTreeMap::new();
            for (wkey, pos, state) in &pending[*cursor..end] {
                per_world
                    .entry(wkey.as_str())
                    .or_default()
                    .push((*pos, state.clone()));
            }
            for (wkey, batch) in per_world {
                let _ = world::set_blocks(wkey, &batch);
            }
            *cursor = end;
        }

        if *cursor < pending.len() {
            return false;
        }

        // Persist rollback ledger flags (zero segment rewrites!).
        let mut backend = WasmStorageBackend;
        for (&wid, seqs) in by_world_seqs.iter() {
            let res = if *is_rollback {
                self.store.mark_rolled_back(&mut backend, wid, seqs)
            } else {
                self.store.clear_rolled_back(&mut backend, wid, seqs)
            };
            if let Err(e) = res {
                log::log(log::Level::Warn, &format!("blocklog rb.bin write error: {e}"));
            }
        }

        self.store_last_undo(owner.key().to_string(), undo_batch.clone());

        if !*silent {
            let elapsed_ms = (clock::now_millis() - *started_ms).max(0);
            let verb = if *is_rollback { "Rollback" } else { "Restore" };
            let ent_note = if *entities_respawned > 0 {
                format!(", {} entities restored", *entities_respawned)
            } else {
                String::new()
            };
            send_mm(
                &owner.chat_target(),
                &format!(
                    "{PREFIX}<white>{verb} finished:</white> <#31B0E6>{}</#31B0E6> <gray>blocks modified{ent_note} ({:.2}s).</gray>",
                    *total_blocks,
                    elapsed_ms as f64 / 1000.0
                ),
            );
        }
        true
    }

    fn inspect_position(&mut self, pid: &str, world_key: &str, pos: BlockPos, container_focus: bool) {
        let target = ChatTarget::Player(pid.to_string());
        let Some(wid) = self.tracked_world_id(world_key) else {
            send_mm(
                &target,
                &format!("{PREFIX}<gray>World '{world_key}' is excluded (ephemeral).</gray>"),
            );
            return;
        };
        let header = format!("({}/{}/{})", pos.x, pos.y, pos.z);
        let q = LookupQuery::inspect_block(wid, pos.x, pos.y, pos.z, container_focus);
        self.submit_scan_job(
            JobOwner::Player(pid.to_string()),
            QueryMode::Lookup,
            header,
            false,
            "/co l".to_string(),
            q,
        );
    }

    fn tick_stepper(&mut self) {
        if self.active_jobs.is_empty() {
            self.maybe_stop_stepper();
            return;
        }
        let mut job = self.active_jobs.remove(0);
        let mut done = false;
        let mut finished_scan = None;
        match &mut job {
            ActiveJob::Scan { scan, .. } => {
                let backend = WasmStorageBackend;
                let budget = self.store.config.segments_per_tick;
                if self.store.step_scan(&backend, scan, budget) {
                    done = true;
                }
            }
            ActiveJob::ApplyBlocks { .. } => {
                if self.step_apply_blocks(&mut job) {
                    done = true;
                }
            }
        }
        if done {
            if let ActiveJob::Scan {
                owner,
                mode,
                header,
                show_coords,
                page_cmd_prefix,
                scan,
            } = job
            {
                finished_scan = Some((owner, mode, header, show_coords, page_cmd_prefix, *scan));
            }
        } else {
            self.active_jobs.insert(0, job);
        }
        if let Some((owner, mode, header, show_coords, page_cmd_prefix, scan)) = finished_scan {
            self.finish_scan(owner, mode, header, show_coords, page_cmd_prefix, scan);
        }
        self.refresh_seal_pause();
        self.maybe_stop_stepper();
    }

    /// Pause chunk sealing while any scan job is active so the scan's
    /// segment snapshot + chunked hot scan see each event exactly once.
    fn refresh_seal_pause(&mut self) {
        let any_scan = self
            .active_jobs
            .iter()
            .any(|j| matches!(j, ActiveJob::Scan { .. }));
        self.store.set_seal_paused(any_scan);
    }

    /// Drive bounded maintenance units until idle or the wall budget runs
    /// out. Returns `(segments_sealed, sessions_completed, last_session)`
    /// where `last_session` is `(world_id, segments, events)` of the most
    /// recently completed seal session, for logging.
    fn run_maintenance_bounded(
        &mut self,
        backend: &mut WasmStorageBackend,
        allow_wal: bool,
        budget_ms: i64,
    ) -> (usize, usize, Option<(u16, usize, usize)>) {
        let start_ms = clock::now_millis();
        let mut sealed_chunks = 0usize;
        let mut sessions_done = 0usize;
        let mut last_session = None;
        loop {
            match self.store.step_maintenance(backend, allow_wal) {
                Ok(MaintenanceStep::Idle) => break,
                Ok(MaintenanceStep::SegmentSealed {
                    world_id,
                    session_done,
                    session_segments,
                    session_events,
                    ..
                }) => {
                    sealed_chunks += 1;
                    if session_done {
                        sessions_done += 1;
                        last_session = Some((world_id, session_segments, session_events));
                    }
                }
                Ok(_) => {}
                Err(e) => {
                    log::log(log::Level::Warn, &format!("blocklog maintenance error: {e}"));
                    break;
                }
            }
            if clock::now_millis().saturating_sub(start_ms) >= budget_ms {
                break;
            }
        }
        (sealed_chunks, sessions_done, last_session)
    }

    fn tick_housekeeping(&mut self) {
        self.hk_seconds = self.hk_seconds.wrapping_add(1);
        // WAL appends keep their configured cadence; dict/manifest encode
        // chunks and seal chunks progress every tick. Each unit is bounded
        // (see blocklog-core MAINTENANCE_*), and the loop itself stops at a
        // wall budget well under the 25 ms guest CPU budget, so a loaded
        // history can never trap this callback the way a whole-segment
        // flush+compress in one call did.
        let allow_wal = self
            .hk_seconds
            .is_multiple_of(self.store.config.wal_flush_seconds.max(1));
        let mut backend = WasmStorageBackend;
        let (_, _, last_session) =
            self.run_maintenance_bounded(&mut backend, allow_wal, MAINTENANCE_WALL_BUDGET_MS);
        if let Some((wid, segments, events)) = last_session {
            log::log(
                log::Level::Info,
                &format!("[blocklog] compacted world {wid}: sealed {segments} segment(s), {events} events"),
            );
        }
        if let Some(rep) = self.store.take_purge_report() {
            log::log(
                log::Level::Info,
                &format!(
                    "[blocklog] purge finished: {} segment(s) dropped, {} repacked, {} events removed",
                    rep.segments_dropped, rep.segments_repacked, rep.events_removed
                ),
            );
        }
    }
}

// ---------------------------------------------------------------------------
// Command dispatch
// ---------------------------------------------------------------------------

fn handle_command(sender: CommandSender, args: Vec<String>) {
    let target = sender_target(&sender);
    let sub = args
        .first()
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_else(|| "help".to_string());
    let rest: Vec<String> = if args.len() > 1 {
        args[1..].to_vec()
    } else {
        Vec::new()
    };

    let mut guard = RUNTIME.lock();
    let Some(rt) = guard.as_mut() else {
        return;
    };

    match sub.as_str() {
        "help" | "h" | "?" => {
            if !has_perm(&sender, "coreprotect.help") {
                send_mm(&target, &format!("{PREFIX}<red>You don't have permission.</red>"));
                return;
            }
            send_lines(&target, &format_help());
        }
        "inspect" | "i" => {
            if !has_perm(&sender, "coreprotect.inspect") {
                send_mm(&target, &format!("{PREFIX}<red>You don't have permission.</red>"));
                return;
            }
            let Some(uid) = sender.player.clone() else {
                send_mm(&target, &format!("{PREFIX}<red>Only players can use inspect mode.</red>"));
                return;
            };
            if rt.inspectors.remove(&uid) {
                rt.sync_event_listeners();
                send_mm(&target, &format!("{PREFIX}<white>Inspector disabled.</white>"));
            } else {
                rt.inspectors.insert(uid);
                rt.sync_event_listeners();
                send_mm(
                    &target,
                    &format!("{PREFIX}<white>Inspector enabled.</white> <gray>(Left-click block or right-click container/face)</gray>"),
                );
            }
        }
        "status" | "version" => {
            if !has_perm(&sender, "coreprotect.status") {
                send_mm(&target, &format!("{PREFIX}<red>You don't have permission.</red>"));
                return;
            }
            let stats = rt.store.stats();
            let (tracked, skipped) = rt.tracked_and_skipped_world_counts();
            let lines = format_status(&stats, server::tps(), tracked, skipped);
            send_lines(&target, &lines);
        }
        "reload" => {
            if !has_perm(&sender, "coreprotect.reload") {
                send_mm(&target, &format!("{PREFIX}<red>You don't have permission.</red>"));
                return;
            }
            let cfg_text = storage::read_config(CONFIG_FILE).unwrap_or_default();
            rt.store.config = BlockLogConfig::parse_yaml(&cfg_text);
            rt.worlds.clear();
            rt.refresh_worlds();
            rt.sync_config_listeners();
            send_mm(&target, &format!("{PREFIX}<white>Configuration reloaded.</white>"));
        }
        "compact" => {
            if !has_perm(&sender, "coreprotect.purge") {
                send_mm(&target, &format!("{PREFIX}<red>You don't have permission.</red>"));
                return;
            }
            let mut backend = WasmStorageBackend;
            let stats_before = rt.store.stats();
            // Always bounded: queued seal sessions seal in
            // `MAINTENANCE_SEAL_CHUNK_EVENTS` chunks (WAL generations
            // rotated, manifest persisted only after segments land) and
            // dict/manifest encodes run as single maintenance units,
            // all driven under the callback wall budget; housekeeping
            // finishes whatever remains. The historical synchronous
            // `seal_world` fast path looped whole dict/manifest encodes
            // inside this callback — the loaded-history trap.
            let mut queued = 0usize;
            for ws in &stats_before.worlds {
                if ws.hot_events > 0 {
                    rt.store.request_seal(ws.world_id);
                    queued += 1;
                }
            }
            let (chunks, sessions_done, _) =
                rt.run_maintenance_bounded(&mut backend, true, MAINTENANCE_WALL_BUDGET_MS);
            let stats = rt.store.stats();
            if rt.store.is_maintenance_idle() {
                send_mm(
                    &target,
                    &format!(
                        "{PREFIX}<white>Compacted {sessions_done} world buffer(s).</white> <gray>Disk: {} ({:.2} B/event).</gray>",
                        blocklog_core::format::format_bytes(stats.total_disk_bytes),
                        stats.bytes_per_event
                    ),
                );
            } else {
                send_mm(
                    &target,
                    &format!(
                        "{PREFIX}<white>Compaction scheduled for {queued} world buffer(s):</white> <gray>{chunks} chunk(s) sealed now, the rest continues in the background (WAL remains durable).</gray>",
                    ),
                );
            }
        }
        "lookup" | "l" => {
            let allowed_mask = allowed_lookup_mask(&sender);
            if allowed_mask == 0 {
                send_mm(&target, &format!("{PREFIX}<red>You don't have permission.</red>"));
                return;
            }
            // Quick page flip (`/co l 2`) reuses the cached lookup without re-reading segments!
            if rest.len() == 1
                && let Ok(page) = rest[0].parse::<usize>()
            {
                let owner_key = sender_owner(&sender).key().to_string();
                if let Some(cached) = rt.last_lookup.get(&owner_key) {
                    let lines = format_page_with_cap(
                        &cached.header,
                        &cached.events,
                        page,
                        rt.store.config.page_size,
                        now_sec(),
                        cached.show_coords,
                        &cached.page_cmd_prefix,
                        cached.truncated,
                    );
                    send_lines(&target, &lines);
                    return;
                }
            }
            let origin = sender_origin(rt, &sender);
            let mut q = match parse_query(
                &rest,
                origin.as_ref(),
                &rt.store.dict,
                &rt.store.config,
                now_sec(),
                QueryMode::Lookup,
            ) {
                Ok(q) => q,
                Err(e) => {
                    send_mm(&target, &format!("{PREFIX}<red>{}</red>", escape_mm(&e)));
                    return;
                }
            };
            if let Err(e) = apply_lookup_permission_mask(&mut q, allowed_mask) {
                send_mm(&target, &format!("{PREFIX}<red>{}</red>", escape_mm(&e)));
                return;
            }
            rt.submit_scan_job(
                sender_owner(&sender),
                QueryMode::Lookup,
                "Lookup Results".to_string(),
                true,
                "/co l".to_string(),
                q,
            );
        }
        "near" => {
            let allowed_mask = allowed_lookup_mask(&sender);
            if allowed_mask == 0 {
                send_mm(&target, &format!("{PREFIX}<red>You don't have permission.</red>"));
                return;
            }
            let r = rest
                .first()
                .and_then(|s| s.parse::<i32>().ok())
                .unwrap_or(5);
            let origin = sender_origin(rt, &sender);
            let synth = vec![format!("r:{r}"), "t:24h".to_string()];
            let mut q = match parse_query(
                &synth,
                origin.as_ref(),
                &rt.store.dict,
                &rt.store.config,
                now_sec(),
                QueryMode::Lookup,
            ) {
                Ok(q) => q,
                Err(e) => {
                    send_mm(&target, &format!("{PREFIX}<red>{}</red>", escape_mm(&e)));
                    return;
                }
            };
            if let Err(e) = apply_lookup_permission_mask(&mut q, allowed_mask) {
                send_mm(&target, &format!("{PREFIX}<red>{}</red>", escape_mm(&e)));
                return;
            }
            rt.submit_scan_job(
                sender_owner(&sender),
                QueryMode::Lookup,
                format!("Nearby (r:{r})"),
                true,
                "/co l".to_string(),
                q,
            );
        }
        "rollback" | "rb" => {
            if !has_perm(&sender, "coreprotect.rollback") {
                send_mm(&target, &format!("{PREFIX}<red>You don't have permission.</red>"));
                return;
            }
            let origin = sender_origin(rt, &sender);
            let q = match parse_query(
                &rest,
                origin.as_ref(),
                &rt.store.dict,
                &rt.store.config,
                now_sec(),
                QueryMode::Rollback,
            ) {
                Ok(q) => q,
                Err(e) => {
                    send_mm(&target, &format!("{PREFIX}<red>{}</red>", escape_mm(&e)));
                    return;
                }
            };
            rt.submit_scan_job(
                sender_owner(&sender),
                QueryMode::Rollback,
                "Rollback".to_string(),
                false,
                "/co l".to_string(),
                q,
            );
        }
        "restore" | "rs" => {
            if !has_perm(&sender, "coreprotect.restore") {
                send_mm(&target, &format!("{PREFIX}<red>You don't have permission.</red>"));
                return;
            }
            let origin = sender_origin(rt, &sender);
            let q = match parse_query(
                &rest,
                origin.as_ref(),
                &rt.store.dict,
                &rt.store.config,
                now_sec(),
                QueryMode::Restore,
            ) {
                Ok(q) => q,
                Err(e) => {
                    send_mm(&target, &format!("{PREFIX}<red>{}</red>", escape_mm(&e)));
                    return;
                }
            };
            rt.submit_scan_job(
                sender_owner(&sender),
                QueryMode::Restore,
                "Restore".to_string(),
                false,
                "/co l".to_string(),
                q,
            );
        }
        "undo" => {
            if !has_perm(&sender, "coreprotect.rollback") && !has_perm(&sender, "coreprotect.restore") {
                send_mm(&target, &format!("{PREFIX}<red>You don't have permission.</red>"));
                return;
            }
            let owner = sender_owner(&sender);
            let Some(prev) = rt.last_undo.remove(owner.key()) else {
                send_mm(&target, &format!("{PREFIX}<white>Nothing to undo.</white>"));
                return;
            };
            let new_is_rollback = !prev.was_rollback;
            let total_blocks = prev.undo_writes.len();
            let swapped = UndoBatch {
                was_rollback: new_is_rollback,
                by_world_seqs: prev.by_world_seqs.clone(),
                undo_writes: prev.redo_writes.clone(),
                redo_writes: prev.undo_writes.clone(),
            };
            let mut job = ActiveJob::ApplyBlocks {
                owner,
                is_rollback: new_is_rollback,
                silent: false,
                pending: prev.undo_writes,
                cursor: 0,
                total_blocks,
                entities_respawned: 0,
                by_world_seqs: prev.by_world_seqs,
                undo_batch: swapped,
                started_ms: clock::now_millis(),
            };
            if total_blocks <= rt.store.config.blocks_per_tick {
                rt.step_apply_blocks(&mut job);
            } else {
                rt.active_jobs.push(job);
                rt.ensure_stepper_active();
            }
        }
        "purge" => {
            if !has_perm(&sender, "coreprotect.purge") {
                send_mm(&target, &format!("{PREFIX}<red>You don't have permission.</red>"));
                return;
            }
            let q = match parse_query(
                &rest,
                None,
                &rt.store.dict,
                &rt.store.config,
                now_sec(),
                QueryMode::Purge,
            ) {
                Ok(q) => q,
                Err(e) => {
                    send_mm(&target, &format!("{PREFIX}<red>{}</red>", escape_mm(&e)));
                    return;
                }
            };
            let cutoff = q.time_from.unwrap_or(0);
            let wfilter = match q.spatial {
                SpatialFilter::WorldOnly { world_id } => Some(world_id),
                _ => None,
            };
            let dur_label = rest
                .iter()
                .find_map(|a| {
                    let (k, v) = a.split_once(':')?;
                    if k.eq_ignore_ascii_case("t") || k.eq_ignore_ascii_case("time") {
                        Some(v.trim().to_string())
                    } else {
                        None
                    }
                })
                .unwrap_or_else(|| "cutoff".to_string());
            let mut backend = WasmStorageBackend;
            // Bounded like compact: the purge job drops/repacks segments
            // and trims hot buffers one bounded unit per maintenance
            // step, driven here only inside the wall budget while
            // housekeeping finishes the rest. The synchronous core
            // `purge` (whole-history scan + repack + flush in one call)
            // is exactly the callback trap being avoided.
            if !rt.store.request_purge(cutoff, wfilter, q.optimize) {
                send_mm(
                    &target,
                    &format!("{PREFIX}<gray>A purge is already in progress; let it finish before starting another.</gray>"),
                );
                return;
            }
            rt.run_maintenance_bounded(&mut backend, true, MAINTENANCE_WALL_BUDGET_MS);
            if let Some(rep) = rt.store.take_purge_report() {
                send_mm(&target, &format_purge(&rep, &escape_mm(&dur_label)));
            } else {
                send_mm(
                    &target,
                    &format!("{PREFIX}<white>Purge scheduled.</white> <gray>Old history is being deleted in bounded background chunks; survivors stay queryable and the summary is logged when it finishes.</gray>"),
                );
            }
        }
        "teleport" | "tp" => {
            if !has_perm(&sender, "coreprotect.teleport") {
                send_mm(&target, &format!("{PREFIX}<red>You don't have permission.</red>"));
                return;
            }
            let Some(uid) = sender.player.as_deref() else {
                send_mm(&target, &format!("{PREFIX}<red>Only players can teleport.</red>"));
                return;
            };
            let (world_key, x, y, z) = if rest.len() >= 4 {
                let resolved_world = rt
                    .store
                    .dict
                    .find_world(&rest[0])
                    .and_then(|wid| rt.store.dict.world(wid).map(|w| w.key.clone()))
                    .or_else(|| {
                        world::list_worlds()
                            .into_iter()
                            .find(|w| {
                                w.id.eq_ignore_ascii_case(&rest[0])
                                    || w.name.eq_ignore_ascii_case(&rest[0])
                            })
                            .map(|w| w.id)
                    })
                    .unwrap_or_else(|| rest[0].clone());
                let (Ok(x), Ok(y), Ok(z)) = (
                    rest[1].parse::<f64>(),
                    rest[2].parse::<f64>(),
                    rest[3].parse::<f64>(),
                ) else {
                    send_mm(&target, &format!("{PREFIX}<red>Invalid coordinates.</red>"));
                    return;
                };
                (resolved_world, x, y, z)
            } else if rest.len() == 3 {
                let (Ok(x), Ok(y), Ok(z)) = (
                    rest[0].parse::<f64>(),
                    rest[1].parse::<f64>(),
                    rest[2].parse::<f64>(),
                ) else {
                    send_mm(&target, &format!("{PREFIX}<red>Invalid coordinates.</red>"));
                    return;
                };
                let cur_world = server::get_player_info(uid)
                    .map(|info| info.world)
                    .unwrap_or_else(|| "minecraft:overworld".to_string());
                (cur_world, x, y, z)
            } else {
                send_mm(&target, &format!("{PREFIX}<gray>Usage: /co tp <world> <x> <y> <z></gray>"));
                return;
            };
            if !x.is_finite() || !y.is_finite() || !z.is_finite() {
                send_mm(&target, &format!("{PREFIX}<red>Invalid coordinates.</red>"));
                return;
            }
            player::teleport(
                uid,
                &Location {
                    world: world_key,
                    pos: Vec3 {
                        x: x + 0.5,
                        y: y + 0.5,
                        z: z + 0.5,
                    },
                    yaw: 0.0,
                    pitch: 0.0,
                },
            );
            send_mm(
                &target,
                &format!("{PREFIX}<gray>Teleported to ({x:.0}, {y:.0}, {z:.0}).</gray>"),
            );
        }
        _ => {
            send_mm(
                &target,
                &format!("{PREFIX}<red>Unknown subcommand '{sub}'.</red> <gray>Try /co help</gray>"),
            );
        }
    }
}

fn sender_origin(rt: &mut Runtime, sender: &CommandSender) -> Option<QueryOrigin> {
    let uid = sender.player.as_deref()?;
    let info = server::get_player_info(uid)?;
    let wid = rt.store.dict.find_world(&info.world);
    Some(QueryOrigin {
        world_id: wid,
        x: info.x.floor() as i32,
        y: info.y.floor() as i32,
        z: info.z.floor() as i32,
    })
}

// ---------------------------------------------------------------------------
// Guest plugin entrypoints
// ---------------------------------------------------------------------------

struct BlockLogPlugin;

impl Guest for BlockLogPlugin {
    fn on_enable() {
        let cfg_text = match storage::read_config(CONFIG_FILE) {
            Some(t) => t,
            None => {
                let tmpl = BlockLogConfig::default_yaml_template();
                let _ = storage::write_file(CONFIG_FILE, tmpl.as_bytes());
                tmpl
            }
        };
        let cfg = BlockLogConfig::parse_yaml(&cfg_text);
        let backend = WasmStorageBackend;
        let store = BlockLogStore::open(&backend, cfg);

        let handlers = HandlerIds {
            inspect_interact: events::register(EventKind::PlayerInteract, Priority::High, true),
            inspect_break: events::register(EventKind::BlockBreak, Priority::High, true),
            inspect_place: events::register(EventKind::BlockPlace, Priority::High, true),
            log_break: events::register(EventKind::BlockBreak, Priority::Monitor, true),
            log_place: events::register(EventKind::BlockPlace, Priority::Monitor, true),
            log_explode: events::register(EventKind::Explode, Priority::Monitor, true),
            log_leaves: events::register(EventKind::LeavesDecay, Priority::Monitor, true),
            log_portal: events::register(EventKind::PortalCreate, Priority::Monitor, true),
            log_interact: events::register(EventKind::PlayerInteract, Priority::Monitor, true),
            log_container_open: events::register(EventKind::ContainerOpen, Priority::Monitor, false),
            log_inv_changed: events::register(EventKind::InventoryChanged, Priority::Monitor, false),
            log_menu_close: events::register(EventKind::MenuClose, Priority::Monitor, false),
            log_drop: events::register(EventKind::DropItem, Priority::Monitor, true),
            log_pickup: events::register(EventKind::PickupItem, Priority::Monitor, true),
            log_entity_death: events::register(EventKind::EntityDeath, Priority::Monitor, true),
            log_player_death: events::register(EventKind::PlayerDeath, Priority::Monitor, true),
            // High (ignore_cancelled): runs after vanish (Low) and game-mode chat handlers
            // (Normal) so blocked/private lines are skipped, yet before chatcolor/chat (Highest)
            // cancel vanilla PlayerChat to deliver unsigned formatted SystemChat.
            log_chat: events::register(EventKind::AsyncChat, Priority::High, true),
            log_cmd: events::register(EventKind::PlayerCommandPreprocess, Priority::Monitor, true),
            log_join: events::register(EventKind::PlayerJoin, Priority::Monitor, false),
            log_quit: events::register(EventKind::PlayerQuit, Priority::Monitor, false),
            log_dim_change: events::register(EventKind::DimensionChange, Priority::Monitor, false),
            log_world_load: events::register(EventKind::WorldLoad, Priority::Monitor, false),
        };

        // Performance gate: mute `InventoryChanged` until at least one player opens a container!
        events::set_listening(EventKind::InventoryChanged, false);

        // 1 Hz housekeeping timer (WAL flush every `wal-flush-seconds` + 1-segment seal cap).
        let hk_task = scheduler::run_task_timer(20, 20);

        let mut rt = Runtime {
            store,
            handlers,
            worlds: HashMap::new(),
            players: HashMap::new(),
            inspectors: HashSet::new(),
            #[cfg(feature = "fast-batch")]
            inspect_handlers_listening: true,
            open_containers: HashMap::new(),
            last_lookup: HashMap::new(),
            last_undo: HashMap::new(),
            active_jobs: Vec::new(),
            housekeeping_task: Some(hk_task),
            stepper_task: None,
            hk_seconds: 0,
        };
        rt.refresh_worlds();
        rt.sync_config_listeners();

        // Seed online players in case of hot-reload.
        let ts = now_sec();
        for p in server::online_players() {
            if let Ok(uuid) = Uuid::parse_str(&p.uuid) {
                let aid = rt.store.dict.intern_player(
                    uuid,
                    &p.name,
                    ts,
                    rt.store.config.username_changes,
                );
                rt.players.insert(
                    p.uuid.clone(),
                    CachedPlayer {
                        actor_id: aid,
                        world_key: p.world,
                    },
                );
            }
        }

        let stats = rt.store.stats();
        let (tracked, skipped) = rt.tracked_and_skipped_world_counts();
        log::log(
            log::Level::Info,
            &format!(
                "[blocklog] enabled (BCP1 columnar engine): {} events in {} segments ({:.2} B/event), {tracked} tracked / {skipped} ephemeral worlds skipped",
                stats.total_events, stats.segment_count, stats.bytes_per_event
            ),
        );

        *RUNTIME.lock() = Some(rt);
    }

    fn on_disable() {
        let mut guard = RUNTIME.lock();
        if let Some(mut rt) = guard.take() {
            if let Some(id) = rt.housekeeping_task.take() {
                scheduler::cancel_task(id);
            }
            if let Some(id) = rt.stepper_task.take() {
                scheduler::cancel_task(id);
            }
            // Bounded shutdown: prioritize durability units (dict -> WAL ->
            // rollbacks -> manifest) inside the wall budget so no RAM-buffered
            // events or rollback flags are lost if budget runs out, then spend
            // any remaining budget on sealing/purge chunks. Anything left over
            // is still recoverable from WAL on next enable: pre-rotation WAL
            // files are only unlinked after a clean manifest persists.
            rt.store.set_seal_paused(false);
            let mut backend = WasmStorageBackend;
            let start_ms = clock::now_millis();
            let mut failed = false;
            loop {
                let step = match rt.store.step_durability(&mut backend) {
                    Ok(MaintenanceStep::Idle) => rt.store.step_maintenance(&mut backend, true),
                    other => other,
                };
                match step {
                    Ok(MaintenanceStep::Idle) => break,
                    Ok(_) => {}
                    Err(e) => {
                        log::log(
                            log::Level::Warn,
                            &format!("[blocklog] shutdown flush failed: {e}"),
                        );
                        failed = true;
                        break;
                    }
                }
                if clock::now_millis().saturating_sub(start_ms) >= SHUTDOWN_WALL_BUDGET_MS {
                    break;
                }
            }
            let stats = rt.store.stats();
            if failed {
                // Already logged above.
            } else if rt.store.is_maintenance_idle() {
                log::log(
                    log::Level::Info,
                    &format!(
                        "[blocklog] flushed cleanly ({} events, {} segments, {:.2} B/event)",
                        stats.total_events, stats.segment_count, stats.bytes_per_event
                    ),
                );
            } else {
                log::log(
                    log::Level::Warn,
                    &format!(
                        "[blocklog] shutdown flush incomplete within budget ({} events, {} hot in RAM/WAL tail, {} segments); unflushed tail relies on WAL recovery on next enable",
                        stats.total_events, stats.hot_events, stats.segment_count
                    ),
                );
            }
        }
    }

    fn on_event(handler: u32, mut event: Event) -> Event {
        let mut guard = RUNTIME.lock();
        let Some(rt) = guard.as_mut() else {
            return event;
        };

        // --- Inspect interception (Priority::High) ---
        if handler == rt.handlers.inspect_interact {
            if let Event::PlayerInteract(ref mut ev) = event
                && rt.inspectors.contains(&ev.player)
                && let Some(pos) = ev.pos
            {
                match ev.action {
                    InteractAction::LeftClickBlock => {
                        ev.cancelled = true;
                        if let Some(cp) = rt.ensure_player(&ev.player) {
                            rt.inspect_position(&ev.player, &cp.world_key, pos, false);
                        }
                    }
                    InteractAction::RightClickBlock => {
                        ev.cancelled = true;
                        if let Some(cp) = rt.ensure_player(&ev.player) {
                            let clicked_state = world::get_block(&cp.world_key, pos);
                            if is_container_block(&clicked_state) {
                                rt.inspect_position(&ev.player, &cp.world_key, pos, true);
                            } else {
                                let target_pos = ev.face.map(|f| offset_block(pos, f)).unwrap_or(pos);
                                rt.inspect_position(&ev.player, &cp.world_key, target_pos, false);
                            }
                        }
                    }
                    _ => {}
                }
            }
            return event;
        }
        if handler == rt.handlers.inspect_break {
            if let Event::BlockBreak(ref mut ev) = event
                && rt.inspectors.contains(&ev.player)
            {
                ev.cancelled = true;
            }
            return event;
        }
        if handler == rt.handlers.inspect_place {
            if let Event::BlockPlace(ref mut ev) = event
                && rt.inspectors.contains(&ev.player)
            {
                ev.cancelled = true;
            }
            return event;
        }

        // --- Monitor logging handlers ---
        let ts = now_sec();
        match &event {
            Event::WorldLoad(_) if handler == rt.handlers.log_world_load => {
                rt.refresh_worlds();
            }
            Event::PlayerJoin(ev) if handler == rt.handlers.log_join => {
                if let Some(info) = server::get_player_info(&ev.player)
                    && let Ok(uuid) = Uuid::parse_str(&info.uuid)
                {
                    let actor_id = rt.store.dict.intern_player(
                        uuid,
                        &info.name,
                        ts,
                        rt.store.config.username_changes,
                    );
                    rt.players.insert(
                        ev.player.clone(),
                        CachedPlayer {
                            actor_id,
                            world_key: info.world.clone(),
                        },
                    );
                    if rt.store.config.player_sessions
                        && let Some(wid) = rt.tracked_world_id(&info.world)
                    {
                        rt.store.record(
                            wid,
                            ts,
                            actor_id,
                            info.x.floor() as i32,
                            info.y.floor() as i32,
                            info.z.floor() as i32,
                            ActionKind::SessionLogin,
                            0,
                            0,
                            0,
                            String::new(),
                        );
                    }
                }
            }
            Event::PlayerQuit(ev) if handler == rt.handlers.log_quit => {
                rt.last_lookup.remove(&ev.player);
                let inspector_removed = rt.inspectors.remove(&ev.player);
                let container_removed = rt.open_containers.remove(&ev.player).is_some();
                if inspector_removed {
                    rt.sync_event_listeners();
                } else if container_removed {
                    rt.sync_inv_listener();
                }
                let info_opt = server::get_player_info(&ev.player);
                if let Some(cp) = rt.players.remove(&ev.player)
                    && rt.store.config.player_sessions
                {
                    let (wkey, x, y, z) = match info_opt {
                        Some(info) => (
                            info.world,
                            info.x.floor() as i32,
                            info.y.floor() as i32,
                            info.z.floor() as i32,
                        ),
                        None => (cp.world_key, 0, 0, 0),
                    };
                    if let Some(wid) = rt.tracked_world_id(&wkey) {
                        rt.store.record(
                            wid,
                            ts,
                            cp.actor_id,
                            x,
                            y,
                            z,
                            ActionKind::SessionLogout,
                            0,
                            0,
                            0,
                            String::new(),
                        );
                    }
                }
            }
            Event::DimensionChange(ev) if handler == rt.handlers.log_dim_change => {
                if let Some(cp) = rt.players.get_mut(&ev.player) {
                    cp.world_key = ev.to.clone();
                }
                if rt.open_containers.remove(&ev.player).is_some() {
                    rt.sync_inv_listener();
                }
            }
            Event::BlockBreak(ev) if handler == rt.handlers.log_break && !ev.cancelled => {
                if rt.store.config.block_break
                    && let Some(cp) = rt.ensure_player(&ev.player)
                    && let Some(wid) = rt.tracked_world_id(&cp.world_key)
                {
                    let old_sym = rt.store.dict.intern_symbol(&ev.state);
                    rt.store.record(
                        wid,
                        ts,
                        cp.actor_id,
                        ev.pos.x,
                        ev.pos.y,
                        ev.pos.z,
                        ActionKind::BlockBreak,
                        old_sym,
                        AIR_SYMBOL_ID,
                        0,
                        String::new(),
                    );
                }
            }
            Event::BlockPlace(ev) if handler == rt.handlers.log_place && !ev.cancelled => {
                if rt.store.config.block_place
                    && let Some(cp) = rt.ensure_player(&ev.player)
                    && let Some(wid) = rt.tracked_world_id(&cp.world_key)
                {
                    // `BlockPlace` fires BEFORE the write, so `get_block` returns the exact replaced state!
                    let prev_state = world::get_block(&cp.world_key, ev.pos);
                    let old_sym = rt.store.dict.intern_symbol(&prev_state);
                    let new_sym = rt.store.dict.intern_symbol(&ev.state);
                    rt.store.record(
                        wid,
                        ts,
                        cp.actor_id,
                        ev.pos.x,
                        ev.pos.y,
                        ev.pos.z,
                        ActionKind::BlockPlace,
                        old_sym,
                        new_sym,
                        0,
                        String::new(),
                    );
                }
            }
            Event::Explode(ev) if handler == rt.handlers.log_explode && !ev.cancelled => {
                if rt.store.config.explosions && !ev.blocks.is_empty() {
                    let (wkey, actor_id) = match ev.source.and_then(entity::get_entity_info) {
                        Some(info) => {
                            let aid = if info.kind == "minecraft:player" {
                                rt.ensure_player(&info.uuid)
                                    .map(|p| p.actor_id)
                                    .unwrap_or_else(|| rt.store.dict.intern_cause("#explosion"))
                            } else {
                                let short = info
                                    .kind
                                    .strip_prefix("minecraft:")
                                    .unwrap_or(&info.kind);
                                rt.store.dict.intern_cause(&format!("#{short}"))
                            };
                            (info.world, aid)
                        }
                        None => (
                            "minecraft:overworld".to_string(),
                            rt.store.dict.intern_cause("#explosion"),
                        ),
                    };
                    if let Some(wid) = rt.tracked_world_id(&wkey) {
                        // Single batched WIT call reads every destroyed block's exact pre-explosion state!
                        let states = world::get_blocks(&wkey, &ev.blocks);
                        for (pos, state) in ev.blocks.iter().zip(states.iter()) {
                            if state.is_empty() || state == "minecraft:air" {
                                continue;
                            }
                            let old_sym = rt.store.dict.intern_symbol(state);
                            rt.store.record(
                                wid,
                                ts,
                                actor_id,
                                pos.x,
                                pos.y,
                                pos.z,
                                ActionKind::BlockExplode,
                                old_sym,
                                AIR_SYMBOL_ID,
                                0,
                                String::new(),
                            );
                        }
                    }
                }
            }
            Event::LeavesDecay(ev) if handler == rt.handlers.log_leaves => {
                if rt.store.config.leaf_decay
                    && let Some(wid) = rt.tracked_world_id("minecraft:overworld")
                {
                    let aid = rt.store.dict.intern_cause("#decay");
                    let old_sym = rt.store.dict.intern_symbol(&ev.state);
                    rt.store.record(
                        wid,
                        ts,
                        aid,
                        ev.pos.x,
                        ev.pos.y,
                        ev.pos.z,
                        ActionKind::BlockDecay,
                        old_sym,
                        AIR_SYMBOL_ID,
                        0,
                        String::new(),
                    );
                }
            }
            Event::PortalCreate(ev) if handler == rt.handlers.log_portal && !ev.cancelled => {
                if rt.store.config.portals
                    && let Some(wid) = rt.tracked_world_id("minecraft:overworld")
                {
                    let aid = rt.store.dict.intern_cause("#portal");
                    let sym = rt.store.dict.intern_symbol("minecraft:nether_portal");
                    rt.store.record(
                        wid,
                        ts,
                        aid,
                        ev.pos.x,
                        ev.pos.y,
                        ev.pos.z,
                        ActionKind::PortalCreate,
                        AIR_SYMBOL_ID,
                        sym,
                        0,
                        String::new(),
                    );
                }
            }
            Event::PlayerInteract(ev) if handler == rt.handlers.log_interact && !ev.cancelled => {
                if rt.store.config.player_interactions
                    && ev.action == InteractAction::RightClickBlock
                    && let Some(pos) = ev.pos
                    && let Some(cp) = rt.ensure_player(&ev.player)
                    && let Some(wid) = rt.tracked_world_id(&cp.world_key)
                {
                    let state = world::get_block(&cp.world_key, pos);
                    if is_interactive_block(&state) {
                        let sym = rt.store.dict.intern_symbol(&state);
                        rt.store.record(
                            wid,
                            ts,
                            cp.actor_id,
                            pos.x,
                            pos.y,
                            pos.z,
                            ActionKind::BlockInteract,
                            sym,
                            0,
                            0,
                            String::new(),
                        );
                    }
                }
            }
            Event::ContainerOpen(ev) if handler == rt.handlers.log_container_open => {
                if rt.store.config.item_transactions
                    && let Some(wid) = rt.tracked_world_id(&ev.dimension)
                {
                    let container_sym = rt.store.dict.intern_symbol(&ev.container);
                    let (baseline_counts, cursor_item) = snapshot_player_item_counts(&ev.opener);
                    rt.open_containers.insert(
                        ev.opener.clone(),
                        OpenContainer {
                            world_id: wid,
                            pos: ev.pos,
                            container_sym,
                            baseline_counts,
                            cursor_item,
                            ground_delta: HashMap::new(),
                        },
                    );
                    rt.sync_inv_listener();
                }
            }
            Event::InventoryChanged(ev) if handler == rt.handlers.log_inv_changed => {
                if rt.store.config.item_transactions
                    && rt.open_containers.contains_key(&ev.player)
                    && let Some(cp) = rt.ensure_player(&ev.player)
                {
                    // Compute exact per-item deltas directly from `ev.changes` + 1 cursor lookup,
                    // avoiding a 46-slot `get_contents` full scan (~94 WIT calls/tick).
                    let mut raw_deltas: HashMap<String, i64> = HashMap::new();
                    for chg in &ev.changes {
                        if !chg.before.is_empty() {
                            let id = inventory::item_id(&chg.before);
                            let c = i64::from(inventory::item_count(&chg.before));
                            if !id.is_empty() && c > 0 {
                                *raw_deltas.entry(id).or_insert(0) -= c;
                            }
                        }
                        if !chg.after.is_empty() {
                            let id = inventory::item_id(&chg.after);
                            let c = i64::from(inventory::item_count(&chg.after));
                            if !id.is_empty() && c > 0 {
                                *raw_deltas.entry(id).or_insert(0) += c;
                            }
                        }
                    }
                    let new_cursor = read_cursor_item(&ev.player);
                    if let Some(oc) = rt.open_containers.get_mut(&ev.player) {
                        if oc.cursor_item != new_cursor {
                            if let Some((old_id, old_c)) = oc.cursor_item.take() {
                                *raw_deltas.entry(old_id).or_insert(0) -= old_c;
                            }
                            if let Some((ref new_id, new_c)) = new_cursor {
                                *raw_deltas.entry(new_id.clone()).or_insert(0) += new_c;
                            }
                            oc.cursor_item = new_cursor;
                        }
                        let mut deltas: Vec<(String, i64)> = Vec::new();
                        for (k, delta) in raw_deltas {
                            if delta != 0 {
                                let entry = oc.baseline_counts.entry(k.clone()).or_insert(0);
                                *entry += delta;
                                if *entry <= 0 {
                                    oc.baseline_counts.remove(&k);
                                }
                            }
                            let ground = oc.ground_delta.remove(&k).unwrap_or(0);
                            let net = delta - ground;
                            if net != 0 {
                                deltas.push((k, net));
                            }
                        }
                        let wid = oc.world_id;
                        let pos = oc.pos;
                        let csym = oc.container_sym;
                        for (item_id, net) in deltas {
                            let isym = rt.store.dict.intern_symbol(&item_id);
                            // Player gained items -> removed from container; player lost -> added to container.
                            let (kind, amt) = if net > 0 {
                                (ActionKind::ContainerRemove, net as u32)
                            } else {
                                (ActionKind::ContainerAdd, (-net) as u32)
                            };
                            rt.store.record(
                                wid,
                                ts,
                                cp.actor_id,
                                pos.x,
                                pos.y,
                                pos.z,
                                kind,
                                csym,
                                isym,
                                amt,
                                String::new(),
                            );
                        }
                    }
                }
            }
            Event::MenuClose(ev) if handler == rt.handlers.log_menu_close => {
                // Flush one final diff on close (e.g. if cursor returned to inventory on close).
                if let Some(mut oc) = rt.open_containers.remove(&ev.player) {
                    rt.sync_inv_listener();
                    if rt.store.config.item_transactions
                        && let Some(cp) = rt.ensure_player(&ev.player)
                    {
                        let (current_counts, _) = snapshot_player_item_counts(&ev.player);
                        let mut keys: HashSet<String> = oc.baseline_counts.keys().cloned().collect();
                        keys.extend(current_counts.keys().cloned());
                        for k in keys {
                            let before = oc.baseline_counts.get(&k).copied().unwrap_or(0);
                            let after = current_counts.get(&k).copied().unwrap_or(0);
                            let ground = oc.ground_delta.remove(&k).unwrap_or(0);
                            let net = (after - before) - ground;
                            if net != 0 {
                                let isym = rt.store.dict.intern_symbol(&k);
                                let (kind, amt) = if net > 0 {
                                    (ActionKind::ContainerRemove, net as u32)
                                } else {
                                    (ActionKind::ContainerAdd, (-net) as u32)
                                };
                                rt.store.record(
                                    oc.world_id,
                                    ts,
                                    cp.actor_id,
                                    oc.pos.x,
                                    oc.pos.y,
                                    oc.pos.z,
                                    kind,
                                    oc.container_sym,
                                    isym,
                                    amt,
                                    String::new(),
                                );
                            }
                        }
                    }
                }
            }
            Event::DropItem(ev) if handler == rt.handlers.log_drop && !ev.cancelled => {
                // Gate on cached world tracking / open container BEFORE any WIT item/info calls.
                let has_open = rt.open_containers.contains_key(&ev.player);
                let tracked_drop = if rt.store.config.item_drops {
                    rt.ensure_player(&ev.player).and_then(|cp| {
                        rt.tracked_world_id(&cp.world_key)
                            .map(|wid| (cp.actor_id, wid))
                    })
                } else {
                    None
                };
                if (has_open || tracked_drop.is_some())
                    && let Some(stack) = inventory::held_item(&ev.player)
                    && !stack.is_empty()
                {
                    let item = inventory::item_id(&stack);
                    if !item.is_empty() {
                        if let Some(oc) = rt.open_containers.get_mut(&ev.player) {
                            *oc.ground_delta.entry(item.clone()).or_insert(0) -= 1;
                        }
                        if let Some((actor_id, wid)) = tracked_drop
                            && let Some(loc) = player::position(&ev.player)
                        {
                            let isym = rt.store.dict.intern_symbol(&item);
                            rt.store.record(
                                wid,
                                ts,
                                actor_id,
                                loc.pos.x.floor() as i32,
                                loc.pos.y.floor() as i32,
                                loc.pos.z.floor() as i32,
                                ActionKind::ItemDrop,
                                isym,
                                0,
                                1,
                                String::new(),
                            );
                        }
                    }
                }
            }
            Event::PickupItem(ev) if handler == rt.handlers.log_pickup && !ev.cancelled => {
                // Gate on cached world tracking / open container BEFORE any WIT item/info calls.
                let has_open = rt.open_containers.contains_key(&ev.player);
                let tracked_pickup = if rt.store.config.item_pickups {
                    rt.ensure_player(&ev.player).and_then(|cp| {
                        rt.tracked_world_id(&cp.world_key)
                            .map(|wid| (cp.actor_id, wid))
                    })
                } else {
                    None
                };
                if has_open || tracked_pickup.is_some() {
                    let item = inventory::item_id(&ev.stack);
                    let amt = inventory::item_count(&ev.stack).max(0) as u32;
                    if !item.is_empty() && amt > 0 {
                        if let Some(oc) = rt.open_containers.get_mut(&ev.player) {
                            *oc.ground_delta.entry(item.clone()).or_insert(0) += i64::from(amt);
                        }
                        if let Some((actor_id, wid)) = tracked_pickup
                            && let Some(loc) = player::position(&ev.player)
                        {
                            let isym = rt.store.dict.intern_symbol(&item);
                            rt.store.record(
                                wid,
                                ts,
                                actor_id,
                                loc.pos.x.floor() as i32,
                                loc.pos.y.floor() as i32,
                                loc.pos.z.floor() as i32,
                                ActionKind::ItemPickup,
                                isym,
                                0,
                                amt,
                                String::new(),
                            );
                        }
                    }
                }
            }
            Event::EntityDeath(ev) if handler == rt.handlers.log_entity_death => {
                if rt.store.config.entity_kills {
                    let world_key = entity::get_entity_info(ev.victim)
                        .map(|i| i.world)
                        .or_else(|| {
                            ev.killer
                                .as_deref()
                                .and_then(|k| rt.ensure_player(k).map(|p| p.world_key))
                        })
                        .unwrap_or_else(|| "minecraft:overworld".to_string());
                    if let Some(wid) = rt.tracked_world_id(&world_key) {
                        let actor_id = match ev.killer.as_deref() {
                            Some(k) => rt
                                .ensure_player(k)
                                .map(|p| p.actor_id)
                                .unwrap_or_else(|| rt.store.dict.intern_cause("#entity")),
                            None => {
                                let short = ev.cause.strip_prefix("minecraft:").unwrap_or(&ev.cause);
                                rt.store.dict.intern_cause(&format!("#{short}"))
                            }
                        };
                        let ent_sym = rt.store.dict.intern_symbol(&ev.entity_type);
                        let cause_sym = rt.store.dict.intern_symbol(&ev.cause);
                        rt.store.record(
                            wid,
                            ts,
                            actor_id,
                            ev.pos.x.floor() as i32,
                            ev.pos.y.floor() as i32,
                            ev.pos.z.floor() as i32,
                            ActionKind::EntityKill,
                            ent_sym,
                            cause_sym,
                            0,
                            String::new(),
                        );
                    }
                }
            }
            Event::PlayerDeath(ev) if handler == rt.handlers.log_player_death => {
                if rt.store.config.entity_kills
                    && let Some(victim_cp) = rt.ensure_player(&ev.player)
                    && let Some(wid) = rt.tracked_world_id(&victim_cp.world_key)
                {
                    let actor_id = match ev.killer.as_deref() {
                        Some(k) => rt
                            .ensure_player(k)
                            .map(|p| p.actor_id)
                            .unwrap_or_else(|| rt.store.dict.intern_cause("#player")),
                        None => {
                            let short = ev.cause.strip_prefix("minecraft:").unwrap_or(&ev.cause);
                            rt.store.dict.intern_cause(&format!("#{short}"))
                        }
                    };
                    let player_sym = rt.store.dict.intern_symbol("minecraft:player");
                    let cause_sym = rt.store.dict.intern_symbol(&ev.cause);
                    rt.store.record(
                        wid,
                        ts,
                        actor_id,
                        ev.pos.x.floor() as i32,
                        ev.pos.y.floor() as i32,
                        ev.pos.z.floor() as i32,
                        ActionKind::EntityKill,
                        player_sym,
                        cause_sym,
                        0,
                        String::new(),
                    );
                }
            }
            Event::AsyncChat(ev) if handler == rt.handlers.log_chat && !ev.cancelled => {
                if rt.store.config.player_messages
                    && let Some(cp) = rt.ensure_player(&ev.player)
                    && let Some(wid) = rt.tracked_world_id(&cp.world_key)
                    && let Some(loc) = player::position(&ev.player)
                {
                    rt.store.record(
                        wid,
                        ts,
                        cp.actor_id,
                        loc.pos.x.floor() as i32,
                        loc.pos.y.floor() as i32,
                        loc.pos.z.floor() as i32,
                        ActionKind::PlayerChat,
                        0,
                        0,
                        0,
                        ev.message.clone(),
                    );
                }
            }
            Event::PlayerCommandPreprocess(ev) if handler == rt.handlers.log_cmd && !ev.cancelled => {
                if rt.store.config.player_commands
                    && let Some(pid) = ev.player.as_deref()
                    && let Some(cp) = rt.ensure_player(pid)
                    && let Some(wid) = rt.tracked_world_id(&cp.world_key)
                    && let Some(loc) = player::position(pid)
                {
                    let full = if ev.args.is_empty() {
                        format!("/{}", ev.name)
                    } else {
                        format!("/{} {}", ev.name, ev.args.join(" "))
                    };
                    rt.store.record(
                        wid,
                        ts,
                        cp.actor_id,
                        loc.pos.x.floor() as i32,
                        loc.pos.y.floor() as i32,
                        loc.pos.z.floor() as i32,
                        ActionKind::PlayerCommand,
                        0,
                        0,
                        0,
                        full,
                    );
                }
            }
            _ => {}
        }

        event
    }

    fn on_command(sender: CommandSender, label: String, args: Vec<String>) -> bool {
        let norm = label.to_ascii_lowercase();
        if !COMMANDS.contains(&norm.as_str()) {
            return false;
        }
        handle_command(sender, args);
        true
    }

    fn on_tab_complete(sender: CommandSender, label: String, args: Vec<String>) -> Vec<String> {
        let norm = label.to_ascii_lowercase();
        if !COMMANDS.contains(&norm.as_str()) {
            return Vec::new();
        }
        if args.len() <= 1 {
            let prefix = args.first().cloned().unwrap_or_default();
            // Resolve each distinct permission node once per keystroke
            // (canonical names and aliases share a node), then let the
            // tested core table filter by prefix + permission.
            let allowed: std::collections::HashMap<&str, bool> = [
                "coreprotect.inspect",
                "coreprotect.rollback",
                "coreprotect.restore",
                "coreprotect.purge",
                "coreprotect.status",
                "coreprotect.reload",
                "coreprotect.teleport",
                "coreprotect.help",
            ]
            .iter()
            .map(|&node| (node, has_perm(&sender, node)))
            .chain(std::iter::once((
                "coreprotect.lookup",
                allowed_lookup_mask(&sender) != 0,
            )))
            .collect();
            return blocklog_core::complete::root_suggestions(&prefix, |node| {
                if node == "coreprotect.undo" {
                    allowed.get("coreprotect.rollback").copied().unwrap_or(false)
                        || allowed.get("coreprotect.restore").copied().unwrap_or(false)
                } else {
                    allowed.get(node).copied().unwrap_or(false)
                }
            });
        }
        let sub = args[0].to_ascii_lowercase();
        let cur_raw = args.last().cloned().unwrap_or_default();
        let cur = cur_raw.to_ascii_lowercase();

        // Gate every deeper completion by the subcommand's own permission,
        // aliases included. (Previously lookup/rollback/purge parameters
        // were suggested to senders lacking the subcommand permission.)
        let Some(perm) = blocklog_core::complete::subcommand_permission(&sub) else {
            return Vec::new();
        };
        let sub_allowed = if perm == "coreprotect.undo" {
            has_perm(&sender, "coreprotect.rollback") || has_perm(&sender, "coreprotect.restore")
        } else if perm == "coreprotect.lookup" {
            allowed_lookup_mask(&sender) != 0
        } else {
            has_perm(&sender, perm)
        };
        if !sub_allowed {
            return Vec::new();
        }
        if sub == "near" {
            if args.len() == 2 {
                return ["5", "10", "25", "50"]
                    .into_iter()
                    .filter(|r| r.starts_with(&cur))
                    .map(|r| r.to_string())
                    .collect();
            }
            return Vec::new();
        }

        let guard = RUNTIME.lock();
        let Some(rt) = guard.as_ref() else {
            // Static keys need no store access; offer them even while the
            // runtime is not (yet) available.
            return blocklog_core::complete::param_key_suggestions(&sub, &cur);
        };

        if matches!(sub.as_str(), "teleport" | "tp") {
            if args.len() == 2 && has_perm(&sender, "coreprotect.teleport") {
                return rt
                    .store
                    .dict
                    .worlds()
                    .iter()
                    .map(|w| w.name.clone())
                    .filter(|n| n.to_ascii_lowercase().starts_with(&cur))
                    .take(25)
                    .collect();
            }
            return Vec::new();
        }

        if matches!(
            sub.as_str(),
            "lookup" | "l" | "rollback" | "rb" | "restore" | "rs" | "purge"
        ) {
            // Context-specific value completions for `key:prefix`.
            if let Some((key, val)) = cur_raw.split_once(':') {
                let key_lc = key.to_ascii_lowercase();
                let val_lc = val.to_ascii_lowercase();
                // Support comma-separated lists like `a:+block,-con...` or `u:Alice,Bo...`.
                let (list_prefix, last_part) = match val.rsplit_once(',') {
                    Some((head, tail)) => (format!("{key}:{head},"), tail.to_ascii_lowercase()),
                    None => (format!("{key}:"), val_lc),
                };

                match key_lc.as_str() {
                    "a" | "action" | "actions" => {
                        const ACTIONS: &[&str] = &[
                            "block",
                            "+block",
                            "-block",
                            "container",
                            "+container",
                            "-container",
                            "item",
                            "+item",
                            "-item",
                            "click",
                            "chat",
                            "command",
                            "session",
                            "+session",
                            "-session",
                            "kill",
                            "explosion",
                            "decay",
                            "sign",
                            "portal",
                        ];
                        let allowed_mask = if matches!(sub.as_str(), "lookup" | "l") {
                            allowed_lookup_mask(&sender)
                        } else {
                            ActionKind::ALL_MASK
                        };
                        return ACTIONS
                            .iter()
                            .filter(|a| {
                                a.starts_with(&last_part)
                                    && parse_action_mask(a)
                                        .is_ok_and(|m| (m & !allowed_mask) == 0)
                            })
                            .map(|a| format!("{list_prefix}{a}"))
                            .take(25)
                            .collect();
                    }
                    "t" | "time" => {
                        const DURATIONS: &[&str] = &["10m", "30m", "1h", "6h", "12h", "1d", "7d", "30d"];
                        return DURATIONS
                            .iter()
                            .filter(|d| d.starts_with(&last_part))
                            .map(|d| format!("{list_prefix}{d}"))
                            .collect();
                    }
                    "w" | "world" => {
                        return rt
                            .store
                            .dict
                            .worlds()
                            .iter()
                            .map(|w| w.name.as_str())
                            .filter(|n| n.to_ascii_lowercase().starts_with(&last_part))
                            .map(|n| format!("{list_prefix}{n}"))
                            .take(25)
                            .collect();
                    }
                    "r" | "radius" => {
                        let mut out: Vec<String> = ["#global", "#world", "5", "10", "25", "50"]
                            .into_iter()
                            .filter(|r| r.starts_with(&last_part))
                            .map(|r| format!("{list_prefix}{r}"))
                            .collect();
                        for w in rt.store.dict.worlds() {
                            if out.len() >= 25 {
                                break;
                            }
                            if w.name.to_ascii_lowercase().starts_with(&last_part) {
                                out.push(format!("{list_prefix}{}", w.name));
                            }
                        }
                        return out;
                    }
                    "u" | "user" | "users" => {
                        let mut seen: HashSet<String> = HashSet::new();
                        let mut out: Vec<String> = Vec::new();
                        for p in server::online_players() {
                            if out.len() >= 25 {
                                break;
                            }
                            if p.name.to_ascii_lowercase().starts_with(&last_part)
                                && seen.insert(p.name.to_ascii_lowercase())
                            {
                                out.push(format!("{list_prefix}{}", p.name));
                            }
                        }
                        for cause in ["#tnt", "#creeper", "#explosion", "#decay", "#portal"] {
                            if out.len() >= 25 {
                                break;
                            }
                            if cause.starts_with(&last_part) && seen.insert(cause.to_string()) {
                                out.push(format!("{list_prefix}{cause}"));
                            }
                        }
                        for a in rt.store.dict.actors() {
                            if out.len() >= 25 {
                                break;
                            }
                            let name_lc = a.name.to_ascii_lowercase();
                            if name_lc.starts_with(&last_part) && seen.insert(name_lc) {
                                out.push(format!("{list_prefix}{}", a.name));
                            }
                        }
                        return out;
                    }
                    "i" | "include" | "b" | "block" | "blocks" | "e" | "exclude" => {
                        let mut seen: HashSet<String> = HashSet::new();
                        let mut out: Vec<String> = Vec::new();
                        for sym in rt.store.dict.symbols() {
                            if out.len() >= 25 {
                                break;
                            }
                            let short = blocklog_core::dict::GlobalDict::short_symbol(sym);
                            let short_lc = short.to_ascii_lowercase();
                            if short_lc.starts_with(&last_part) && seen.insert(short_lc) {
                                out.push(format!("{list_prefix}{short}"));
                            }
                        }
                        if matches!(key_lc.as_str(), "e" | "exclude") {
                            for p in server::online_players() {
                                if out.len() >= 25 {
                                    break;
                                }
                                let n_lc = p.name.to_ascii_lowercase();
                                if n_lc.starts_with(&last_part) && seen.insert(n_lc) {
                                    out.push(format!("{list_prefix}{}", p.name));
                                }
                            }
                        }
                        return out;
                    }
                    _ => {}
                }
            }

            let mut out: Vec<String> = Vec::new();
            // Suggest page numbers when flipping pages on `/co l <page>`.
            if matches!(sub.as_str(), "lookup" | "l") && args.len() == 2 {
                let owner_key = sender_owner(&sender).key().to_string();
                if let Some(cached) = rt.last_lookup.get(&owner_key) {
                    let per_page = rt.store.config.page_size.max(1);
                    let total_pages = cached.events.len().div_ceil(per_page);
                    for p in 1..=total_pages.min(10) {
                        let ps = p.to_string();
                        if ps.starts_with(&cur) {
                            out.push(ps);
                        }
                    }
                }
            }

            out.extend(blocklog_core::complete::param_key_suggestions(&sub, &cur));
            return out;
        }
        Vec::new()
    }

    fn on_task(task: u32) {
        let mut guard = RUNTIME.lock();
        let Some(rt) = guard.as_mut() else {
            return;
        };
        if rt.housekeeping_task == Some(task) {
            rt.tick_housekeeping();
        } else if rt.stepper_task == Some(task) {
            rt.tick_stepper();
        }
    }
}

bindings::export!(BlockLogPlugin with_types_in bindings);
