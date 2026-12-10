//! BlockLog YAML configuration (`plugins/blocklog/config.yml`).

use serde::{Deserialize, Serialize};

/// Permanent worlds that are always tracked even if a prefix rule would match.
const DEFAULT_INCLUDED_WORLDS: &[&str] = &[
    "minecraft:overworld",
    "minecraft:the_nether",
    "minecraft:the_end",
    "world",
    "world_nether",
    "world_the_end",
    "lobby",
    "uhcmundo_lobby",
];

/// Prefixes of ephemeral match/arena worlds skipped by default so temporary
/// UHC/meetup/bingo/towers matches never bloat long-term history.
const DEFAULT_EXCLUDED_PREFIXES: &[&str] = &[
    "uhc",
    "arena",
    "meetup",
    "bingo",
    "towers",
    "duel",
    "tmp_",
    "temp_",
];

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, rename_all = "kebab-case")]
pub struct BlockLogConfig {
    /// Verbose feedback during rollbacks and restores.
    pub verbose: bool,
    /// Default lookup/rollback radius when `r:` is omitted (0 = disabled).
    pub default_radius: i32,
    /// Hard cap on radius queries (0 = unlimited).
    pub max_radius: i32,
    /// Default time window in seconds when `t:` is omitted on `/co lookup` (3 days).
    pub default_lookup_time_secs: i64,
    /// Number of rows per page in `/co lookup` and `/co inspect`.
    pub page_size: usize,

    // --- Event logging toggles ---
    pub block_place: bool,
    pub block_break: bool,
    pub explosions: bool,
    pub leaf_decay: bool,
    pub portals: bool,
    pub entity_kills: bool,
    pub sign_text: bool,
    pub item_transactions: bool,
    pub item_drops: bool,
    pub item_pickups: bool,
    pub player_interactions: bool,
    pub player_messages: bool,
    pub player_commands: bool,
    pub player_sessions: bool,
    pub username_changes: bool,
    pub rollback_items: bool,
    pub rollback_entities: bool,

    // --- World filtering (ephemeral UHC/arena skipping) ---
    /// Skip ephemeral match worlds matching `excluded-world-prefixes` unless
    /// explicitly listed in `included-worlds`.
    pub skip_ephemeral_worlds: bool,
    /// Explicit world IDs or Bukkit names that are always logged.
    pub included_worlds: Vec<String>,
    /// Explicit world IDs or Bukkit names that are never logged.
    pub excluded_worlds: Vec<String>,
    /// Case-insensitive prefixes (matched against both the Bukkit world name and
    /// the path segment of the dimension key) skipped when `skip-ephemeral-worlds: true`.
    pub excluded_world_prefixes: Vec<String>,

    // --- Columnar segment engine tuning ---
    /// Events per immutable compressed segment before automatic compaction.
    pub segment_target_events: usize,
    /// Seconds between off-tick WAL appends for hot uncompacted events.
    pub wal_flush_seconds: u64,
    /// DEFLATE compression level (1..=9; 6 gives ~3-6 B/event with fast sealing).
    pub compression_level: u32,
    /// Max direct `world.set_blocks` writes per tick during rollback/restore.
    pub blocks_per_tick: usize,
    /// Max compressed segments decoded per tick during multi-segment scans.
    pub segments_per_tick: usize,
    /// Max rollback/restore blocks allowed in one operation (safety guard).
    pub max_rollback_blocks: usize,
    /// Max matching events retained in memory for a single `/co lookup` query.
    pub max_lookup_results: usize,
}

impl Default for BlockLogConfig {
    fn default() -> Self {
        Self {
            verbose: true,
            default_radius: 10,
            max_radius: 100,
            default_lookup_time_secs: 3 * 24 * 3600,
            page_size: 7,
            block_place: true,
            block_break: true,
            explosions: true,
            leaf_decay: false,
            portals: true,
            entity_kills: true,
            sign_text: true,
            item_transactions: true,
            item_drops: true,
            item_pickups: true,
            player_interactions: true,
            player_messages: true,
            player_commands: true,
            player_sessions: true,
            username_changes: true,
            rollback_items: true,
            rollback_entities: true,
            skip_ephemeral_worlds: true,
            included_worlds: DEFAULT_INCLUDED_WORLDS.iter().map(|s| (*s).to_string()).collect(),
            excluded_worlds: Vec::new(),
            excluded_world_prefixes: DEFAULT_EXCLUDED_PREFIXES
                .iter()
                .map(|s| (*s).to_string())
                .collect(),
            segment_target_events: 65_536,
            wal_flush_seconds: 2,
            compression_level: 6,
            blocks_per_tick: 512,
            segments_per_tick: 2,
            max_rollback_blocks: 250_000,
            max_lookup_results: 10_000,
        }
    }
}

impl BlockLogConfig {
    pub fn parse_yaml(text: &str) -> Self {
        if text.trim().is_empty() {
            return Self::default();
        }
        let mut cfg: Self = serde_yaml::from_str(text).unwrap_or_default();
        cfg.clamp();
        cfg
    }

    pub fn clamp(&mut self) {
        self.page_size = self.page_size.clamp(1, 25);
        self.segment_target_events = self.segment_target_events.clamp(256, 262_144);
        self.wal_flush_seconds = self.wal_flush_seconds.clamp(1, 60);
        self.compression_level = self.compression_level.clamp(1, 9);
        self.blocks_per_tick = self.blocks_per_tick.clamp(64, 3_500);
        self.segments_per_tick = self.segments_per_tick.clamp(1, 16);
        self.max_rollback_blocks = self.max_rollback_blocks.clamp(1_000, 2_000_000);
        self.max_lookup_results = self.max_lookup_results.clamp(100, 100_000);
        if self.default_radius < 0 {
            self.default_radius = 0;
        }
        if self.max_radius < 0 {
            self.max_radius = 0;
        }
    }

    /// Returns whether events in the given world should be logged.
    ///
    /// Precedence:
    /// 1. `excluded-worlds` (always skipped)
    /// 2. `included-worlds` (always tracked)
    /// 3. If `skip-ephemeral-worlds` is true, skip if `world_name` or the path
    ///    portion of `world_id` starts with any prefix in `excluded-world-prefixes`.
    pub fn is_world_tracked(&self, world_id: &str, world_name: &str) -> bool {
        let id_lc = world_id.to_ascii_lowercase();
        let name_lc = world_name.to_ascii_lowercase();
        let path_lc = id_lc.split_once(':').map(|(_, p)| p).unwrap_or(&id_lc);

        if self
            .excluded_worlds
            .iter()
            .any(|w| w.eq_ignore_ascii_case(&id_lc) || w.eq_ignore_ascii_case(&name_lc))
        {
            return false;
        }
        if self
            .included_worlds
            .iter()
            .any(|w| w.eq_ignore_ascii_case(&id_lc) || w.eq_ignore_ascii_case(&name_lc))
        {
            return true;
        }
        if !self.skip_ephemeral_worlds {
            return true;
        }
        for pfx in &self.excluded_world_prefixes {
            let p = pfx.to_ascii_lowercase();
            if !p.is_empty() && (name_lc.starts_with(&p) || path_lc.starts_with(&p)) {
                return false;
            }
        }
        true
    }

    pub fn default_yaml_template() -> String {
        r#"# BlockLog (WASM Columnar Engine — BCP1)
# Columnar deflate-compressed segments + adaptive chunk/actor Bloom indexes.

verbose: true
default-radius: 10
max-radius: 100
default-lookup-time-secs: 259200
page-size: 7

# Event toggles
block-place: true
block-break: true
explosions: true
leaf-decay: false
portals: true
entity-kills: true
sign-text: true
item-transactions: true
item-drops: true
item-pickups: true
player-interactions: true
player-messages: true
player-commands: true
player-sessions: true
username-changes: true
rollback-items: true
rollback-entities: true

# Ephemeral world filtering (skip temporary UHC/arena worlds by default)
skip-ephemeral-worlds: true
included-worlds:
  - minecraft:overworld
  - minecraft:the_nether
  - minecraft:the_end
  - world
  - world_nether
  - world_the_end
  - lobby
  - uhcmundo_lobby
excluded-worlds: []
excluded-world-prefixes:
  - uhc
  - arena
  - meetup
  - bingo
  - towers
  - duel
  - tmp_
  - temp_

# Columnar segment engine tuning
segment-target-events: 65536
wal-flush-seconds: 2
compression-level: 6
blocks-per-tick: 512
segments-per-tick: 2
max-rollback-blocks: 250000
max-lookup-results: 10000
"#
        .to_string()
    }
}
