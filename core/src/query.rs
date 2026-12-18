//! Command parameter parser (`u:`, `t:`, `r:`, `a:`, `i:`, `e:`, `w:`, `#flags`),
//! duration parser (`1w2d3h4m5s`, `1.5h`, `2h-1h`), and Bloom/exact query matching.

use std::collections::HashSet;

use crate::bloom::{block_to_chunk, chunk_key};
use crate::config::BlockLogConfig;
use crate::dict::GlobalDict;
use crate::model::{ActionKind, RawEvent};
use crate::segment::SegmentMeta;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpatialFilter {
    /// No spatial restriction (`#global` or console without `r:`).
    Global,
    /// Match a single exact block position (`/co inspect`).
    ExactBlock { world_id: u16, x: i32, y: i32, z: i32 },
    /// Match all events within a world (e.g. `w:world_nether` or `r:#world`).
    WorldOnly { world_id: u16 },
    /// Cube radius around `(cx, cy, cz)` in `world_id`.
    CubeRadius {
        world_id: u16,
        cx: i32,
        cy: i32,
        cz: i32,
        radius: i32,
    },
}

#[derive(Debug, Clone)]
pub struct LookupQuery {
    pub spatial: SpatialFilter,
    /// Inclusive lower bound (Unix seconds). `None` = no lower bound.
    pub time_from: Option<i64>,
    /// Inclusive upper bound (Unix seconds). `None` = up to now.
    pub time_to: Option<i64>,
    /// Bitmask of allowed [`ActionKind`]s.
    pub action_mask: u32,
    /// True if the caller explicitly passed `a:`/`action:` in the command arguments.
    pub explicit_action_filter: bool,
    /// Raw user include strings (`u:`). Empty = all actors.
    pub include_users_raw: Vec<String>,
    /// Resolved actor IDs for `include_users_raw` (empty if `include_users_raw` is empty).
    pub include_actors: HashSet<u32>,
    /// Raw exclude strings (`e:`) — can match users OR block/item/entity names.
    pub exclude_raw: Vec<String>,
    pub exclude_actors: HashSet<u32>,
    pub exclude_symbols: HashSet<u32>,
    /// Raw include block/item/entity filters (`i:`). Empty = all symbols.
    pub include_symbols_raw: Vec<String>,
    pub include_symbols: HashSet<u32>,
    /// Requested 1-based page number.
    pub page: usize,
    pub preview: bool,
    pub silent: bool,
    pub verbose: bool,
    pub count_only: bool,
    pub optimize: bool,
    /// Optional cap on how many matching events to collect (newest first).
    pub limit: Option<usize>,
}

impl LookupQuery {
    /// Build a fast single-block inspect query (all time, blocks + containers + clicks + signs).
    pub fn inspect_block(world_id: u16, x: i32, y: i32, z: i32, container_focus: bool) -> Self {
        let mask = if container_focus {
            ActionKind::ContainerAdd.bit()
                | ActionKind::ContainerRemove.bit()
                | ActionKind::BlockBreak.bit()
                | ActionKind::BlockPlace.bit()
                | ActionKind::BlockExplode.bit()
                | ActionKind::BlockInteract.bit()
        } else {
            ActionKind::BlockBreak.bit()
                | ActionKind::BlockPlace.bit()
                | ActionKind::BlockExplode.bit()
                | ActionKind::BlockDecay.bit()
                | ActionKind::BlockInteract.bit()
                | ActionKind::ContainerAdd.bit()
                | ActionKind::ContainerRemove.bit()
                | ActionKind::SignText.bit()
                | ActionKind::PortalCreate.bit()
        };
        Self {
            spatial: SpatialFilter::ExactBlock { world_id, x, y, z },
            time_from: None,
            time_to: None,
            action_mask: mask,
            explicit_action_filter: false,
            include_users_raw: Vec::new(),
            include_actors: HashSet::new(),
            exclude_raw: Vec::new(),
            exclude_actors: HashSet::new(),
            exclude_symbols: HashSet::new(),
            include_symbols_raw: Vec::new(),
            include_symbols: HashSet::new(),
            page: 1,
            preview: false,
            silent: false,
            verbose: false,
            count_only: false,
            optimize: false,
            limit: Some(500),
        }
    }

    /// True if a required user or include filter resolved to zero known dictionary entries.
    pub fn is_unsatisfiable(&self) -> bool {
        (!self.include_users_raw.is_empty() && self.include_actors.is_empty())
            || (!self.include_symbols_raw.is_empty() && self.include_symbols.is_empty())
    }

    pub fn target_world_id(&self) -> Option<u16> {
        match self.spatial {
            SpatialFilter::Global => None,
            SpatialFilter::ExactBlock { world_id, .. }
            | SpatialFilter::WorldOnly { world_id }
            | SpatialFilter::CubeRadius { world_id, .. } => Some(world_id),
        }
    }
}

/// Sender context needed to resolve relative `r:<radius>` and default world.
#[derive(Debug, Clone)]
pub struct QueryOrigin {
    pub world_id: Option<u16>,
    pub x: i32,
    pub y: i32,
    pub z: i32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryMode {
    Lookup,
    Rollback,
    Restore,
    Purge,
}

/// Parse CLI parameters (`u:`, `t:`, `r:`, `a:`, `i:`, `e:`, `w:`, `#flags`).
pub fn parse_query(
    args: &[String],
    origin: Option<&QueryOrigin>,
    dict: &GlobalDict,
    cfg: &BlockLogConfig,
    now_sec: i64,
    mode: QueryMode,
) -> Result<LookupQuery, String> {
    let mut include_users_raw: Vec<String> = Vec::new();
    let mut include_symbols_raw: Vec<String> = Vec::new();
    let mut exclude_raw: Vec<String> = Vec::new();
    let mut action_mask: Option<u32> = None;
    let mut time_from: Option<i64> = None;
    let mut time_to: Option<i64> = None;
    let mut radius_opt: Option<RadiusSpec> = None;
    let mut explicit_world: Option<u16> = None;
    let mut page: usize = 1;
    let mut preview = false;
    let mut silent = false;
    let mut verbose = cfg.verbose;
    let mut count_only = false;
    let mut optimize = false;

    for raw in args {
        let tok = raw.trim();
        if tok.is_empty() {
            continue;
        }
        let lc = tok.to_ascii_lowercase();
        match lc.as_str() {
            "#preview" => {
                preview = true;
                continue;
            }
            "#silent" => {
                silent = true;
                continue;
            }
            "#verbose" => {
                verbose = true;
                continue;
            }
            "#count" => {
                count_only = true;
                continue;
            }
            "#optimize" => {
                optimize = true;
                continue;
            }
            "#global" => {
                radius_opt = Some(RadiusSpec::Global);
                continue;
            }
            _ => {}
        }

        if let Some((k, v)) = tok.split_once(':') {
            let key = k.to_ascii_lowercase();
            let val = v.trim();
            if val.is_empty() {
                return Err(format!("Empty value for parameter '{k}:'."));
            }
            match key.as_str() {
                "u" | "user" | "users" => {
                    for part in val.split(',').filter(|s| !s.is_empty()) {
                        if !part.eq_ignore_ascii_case("#all") {
                            include_users_raw.push(part.to_string());
                        }
                    }
                }
                "t" | "time" => {
                    let (from, to) = parse_time_range(val, now_sec)?;
                    time_from = Some(from);
                    time_to = to;
                }
                "r" | "radius" => {
                    radius_opt = Some(parse_radius_spec(val, dict, cfg)?);
                }
                "w" | "world" => {
                    let wid = dict
                        .find_world(val)
                        .ok_or_else(|| format!("Unknown world '{val}'."))?;
                    explicit_world = Some(wid);
                }
                "a" | "action" | "actions" => {
                    let m = parse_action_mask(val)?;
                    action_mask = Some(action_mask.unwrap_or(0) | m);
                }
                "i" | "include" | "b" | "block" | "blocks" => {
                    for part in val.split(',').filter(|s| !s.is_empty()) {
                        include_symbols_raw.push(part.to_string());
                    }
                }
                "e" | "exclude" => {
                    for part in val.split(',').filter(|s| !s.is_empty()) {
                        exclude_raw.push(part.to_string());
                    }
                }
                "p" | "page" => {
                    page = val
                        .parse::<usize>()
                        .map_err(|_| format!("Invalid page number '{val}'."))?
                        .max(1);
                }
                _ => return Err(format!("Unknown parameter '{k}:'.")),
            }
        } else if let Ok(p) = tok.parse::<usize>() {
            page = p.max(1);
        } else {
            return Err(format!("Unrecognized argument '{tok}'. Use key:value syntax (e.g. u:Name t:1h r:10)."));
        }
    }

    // Validate required parameters for destructive operations.
    if matches!(mode, QueryMode::Rollback | QueryMode::Restore) && time_from.is_none() {
        return Err("Please specify a time parameter (e.g. t:1h) for rollback/restore.".into());
    }
    if mode == QueryMode::Purge && time_from.is_none() {
        return Err("Please specify a cutoff duration (e.g. /co purge t:30d).".into());
    }
    if mode == QueryMode::Purge && time_to.is_some() {
        return Err("Purge expects a single cutoff duration (e.g. t:30d), not a time range.".into());
    }
    if mode == QueryMode::Lookup && time_from.is_none() && cfg.default_lookup_time_secs > 0 {
        time_from = Some(now_sec.saturating_sub(cfg.default_lookup_time_secs));
    }

    // Resolve spatial filter.
    let spatial = match (radius_opt, explicit_world, origin) {
        (Some(RadiusSpec::Global), Some(wid), _) => SpatialFilter::WorldOnly { world_id: wid },
        (Some(RadiusSpec::Global), None, _) => SpatialFilter::Global,
        (Some(RadiusSpec::World(wid)), _, _) => SpatialFilter::WorldOnly { world_id: wid },
        (Some(RadiusSpec::CurrentWorld), Some(wid), _) => SpatialFilter::WorldOnly { world_id: wid },
        (Some(RadiusSpec::CurrentWorld), None, Some(o)) => match o.world_id {
            Some(wid) => SpatialFilter::WorldOnly { world_id: wid },
            None => SpatialFilter::Global,
        },
        (Some(RadiusSpec::CurrentWorld), None, None) => {
            return Err("Console must specify w:<world> or r:#global.".into());
        }
        (Some(RadiusSpec::Blocks(r)), ew, Some(o)) => {
            let wid = ew
                .or(o.world_id)
                .ok_or_else(|| "Cannot determine your world; pass w:<world>.".to_string())?;
            SpatialFilter::CubeRadius {
                world_id: wid,
                cx: o.x,
                cy: o.y,
                cz: o.z,
                radius: r,
            }
        }
        (Some(RadiusSpec::Blocks(_)), _, None) => {
            return Err("Numeric radius requires a player position; use r:#global or w:<world> from console.".into());
        }
        (None, Some(wid), _) => SpatialFilter::WorldOnly { world_id: wid },
        (None, None, Some(o)) => {
            if matches!(mode, QueryMode::Rollback | QueryMode::Restore) && cfg.default_radius > 0 {
                if let Some(wid) = o.world_id {
                    SpatialFilter::CubeRadius {
                        world_id: wid,
                        cx: o.x,
                        cy: o.y,
                        cz: o.z,
                        radius: cfg.default_radius,
                    }
                } else {
                    SpatialFilter::Global
                }
            } else if mode == QueryMode::Lookup
                && include_users_raw.is_empty()
                && cfg.default_radius > 0
                && let Some(wid) = o.world_id
            {
                SpatialFilter::CubeRadius {
                    world_id: wid,
                    cx: o.x,
                    cy: o.y,
                    cz: o.z,
                    radius: cfg.default_radius,
                }
            } else {
                SpatialFilter::Global
            }
        }
        (None, None, None) => SpatialFilter::Global,
    };

    // Resolve action mask defaults by mode.
    let final_action_mask = match action_mask {
        Some(m) => m,
        None => match mode {
            QueryMode::Rollback | QueryMode::Restore => {
                ActionKind::BlockBreak.bit()
                    | ActionKind::BlockPlace.bit()
                    | ActionKind::BlockExplode.bit()
                    | ActionKind::BlockDecay.bit()
                    | ActionKind::PortalCreate.bit()
            }
            QueryMode::Lookup | QueryMode::Purge => ActionKind::ALL_MASK,
        },
    };

    // Resolve dictionary IDs for actors and symbols.
    let mut include_actors = HashSet::new();
    for u in &include_users_raw {
        for id in dict.find_actors(u) {
            include_actors.insert(id);
        }
    }
    let mut include_symbols = HashSet::new();
    for s in &include_symbols_raw {
        for id in dict.matching_symbols(s) {
            include_symbols.insert(id);
        }
    }
    let mut exclude_actors = HashSet::new();
    let mut exclude_symbols = HashSet::new();
    for ex in &exclude_raw {
        for id in dict.find_actors(ex) {
            exclude_actors.insert(id);
        }
        for id in dict.matching_symbols(ex) {
            exclude_symbols.insert(id);
        }
    }

    let limit = if count_only {
        None
    } else {
        match mode {
            QueryMode::Lookup => Some(cfg.max_lookup_results),
            QueryMode::Rollback | QueryMode::Restore => {
                Some(cfg.max_rollback_blocks.saturating_mul(4).max(10_000))
            }
            QueryMode::Purge => None,
        }
    };

    Ok(LookupQuery {
        spatial,
        time_from,
        time_to,
        action_mask: final_action_mask,
        explicit_action_filter: action_mask.is_some(),
        include_users_raw,
        include_actors,
        exclude_raw,
        exclude_actors,
        exclude_symbols,
        include_symbols_raw,
        include_symbols,
        page,
        preview,
        silent,
        verbose,
        count_only,
        optimize,
        limit,
    })
}

enum RadiusSpec {
    Global,
    CurrentWorld,
    World(u16),
    Blocks(i32),
}

fn parse_radius_spec(
    val: &str,
    dict: &GlobalDict,
    cfg: &BlockLogConfig,
) -> Result<RadiusSpec, String> {
    let lc = val.to_ascii_lowercase();
    if lc == "#global" || lc == "global" {
        return Ok(RadiusSpec::Global);
    }
    if lc == "#world" {
        return Ok(RadiusSpec::CurrentWorld);
    }
    if let Ok(r) = lc.parse::<i32>() {
        if r < 0 {
            return Err("Radius cannot be negative.".into());
        }
        if cfg.max_radius > 0 && r > cfg.max_radius {
            return Err(format!("Radius {r} exceeds max-radius ({}).", cfg.max_radius));
        }
        return Ok(RadiusSpec::Blocks(r));
    }
    if let Some(wid) = dict.find_world(val) {
        return Ok(RadiusSpec::World(wid));
    }
    Err(format!("Invalid radius or world '{val}'."))
}

/// Parse duration strings: `"30s"`, `"15m"`, `"1.5h"`, `"2d"`, `"1w2d3h"`,
/// and time ranges like `"2h-1h"` (from 2 hours ago to 1 hour ago).
pub fn parse_time_range(spec: &str, now_sec: i64) -> Result<(i64, Option<i64>), String> {
    if let Some((older, newer)) = spec.split_once('-') {
        let d_older = parse_duration_secs(older)?;
        let d_newer = parse_duration_secs(newer)?;
        let (hi, lo) = if d_older >= d_newer {
            (d_older, d_newer)
        } else {
            (d_newer, d_older)
        };
        return Ok((now_sec.saturating_sub(hi), Some(now_sec.saturating_sub(lo))));
    }
    let secs = parse_duration_secs(spec)?;
    Ok((now_sec.saturating_sub(secs), None))
}

pub fn parse_duration_secs(spec: &str) -> Result<i64, String> {
    let s = spec.trim().to_ascii_lowercase();
    if s.is_empty() {
        return Err("Empty duration.".into());
    }
    let mut total: f64 = 0.0;
    let mut num_buf = String::new();
    let mut any_unit = false;

    for ch in s.chars() {
        if ch.is_ascii_digit() || ch == '.' {
            num_buf.push(ch);
        } else {
            if num_buf.is_empty() {
                return Err(format!("Invalid time duration '{spec}'."));
            }
            let val: f64 = num_buf
                .parse()
                .map_err(|_| format!("Invalid number in duration '{spec}'."))?;
            num_buf.clear();
            let mult = match ch {
                's' => 1.0,
                'm' => 60.0,
                'h' => 3_600.0,
                'd' => 86_400.0,
                'w' => 604_800.0,
                'y' => 31_536_000.0,
                _ => return Err(format!("Unknown time unit '{ch}' in '{spec}'. Use s/m/h/d/w.")),
            };
            total += val * mult;
            any_unit = true;
        }
    }
    if !num_buf.is_empty() {
        // Bare number without unit defaults to seconds.
        let val: f64 = num_buf
            .parse()
            .map_err(|_| format!("Invalid time duration '{spec}'."))?;
        total += val;
        any_unit = true;
    }
    if !any_unit || total < 0.0 || !total.is_finite() {
        return Err(format!("Invalid time duration '{spec}'."));
    }
    Ok(total.round() as i64)
}

/// Granular `/co lookup` permission nodes and the [`ActionKind`] bitmask each node authorizes.
pub const LOOKUP_PERMISSION_MASKS: &[(&str, u32)] = &[
    (
        "coreprotect.lookup.block",
        ActionKind::BlockBreak.bit()
            | ActionKind::BlockPlace.bit()
            | ActionKind::BlockExplode.bit()
            | ActionKind::BlockDecay.bit()
            | ActionKind::PortalCreate.bit()
            | ActionKind::BlockInteract.bit()
            | ActionKind::SignText.bit(),
    ),
    (
        "coreprotect.lookup.container",
        ActionKind::ContainerAdd.bit() | ActionKind::ContainerRemove.bit(),
    ),
    ("coreprotect.lookup.chat", ActionKind::PlayerChat.bit()),
    ("coreprotect.lookup.command", ActionKind::PlayerCommand.bit()),
    (
        "coreprotect.lookup.session",
        ActionKind::SessionLogin.bit() | ActionKind::SessionLogout.bit(),
    ),
    ("coreprotect.lookup.kill", ActionKind::EntityKill.bit()),
    (
        "coreprotect.lookup.item",
        ActionKind::ItemDrop.bit() | ActionKind::ItemPickup.bit(),
    ),
];

/// Enforce a granular lookup permission bitmask on a parsed [`LookupQuery`].
///
/// - If `allowed_mask == 0`, returns a permission error.
/// - If the user explicitly passed `a:...` containing any disallowed action bit, returns a
///   permission error instead of silently returning empty results.
/// - If no explicit `a:...` filter was supplied, narrows `query.action_mask` to `allowed_mask`.
pub fn apply_lookup_permission_mask(
    query: &mut LookupQuery,
    allowed_mask: u32,
) -> Result<(), String> {
    if allowed_mask == 0 {
        return Err("You don't have permission.".into());
    }
    if allowed_mask == ActionKind::ALL_MASK {
        return Ok(());
    }
    if query.explicit_action_filter {
        if (query.action_mask & !allowed_mask) != 0 {
            return Err(
                "You don't have permission to look up one or more of the requested actions.".into(),
            );
        }
    } else {
        query.action_mask &= allowed_mask;
        if query.action_mask == 0 {
            return Err("You don't have permission.".into());
        }
    }
    Ok(())
}

pub fn parse_action_mask(spec: &str) -> Result<u32, String> {
    let mut mask = 0u32;
    for part in spec.split(',').filter(|s| !s.is_empty()) {
        let m = match part.to_ascii_lowercase().as_str() {
            "block" | "blocks" => {
                ActionKind::BlockBreak.bit()
                    | ActionKind::BlockPlace.bit()
                    | ActionKind::BlockExplode.bit()
                    | ActionKind::BlockDecay.bit()
                    | ActionKind::PortalCreate.bit()
            }
            "+block" | "+blocks" | "place" | "places" => {
                ActionKind::BlockPlace.bit() | ActionKind::PortalCreate.bit()
            }
            "-block" | "-blocks" | "break" | "breaks" => {
                ActionKind::BlockBreak.bit()
                    | ActionKind::BlockExplode.bit()
                    | ActionKind::BlockDecay.bit()
            }
            "explosion" | "explosions" | "explode" => ActionKind::BlockExplode.bit(),
            "decay" => ActionKind::BlockDecay.bit(),
            "click" | "clicks" | "interact" | "interaction" | "interactions" => {
                ActionKind::BlockInteract.bit()
            }
            "container" | "containers" => {
                ActionKind::ContainerAdd.bit() | ActionKind::ContainerRemove.bit()
            }
            "+container" | "+containers" => ActionKind::ContainerAdd.bit(),
            "-container" | "-containers" => ActionKind::ContainerRemove.bit(),
            "item" | "items" => ActionKind::ItemDrop.bit() | ActionKind::ItemPickup.bit(),
            "+item" | "+items" | "pickup" | "pickups" => ActionKind::ItemPickup.bit(),
            "-item" | "-items" | "drop" | "drops" => ActionKind::ItemDrop.bit(),
            "kill" | "kills" | "entity" | "entities" => ActionKind::EntityKill.bit(),
            "chat" | "message" | "messages" => ActionKind::PlayerChat.bit(),
            "command" | "commands" | "cmd" => ActionKind::PlayerCommand.bit(),
            "session" | "sessions" => {
                ActionKind::SessionLogin.bit() | ActionKind::SessionLogout.bit()
            }
            "+session" | "login" => ActionKind::SessionLogin.bit(),
            "-session" | "logout" => ActionKind::SessionLogout.bit(),
            "sign" | "signs" => ActionKind::SignText.bit(),
            "portal" | "portals" => ActionKind::PortalCreate.bit(),
            other => return Err(format!("Unknown action '{other}'.")),
        };
        mask |= m;
    }
    if mask == 0 {
        return Err("Empty action filter.".into());
    }
    Ok(mask)
}

/// Fast O(1) metadata + Bloom filter pruning check — skips >99% of non-matching segments
/// before touching disk or running DEFLATE decompression!
pub fn segment_may_match(meta: &SegmentMeta, query: &LookupQuery) -> bool {
    if query.is_unsatisfiable() {
        return false;
    }
    if (meta.action_mask & query.action_mask) == 0 {
        return false;
    }
    if let Some(t_from) = query.time_from
        && meta.max_time < t_from
    {
        return false;
    }
    if let Some(t_to) = query.time_to
        && meta.min_time > t_to
    {
        return false;
    }

    match query.spatial {
        SpatialFilter::Global => {}
        SpatialFilter::WorldOnly { world_id } => {
            if meta.world_id != world_id {
                return false;
            }
        }
        SpatialFilter::ExactBlock { world_id, x, y, z } => {
            if meta.world_id != world_id {
                return false;
            }
            if x < meta.min_x
                || x > meta.max_x
                || y < meta.min_y
                || y > meta.max_y
                || z < meta.min_z
                || z > meta.max_z
            {
                return false;
            }
            let (cx, cz) = block_to_chunk(x, z);
            if !meta.chunk_bloom.may_contain_u64(chunk_key(cx, cz)) {
                return false;
            }
        }
        SpatialFilter::CubeRadius {
            world_id,
            cx,
            cy,
            cz,
            radius,
        } => {
            if meta.world_id != world_id {
                return false;
            }
            let q_min_x = cx.saturating_sub(radius);
            let q_max_x = cx.saturating_add(radius);
            let q_min_y = cy.saturating_sub(radius);
            let q_max_y = cy.saturating_add(radius);
            let q_min_z = cz.saturating_sub(radius);
            let q_max_z = cz.saturating_add(radius);
            if q_max_x < meta.min_x
                || q_min_x > meta.max_x
                || q_max_y < meta.min_y
                || q_min_y > meta.max_y
                || q_max_z < meta.min_z
                || q_min_z > meta.max_z
            {
                return false;
            }
            let min_cx = q_min_x.max(meta.min_x) >> 4;
            let max_cx = q_max_x.min(meta.max_x) >> 4;
            let min_cz = q_min_z.max(meta.min_z) >> 4;
            let max_cz = q_max_z.min(meta.max_z) >> 4;
            let chunk_span =
                (i64::from(max_cx) - i64::from(min_cx) + 1) * (i64::from(max_cz) - i64::from(min_cz) + 1);
            // Probe chunk Bloom filter when the overlapping box covers <= 1024 chunks (~512x512 blocks).
            if chunk_span > 0 && chunk_span <= 1024 {
                let mut any_chunk = false;
                'outer: for chx in min_cx..=max_cx {
                    for chz in min_cz..=max_cz {
                        if meta.chunk_bloom.may_contain_u64(chunk_key(chx, chz)) {
                            any_chunk = true;
                            break 'outer;
                        }
                    }
                }
                if !any_chunk {
                    return false;
                }
            }
        }
    }

    if !query.include_actors.is_empty() {
        let any_actor = query
            .include_actors
            .iter()
            .any(|&aid| meta.actor_bloom.may_contain_u64(u64::from(aid)));
        if !any_actor {
            return false;
        }
    }

    if !query.include_symbols.is_empty() {
        let any_sym = query
            .include_symbols
            .iter()
            .any(|&sid| meta.symbol_bloom.may_contain_u64(u64::from(sid)));
        if !any_sym {
            return false;
        }
    }

    true
}

/// Exact row-level predicate run on decoded events (or hot in-memory buffers).
pub fn event_matches(world_id: u16, ev: &RawEvent, query: &LookupQuery) -> bool {
    if (ev.kind.bit() & query.action_mask) == 0 {
        return false;
    }
    if let Some(t_from) = query.time_from
        && ev.time_sec < t_from
    {
        return false;
    }
    if let Some(t_to) = query.time_to
        && ev.time_sec > t_to
    {
        return false;
    }

    match query.spatial {
        SpatialFilter::Global => {}
        SpatialFilter::WorldOnly { world_id: wid } => {
            if world_id != wid {
                return false;
            }
        }
        SpatialFilter::ExactBlock {
            world_id: wid,
            x,
            y,
            z,
        } => {
            if world_id != wid || ev.x != x || ev.y != y || ev.z != z {
                return false;
            }
        }
        SpatialFilter::CubeRadius {
            world_id: wid,
            cx,
            cy,
            cz,
            radius,
        } => {
            let r = radius.max(0) as u32;
            if world_id != wid
                || ev.x.abs_diff(cx) > r
                || ev.y.abs_diff(cy) > r
                || ev.z.abs_diff(cz) > r
            {
                return false;
            }
        }
    }

    if !query.include_actors.is_empty() && !query.include_actors.contains(&ev.actor_id) {
        return false;
    }
    if !query.exclude_actors.is_empty() && query.exclude_actors.contains(&ev.actor_id) {
        return false;
    }

    if !query.include_symbols.is_empty() {
        if !ev.kind.has_symbols() {
            return false;
        }
        let matched = query.include_symbols.contains(&ev.old_sym)
            || query.include_symbols.contains(&ev.new_sym);
        if !matched {
            return false;
        }
    }
    if !query.exclude_symbols.is_empty() && ev.kind.has_symbols() {
        let excluded = match ev.kind {
            ActionKind::BlockPlace | ActionKind::PortalCreate => {
                query.exclude_symbols.contains(&ev.new_sym)
            }
            ActionKind::ContainerAdd | ActionKind::ContainerRemove => {
                query.exclude_symbols.contains(&ev.new_sym)
                    || query.exclude_symbols.contains(&ev.old_sym)
            }
            _ => query.exclude_symbols.contains(&ev.old_sym),
        };
        if excluded {
            return false;
        }
    }

    true
}
