//! MiniMessage chat formatting (clickable teleports, pagination,
//! relative timestamps, strikethrough rolled-back markers, and storage telemetry).

use crate::dict::GlobalDict;
use crate::model::{ActionKind, ResolvedEvent};
use crate::store::{PurgeReport, StoreStats};

pub const PREFIX: &str = "<#31B0E6>BlockLog</#31B0E6> <dark_gray>-</dark_gray> ";

/// Escape untrusted player text/names before interpolating into MiniMessage.
pub fn escape_mm(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '<' => out.push_str("\\<"),
            '>' => out.push_str("\\>"),
            _ => out.push(ch),
        }
    }
    out
}

pub fn format_age(now_sec: i64, event_sec: i64) -> String {
    let diff = now_sec.saturating_sub(event_sec).max(0);
    if diff < 60 {
        format!("{diff}s")
    } else if diff < 3_600 {
        format!("{:.1}m", diff as f64 / 60.0)
    } else if diff < 86_400 {
        format!("{:.2}h", diff as f64 / 3_600.0)
    } else {
        format!("{:.1}d", diff as f64 / 86_400.0)
    }
}

pub fn format_bytes(bytes: u64) -> String {
    if bytes < 1024 {
        format!("{bytes} B")
    } else if bytes < 1024 * 1024 {
        format!("{:.1} KiB", bytes as f64 / 1024.0)
    } else if bytes < 1024 * 1024 * 1024 {
        format!("{:.2} MiB", bytes as f64 / (1024.0 * 1024.0))
    } else {
        format!("{:.2} GiB", bytes as f64 / (1024.0 * 1024.0 * 1024.0))
    }
}

/// Format a single lookup/inspect row in MiniMessage.
pub fn format_event_row(ev: &ResolvedEvent, now_sec: i64, show_coords: bool) -> String {
    let age = format_age(now_sec, ev.time_sec);
    let marker_color = match ev.kind.marker() {
        "+" => "green",
        "-" => "red",
        _ => "yellow",
    };
    let actor = escape_mm(&ev.actor_name);
    let verb = ev.kind.verb();

    let detail = match ev.kind {
        ActionKind::BlockBreak | ActionKind::BlockExplode | ActionKind::BlockDecay => {
            format!("<#31B0E6>#{}</#31B0E6>", escape_mm(&GlobalDict::short_symbol(&ev.old_symbol)))
        }
        ActionKind::BlockPlace | ActionKind::PortalCreate => {
            format!("<#31B0E6>#{}</#31B0E6>", escape_mm(&GlobalDict::short_symbol(&ev.new_symbol)))
        }
        ActionKind::BlockInteract => {
            format!("<#31B0E6>#{}</#31B0E6>", escape_mm(&GlobalDict::short_symbol(&ev.old_symbol)))
        }
        ActionKind::ContainerAdd | ActionKind::ContainerRemove => {
            let item = escape_mm(&GlobalDict::short_symbol(&ev.new_symbol));
            let cont = escape_mm(&GlobalDict::short_symbol(&ev.old_symbol));
            format!("<white>x{}</white> <#31B0E6>#{item}</#31B0E6> <gray>({cont})</gray>", ev.amount)
        }
        ActionKind::ItemDrop | ActionKind::ItemPickup => {
            let item = escape_mm(&GlobalDict::short_symbol(&ev.old_symbol));
            format!("<white>x{}</white> <#31B0E6>#{item}</#31B0E6>", ev.amount)
        }
        ActionKind::EntityKill => {
            let ent = escape_mm(&GlobalDict::short_symbol(&ev.old_symbol));
            format!("<#31B0E6>#{ent}</#31B0E6>")
        }
        ActionKind::PlayerChat | ActionKind::PlayerCommand => {
            let snippet = truncate_chars(&ev.text, 96);
            format!("<white>\"{}\"</white>", escape_mm(&snippet))
        }
        ActionKind::SignText => {
            let snippet = truncate_chars(&ev.text.replace('\n', " | "), 96);
            format!("<white>[{}]</white>", escape_mm(&snippet))
        }
        ActionKind::SessionLogin | ActionKind::SessionLogout => String::new(),
    };

    let body = if detail.is_empty() {
        format!("<#31B0E6>{actor}</#31B0E6> <white>{verb}</white>")
    } else {
        format!("<#31B0E6>{actor}</#31B0E6> <white>{verb}</white> {detail}")
    };
    let styled_body = if ev.rolled_back {
        format!("<st>{body}</st>")
    } else {
        body
    };

    let mut line = format!(
        "<gray>{age} ago</gray> <{marker_color}>{}</{marker_color}> {styled_body}",
        ev.kind.marker()
    );

    if show_coords {
        let w_esc = escape_mm(&ev.world_name);
        let tp_cmd = format!("/co tp {} {} {} {}", ev.world_name, ev.x, ev.y, ev.z);
        line.push_str(&format!(
            " <dark_gray><click:run_command:'{tp_cmd}'><hover:show_text:'<gray>Click to teleport</gray>'>(x{}/y{}/z{}/{w_esc})</hover></click></dark_gray>",
            ev.x, ev.y, ev.z
        ));
    }
    line
}

/// Format a paginated lookup/inspect result into a list of MiniMessage lines.
pub fn format_page(
    header: &str,
    events: &[ResolvedEvent],
    page: usize,
    page_size: usize,
    now_sec: i64,
    show_coords: bool,
    page_cmd_prefix: &str,
) -> Vec<String> {
    format_page_with_cap(
        header,
        events,
        page,
        page_size,
        now_sec,
        show_coords,
        page_cmd_prefix,
        false,
    )
}

/// Format a paginated lookup/inspect result, indicating when results were capped by `max-lookup-results`.
#[allow(clippy::too_many_arguments)]
pub fn format_page_with_cap(
    header: &str,
    events: &[ResolvedEvent],
    page: usize,
    page_size: usize,
    now_sec: i64,
    show_coords: bool,
    page_cmd_prefix: &str,
    truncated: bool,
) -> Vec<String> {
    if events.is_empty() {
        return vec![format!("{PREFIX}<white>No data found.</white>")];
    }
    let per_page = page_size.max(1);
    let total_pages = events.len().div_ceil(per_page);
    let cur = page.clamp(1, total_pages);
    let start = (cur - 1) * per_page;
    let end = (start + per_page).min(events.len());

    let mut lines = Vec::with_capacity(end - start + 2);
    lines.push(format!(
        "<dark_gray>-----</dark_gray> <#31B0E6>BlockLog</#31B0E6> <gray>{header}</gray> <dark_gray>-----</dark_gray>"
    ));
    for ev in &events[start..end] {
        lines.push(format_event_row(ev, now_sec, show_coords));
    }
    if total_pages > 1 || truncated {
        let prev = if cur > 1 {
            format!(
                "<#31B0E6><click:run_command:'{page_cmd_prefix} {}'>[◀]</click></#31B0E6> ",
                cur - 1
            )
        } else {
            "<dark_gray>[◀]</dark_gray> ".to_string()
        };
        let next = if cur < total_pages {
            format!(
                " <#31B0E6><click:run_command:'{page_cmd_prefix} {}'>[▶]</click></#31B0E6>",
                cur + 1
            )
        } else {
            " <dark_gray>[▶]</dark_gray>".to_string()
        };
        let plus = if truncated { "+" } else { "" };
        lines.push(format!(
            "<gray>Page {cur}/{total_pages} ({}{plus} results)</gray>  {prev}{next}",
            events.len()
        ));
    }
    lines
}

pub fn format_status(stats: &StoreStats, tps: f64, tracked_worlds: usize, skipped_worlds: usize) -> Vec<String> {
    let mut lines = vec![
        "<dark_gray>-----</dark_gray> <#31B0E6>BlockLog</#31B0E6> <gray>(Beichen Rust WASM — BCP1)</gray> <dark_gray>-----</dark_gray>".to_string(),
        "<gray>Engine:</gray> <white>Columnar DEFLATE + Adaptive Chunk/Actor Bloom</white>"
            .to_string(),
        format!(
            "<gray>Events:</gray> <white>{}</white> <gray>({} segments, {} hot in WAL)</gray>",
            stats.total_events, stats.segment_count, stats.hot_events
        ),
        format!(
            "<gray>Disk:</gray> <white>{}</white> <gray>({:.2} B/event | segments: {}, WAL: {}, meta: {})</gray>",
            format_bytes(stats.total_disk_bytes),
            stats.bytes_per_event,
            format_bytes(stats.segment_bytes),
            format_bytes(stats.wal_bytes),
            format_bytes(stats.meta_bytes)
        ),
        format!(
            "<gray>Dict:</gray> <white>{}</white> <gray>actors,</gray> <white>{}</white> <gray>symbols | Worlds:</gray> <white>{tracked_worlds}</white> <gray>tracked,</gray> <white>{skipped_worlds}</white> <gray>ephemeral skipped | TPS:</gray> <white>{tps:.1}</white>",
            stats.actor_count, stats.symbol_count
        ),
    ];
    for w in &stats.worlds {
        let total = w.segment_events + w.hot_events as u64;
        if total == 0 {
            continue;
        }
        lines.push(format!(
            " <dark_gray>•</dark_gray> <#31B0E6>{}</#31B0E6>: <white>{total}</white> <gray>events ({} segs, {})</gray>",
            escape_mm(&w.world_name),
            w.segment_count,
            format_bytes(w.segment_bytes + w.wal_bytes)
        ));
    }
    lines
}

pub fn format_purge(report: &PurgeReport, duration_str: &str) -> String {
    format!(
        "{PREFIX}<white>Purge complete</white> <gray>(older than {duration_str}): removed</gray> <white>{}</white> <gray>events ({} segments dropped, {} repacked, freed {}).</gray>",
        report.events_removed,
        report.segments_dropped,
        report.segments_repacked,
        format_bytes(report.bytes_freed)
    )
}

pub fn format_help() -> Vec<String> {
    vec![
        "<dark_gray>-----</dark_gray> <#31B0E6>BlockLog Help</#31B0E6> <dark_gray>-----</dark_gray>".to_string(),
        "<#31B0E6>/co inspect</#31B0E6> <gray>(/co i) — Toggle block/container inspector</gray>".to_string(),
        "<#31B0E6>/co lookup <params></#31B0E6> <gray>(/co l) — Query history (u: t: r: a: i: e: w: #count)</gray>".to_string(),
        "<#31B0E6>/co rollback <params></#31B0E6> <gray>(/co rb) — Rollback grief (supports #preview #silent)</gray>".to_string(),
        "<#31B0E6>/co restore <params></#31B0E6> <gray>(/co rs) — Restore rolled-back changes</gray>".to_string(),
        "<#31B0E6>/co undo</#31B0E6> <gray>— Revert your last rollback or restore</gray>".to_string(),
        "<#31B0E6>/co near [radius]</#31B0E6> <gray>— Inspect recent changes nearby</gray>".to_string(),
        "<#31B0E6>/co purge t:<time> [w:<world>] [#optimize]</#31B0E6> <gray>— O(1) drop old segments</gray>".to_string(),
        "<#31B0E6>/co status</#31B0E6> <gray>— Storage density, segments, worlds, TPS</gray>".to_string(),
        "<#31B0E6>/co reload</#31B0E6> <gray>— Reload plugins/blocklog/config.yml</gray>".to_string(),
    ]
}

fn truncate_chars(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        s.to_string()
    } else {
        let mut out: String = s.chars().take(max.saturating_sub(1)).collect();
        out.push('…');
        out
    }
}
