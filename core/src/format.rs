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
            '\\' => out.push_str("\\\\"),
            '<' => out.push_str("\\<"),
            '>' => out.push_str("\\>"),
            _ => out.push(ch),
        }
    }
    out
}

/// Escape text before interpolating inside a single-quoted MiniMessage tag argument
/// (e.g. `<click:run_command:'...'>`).
pub fn escape_mm_arg(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("\\'"),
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
        let tp_world = if !ev.world_name.is_empty()
            && !ev.world_name.chars().any(char::is_whitespace)
        {
            ev.world_name.as_str()
        } else {
            ev.world_key.as_str()
        };
        let tp_cmd = escape_mm_arg(&format!("/co tp {tp_world} {} {} {}", ev.x, ev.y, ev.z));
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
        let cmd_prefix = escape_mm_arg(page_cmd_prefix);
        let prev = if cur > 1 {
            format!(
                "<#31B0E6><click:run_command:'{cmd_prefix} {}'><hover:show_text:'<gray>Previous page</gray>'>[◀]</hover></click></#31B0E6> ",
                cur - 1
            )
        } else {
            "<dark_gray>[◀]</dark_gray> ".to_string()
        };
        let next = if cur < total_pages {
            format!(
                " <#31B0E6><click:run_command:'{cmd_prefix} {}'><hover:show_text:'<gray>Next page</gray>'>[▶]</hover></click></#31B0E6>",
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
        "<#31B0E6>/co lookup <params></#31B0E6> <gray>(/co l) — Query history (u: t: r: a: b:/i: e: w: #count)</gray>".to_string(),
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

// ---------------------------------------------------------------------------
// MiniMessage -> Minecraft 1.21.5+ / 26.4 JSON Text Component serializer
// ---------------------------------------------------------------------------

const MAX_MM_DEPTH: usize = 8;

#[derive(Clone, Debug, PartialEq, Eq)]
enum MmClick {
    RunCommand(String),
    SuggestCommand(String),
    OpenUrl(String),
    CopyToClipboard(String),
    ChangePage(i32),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum MmHover {
    /// Pre-serialized JSON text component for `hover_event.value`.
    ShowTextJson(String),
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct MmStyle {
    color: Option<String>,
    bold: bool,
    italic: bool,
    underlined: bool,
    strikethrough: bool,
    obfuscated: bool,
    click: Option<MmClick>,
    hover: Option<MmHover>,
}

#[derive(Clone, Debug, Default)]
struct MmFrame {
    style: MmStyle,
    family: &'static str,
}

#[derive(Clone, Debug)]
struct MmSegment {
    text: String,
    style: MmStyle,
}

/// Convert a BlockLog MiniMessage string into a Minecraft 26.4 JSON text component.
///
/// Supports named colors, 24-bit `#RRGGBB` / `<color:#RRGGBB>` tags, decorations
/// (`bold`/`b`, `italic`/`i`/`em`, `underlined`/`u`, `strikethrough`/`st`,
/// `obfuscated`/`obf`, `reset`), `<newline>`/`<br>`, quote-aware
/// `<click:run_command|suggest_command|open_url|copy_to_clipboard|change_page:'...'>`,
/// recursive `<hover:show_text:'...'>`, and `\<`/`\>`/`\\` backslash escapes.
/// Unknown tags (such as `<params>` in usage strings) are preserved literally.
pub fn minimessage_to_json(input: &str) -> String {
    minimessage_to_json_depth(input, 0)
}

fn minimessage_to_json_depth(input: &str, depth: usize) -> String {
    if depth > MAX_MM_DEPTH || !input.as_bytes().iter().any(|&b| b == b'<' || b == b'\\') {
        return json_plain(input);
    }

    let mut segs: Vec<MmSegment> = Vec::new();
    let mut stack: Vec<MmFrame> = vec![MmFrame::default()];
    let bytes = input.as_bytes();
    let mut i = 0usize;
    let mut lit_start = 0usize;

    let push_text = |segs: &mut Vec<MmSegment>, style: &MmStyle, text: &str| {
        if text.is_empty() {
            return;
        }
        if let Some(last) = segs.last_mut()
            && last.style == *style
        {
            last.text.push_str(text);
            return;
        }
        segs.push(MmSegment {
            text: text.to_string(),
            style: style.clone(),
        });
    };

    while i < bytes.len() {
        // Backslash escapes: `\<`, `\>`, `\\`.
        if bytes[i] == b'\\'
            && let Some(&next) = bytes.get(i + 1)
            && matches!(next, b'<' | b'>' | b'\\')
        {
            let cur_style = stack.last().unwrap().style.clone();
            push_text(&mut segs, &cur_style, &input[lit_start..i]);
            let escaped = match next {
                b'<' => "<",
                b'>' => ">",
                _ => "\\",
            };
            push_text(&mut segs, &cur_style, escaped);
            i += 2;
            lit_start = i;
            continue;
        }

        if bytes[i] == b'<' {
            // Find the closing `>`, honoring `'...'` and `"..."` quoted regions
            // (with backslash escapes inside quotes).
            let mut j = i + 1;
            let mut quote: Option<u8> = None;
            while j < bytes.len() {
                let b = bytes[j];
                if let Some(q) = quote {
                    if b == b'\\' && j + 1 < bytes.len() {
                        j += 2;
                        continue;
                    }
                    if b == q {
                        quote = None;
                    }
                } else {
                    match b {
                        b'\'' | b'"' => quote = Some(b),
                        b'>' => break,
                        _ => {}
                    }
                }
                j += 1;
            }

            if j >= bytes.len() {
                // Unterminated `<` — emit as literal text.
                i += 1;
                continue;
            }

            let raw = &input[i + 1..j];
            if raw.is_empty() {
                i += 1;
                continue;
            }

            let cur_style = stack.last().unwrap().style.clone();
            if i > lit_start {
                push_text(&mut segs, &cur_style, &input[lit_start..i]);
            }

            if let Some(close_raw) = raw.strip_prefix('/') {
                close_mm_tag(&mut stack, close_raw);
            } else {
                let (name_raw, rest) = match raw.split_once(':') {
                    Some((n, r)) => (n.trim(), Some(r)),
                    None => (raw.trim(), None),
                };
                let name_lc = name_raw.to_ascii_lowercase();
                match name_lc.as_str() {
                    "reset" => {
                        stack.truncate(1);
                    }
                    "newline" | "br" => {
                        push_text(&mut segs, &cur_style, "\n");
                    }
                    "b" | "bold" => {
                        let mut frame = stack.last().unwrap().clone();
                        frame.style.bold = true;
                        frame.family = "bold";
                        stack.push(frame);
                    }
                    "i" | "em" | "italic" => {
                        let mut frame = stack.last().unwrap().clone();
                        frame.style.italic = true;
                        frame.family = "italic";
                        stack.push(frame);
                    }
                    "u" | "underlined" => {
                        let mut frame = stack.last().unwrap().clone();
                        frame.style.underlined = true;
                        frame.family = "underlined";
                        stack.push(frame);
                    }
                    "st" | "strikethrough" => {
                        let mut frame = stack.last().unwrap().clone();
                        frame.style.strikethrough = true;
                        frame.family = "strikethrough";
                        stack.push(frame);
                    }
                    "obf" | "obfuscated" => {
                        let mut frame = stack.last().unwrap().clone();
                        frame.style.obfuscated = true;
                        frame.family = "obfuscated";
                        stack.push(frame);
                    }
                    "color" | "c" | "colour" => {
                        if let Some(col) = rest.and_then(|r| parse_mm_color(&unquote_mm_arg(r))) {
                            let mut frame = stack.last().unwrap().clone();
                            frame.style.color = Some(col);
                            frame.family = "color";
                            stack.push(frame);
                        }
                    }
                    "click" => {
                        let mut frame = stack.last().unwrap().clone();
                        if let Some(r) = rest
                            && let Some((action, val_raw)) = r.split_once(':')
                        {
                            let val = unquote_mm_arg(val_raw);
                            frame.style.click = match action.trim().to_ascii_lowercase().as_str() {
                                "run_command" => Some(MmClick::RunCommand(val)),
                                "suggest_command" => Some(MmClick::SuggestCommand(val)),
                                "open_url" => Some(MmClick::OpenUrl(val)),
                                "copy_to_clipboard" => Some(MmClick::CopyToClipboard(val)),
                                "change_page" => val.parse::<i32>().ok().map(MmClick::ChangePage),
                                _ => frame.style.click,
                            };
                        }
                        frame.family = "click";
                        stack.push(frame);
                    }
                    "hover" => {
                        let mut frame = stack.last().unwrap().clone();
                        if let Some(r) = rest
                            && let Some((action, val_raw)) = r.split_once(':')
                            && action.trim().eq_ignore_ascii_case("show_text")
                        {
                            let val = unquote_mm_arg(val_raw);
                            let hover_json = minimessage_to_json_depth(&val, depth + 1);
                            frame.style.hover = Some(MmHover::ShowTextJson(hover_json));
                        }
                        frame.family = "hover";
                        stack.push(frame);
                    }
                    _ => {
                        if let Some(col) = parse_mm_color(name_raw) {
                            let mut frame = stack.last().unwrap().clone();
                            frame.style.color = Some(col);
                            frame.family = "color";
                            stack.push(frame);
                        } else {
                            // Unknown tag: preserve literally (e.g. `<params>`, `<world>`).
                            push_text(&mut segs, &cur_style, &input[i..=j]);
                        }
                    }
                }
            }

            i = j + 1;
            lit_start = i;
            continue;
        }

        i += utf8_char_len(bytes[i]);
    }

    if lit_start < input.len() {
        let cur_style = stack.last().unwrap().style.clone();
        push_text(&mut segs, &cur_style, &input[lit_start..]);
    }

    if segs.is_empty() {
        return json_plain("");
    }
    if segs.len() == 1 {
        let mut out = String::with_capacity(segs[0].text.len() + 32);
        write_mm_segment_json(&mut out, &segs[0]);
        return out;
    }

    let mut out = String::with_capacity(input.len() + 64);
    out.push_str("{\"text\":\"\",\"extra\":[");
    for (idx, seg) in segs.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        write_mm_segment_json(&mut out, seg);
    }
    out.push_str("]}");
    out
}

fn utf8_char_len(b: u8) -> usize {
    if b < 0x80 {
        1
    } else if b >> 5 == 0b110 {
        2
    } else if b >> 4 == 0b1110 {
        3
    } else {
        4
    }
}

fn close_mm_tag(stack: &mut Vec<MmFrame>, close_raw: &str) {
    let trimmed = close_raw.trim();
    if trimmed.is_empty() {
        if stack.len() > 1 {
            stack.pop();
        }
        return;
    }
    let name = trimmed.split(':').next().unwrap_or("").trim();
    let Some(family) = mm_tag_family(name) else {
        return;
    };
    if let Some(pos) = (1..stack.len()).rev().find(|&k| stack[k].family == family) {
        stack.truncate(pos);
    }
}

fn mm_tag_family(name: &str) -> Option<&'static str> {
    let lc = name.to_ascii_lowercase();
    match lc.as_str() {
        "b" | "bold" => Some("bold"),
        "i" | "em" | "italic" => Some("italic"),
        "u" | "underlined" => Some("underlined"),
        "st" | "strikethrough" => Some("strikethrough"),
        "obf" | "obfuscated" => Some("obfuscated"),
        "click" => Some("click"),
        "hover" => Some("hover"),
        "color" | "c" | "colour" => Some("color"),
        _ => parse_mm_color(name).map(|_| "color"),
    }
}

fn parse_mm_color(raw: &str) -> Option<String> {
    let s = raw.trim();
    if let Some(hex) = s.strip_prefix('#') {
        if hex.len() == 6 && hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Some(format!("#{}", hex.to_ascii_uppercase()));
        }
        return None;
    }
    let canonical = match s.to_ascii_lowercase().as_str() {
        "black" => "black",
        "dark_blue" => "dark_blue",
        "dark_green" => "dark_green",
        "dark_aqua" => "dark_aqua",
        "dark_red" => "dark_red",
        "dark_purple" => "dark_purple",
        "gold" => "gold",
        "gray" | "grey" => "gray",
        "dark_gray" | "dark_grey" => "dark_gray",
        "blue" => "blue",
        "green" => "green",
        "aqua" => "aqua",
        "red" => "red",
        "light_purple" => "light_purple",
        "yellow" => "yellow",
        "white" => "white",
        _ => return None,
    };
    Some(canonical.to_string())
}

fn unquote_mm_arg(raw: &str) -> String {
    let s = raw.trim();
    let Some(quote) = s.chars().next().filter(|&c| c == '\'' || c == '"') else {
        return s.to_string();
    };
    if s.len() < 2 || !s.ends_with(quote) {
        return s.to_string();
    }
    let inner = &s[1..s.len() - 1];
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(ch) = chars.next() {
        if ch == '\\'
            && let Some(next) = chars.next()
        {
            if next == quote || next == '\\' {
                out.push(next);
            } else {
                out.push('\\');
                out.push(next);
            }
        } else {
            out.push(ch);
        }
    }
    out
}

fn json_plain(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 12);
    out.push_str("{\"text\":");
    write_json_str(&mut out, s);
    out.push('}');
    out
}

fn write_mm_segment_json(out: &mut String, seg: &MmSegment) {
    out.push_str("{\"text\":");
    write_json_str(out, &seg.text);
    if let Some(ref c) = seg.style.color {
        out.push_str(",\"color\":");
        write_json_str(out, c);
    }
    if seg.style.bold {
        out.push_str(",\"bold\":true");
    }
    if seg.style.italic {
        out.push_str(",\"italic\":true");
    }
    if seg.style.underlined {
        out.push_str(",\"underlined\":true");
    }
    if seg.style.strikethrough {
        out.push_str(",\"strikethrough\":true");
    }
    if seg.style.obfuscated {
        out.push_str(",\"obfuscated\":true");
    }
    if let Some(ref click) = seg.style.click {
        out.push_str(",\"click_event\":{");
        match click {
            MmClick::RunCommand(cmd) => {
                out.push_str("\"action\":\"run_command\",\"command\":");
                write_json_str(out, cmd);
            }
            MmClick::SuggestCommand(cmd) => {
                out.push_str("\"action\":\"suggest_command\",\"command\":");
                write_json_str(out, cmd);
            }
            MmClick::OpenUrl(url) => {
                out.push_str("\"action\":\"open_url\",\"url\":");
                write_json_str(out, url);
            }
            MmClick::CopyToClipboard(val) => {
                out.push_str("\"action\":\"copy_to_clipboard\",\"value\":");
                write_json_str(out, val);
            }
            MmClick::ChangePage(page) => {
                out.push_str("\"action\":\"change_page\",\"page\":");
                out.push_str(&page.to_string());
            }
        }
        out.push('}');
    }
    if let Some(ref hover) = seg.style.hover {
        match hover {
            MmHover::ShowTextJson(val_json) => {
                out.push_str(",\"hover_event\":{\"action\":\"show_text\",\"value\":");
                out.push_str(val_json);
                out.push('}');
            }
        }
    }
    out.push('}');
}

fn write_json_str(out: &mut String, s: &str) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out.push('"');
}
