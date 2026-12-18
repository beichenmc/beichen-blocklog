//! Pure tab-completion tables for the BlockLog commands.
//!
//! Kept host-free (like the rest of `blocklog-core`) so alias handling and
//! permission gating are unit-testable without a WASM host. The guest maps
//! each permission node to a host permission check; every suggestion the
//! guest emits must pass through here so typed aliases (`l`, `rb`, `rs`,
//! `i`, `tp`, ...) are discoverable exactly like their canonical names and
//! never offered to a sender who cannot run them.

/// One completable subcommand (canonical name or alias) and the permission
/// node required to run it. `coreprotect.undo` is a pseudo-node: the guest
/// resolves it as "rollback OR restore".
pub struct SubcommandSpec {
    pub name: &'static str,
    pub perm: &'static str,
}

pub const SUBCOMMANDS: &[SubcommandSpec] = &[
    SubcommandSpec { name: "inspect", perm: "coreprotect.inspect" },
    SubcommandSpec { name: "i", perm: "coreprotect.inspect" },
    SubcommandSpec { name: "lookup", perm: "coreprotect.lookup" },
    SubcommandSpec { name: "l", perm: "coreprotect.lookup" },
    SubcommandSpec { name: "rollback", perm: "coreprotect.rollback" },
    SubcommandSpec { name: "rb", perm: "coreprotect.rollback" },
    SubcommandSpec { name: "restore", perm: "coreprotect.restore" },
    SubcommandSpec { name: "rs", perm: "coreprotect.restore" },
    SubcommandSpec { name: "undo", perm: "coreprotect.undo" },
    SubcommandSpec { name: "near", perm: "coreprotect.lookup" },
    SubcommandSpec { name: "purge", perm: "coreprotect.purge" },
    SubcommandSpec { name: "compact", perm: "coreprotect.purge" },
    SubcommandSpec { name: "status", perm: "coreprotect.status" },
    SubcommandSpec { name: "version", perm: "coreprotect.status" },
    SubcommandSpec { name: "reload", perm: "coreprotect.reload" },
    SubcommandSpec { name: "teleport", perm: "coreprotect.teleport" },
    SubcommandSpec { name: "tp", perm: "coreprotect.teleport" },
    SubcommandSpec { name: "help", perm: "coreprotect.help" },
    SubcommandSpec { name: "h", perm: "coreprotect.help" },
];

/// Root-level suggestions for `prefix` (ASCII case-insensitive, Unicode-safe:
/// compared with `str::starts_with`, never byte-sliced). Only subcommands
/// whose permission node passes `is_allowed` are offered. The `undo`
/// pseudo-node is resolved here as rollback OR restore, so callers passing
/// raw per-node checks still offer `undo` exactly to senders who can run it
/// (the guest additionally resolves it in its own callback).
pub fn root_suggestions(prefix: &str, is_allowed: impl Fn(&str) -> bool) -> Vec<String> {
    let prefix_lc = prefix.to_ascii_lowercase();
    SUBCOMMANDS
        .iter()
        .filter(|s| {
            s.name.starts_with(&prefix_lc)
                && (is_allowed(s.perm)
                    || (s.perm == "coreprotect.undo"
                        && (is_allowed("coreprotect.rollback")
                            || is_allowed("coreprotect.restore"))))
        })
        .map(|s| s.name.to_string())
        .collect()
}

/// Permission node required for a typed subcommand or alias
/// (case-insensitive). `None` for unknown subcommands.
pub fn subcommand_permission(sub: &str) -> Option<&'static str> {
    let sub_lc = sub.to_ascii_lowercase();
    SUBCOMMANDS
        .iter()
        .find(|s| s.name == sub_lc)
        .map(|s| s.perm)
}

/// Static `key:` parameter candidates offered after a query subcommand.
/// Dynamic `key:value` completions (players, worlds, symbols) are layered
/// on top by the guest; these keys need no store access.
pub fn param_keys_for(sub: &str) -> Option<&'static [&'static str]> {
    match sub.to_ascii_lowercase().as_str() {
        "lookup" | "l" => Some(&[
            "u:", "t:", "r:", "a:", "b:", "i:", "e:", "w:", "p:", "#count", "#verbose", "#global",
        ]),
        "rollback" | "rb" | "restore" | "rs" => Some(&[
            "u:", "t:", "r:", "a:", "b:", "i:", "e:", "w:", "#preview", "#silent", "#verbose",
        ]),
        "purge" => Some(&["t:", "w:", "#optimize"]),
        _ => None,
    }
}

/// Long-form parameter aliases accepted alongside the short `key:` shorthands.
pub fn long_param_keys_for(sub: &str) -> &'static [&'static str] {
    match sub.to_ascii_lowercase().as_str() {
        "lookup" | "l" => &[
            "user:", "time:", "radius:", "action:", "block:", "include:", "exclude:", "world:",
            "page:",
        ],
        "rollback" | "rb" | "restore" | "rs" => &[
            "user:", "time:", "radius:", "action:", "block:", "include:", "exclude:", "world:",
        ],
        "purge" => &["time:", "world:"],
        _ => &[],
    }
}

/// Parameter-key completions for `cur` (lowercase prefix). Offers concise short
/// keys when `cur` is empty and additionally matches long-form aliases when the
/// user types a non-empty prefix such as `ti` (`time:`), `ac` (`action:`),
/// `in` (`include:`), `bl` (`block:`), `ra` (`radius:`), or `ex` (`exclude:`).
pub fn param_key_suggestions(sub: &str, cur: &str) -> Vec<String> {
    let cur_lc = cur.to_ascii_lowercase();
    let mut out: Vec<String> = param_keys_for(sub)
        .unwrap_or(&[])
        .iter()
        .filter(|k| k.starts_with(&cur_lc))
        .map(|k| (*k).to_string())
        .collect();
    if !cur_lc.is_empty() {
        for long_key in long_param_keys_for(sub) {
            if long_key.starts_with(&cur_lc) && !out.iter().any(|k| k == long_key) {
                out.push((*long_key).to_string());
            }
        }
    }
    out
}
