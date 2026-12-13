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
        "lookup" | "l" => Some(&["u:", "t:", "r:", "a:", "i:", "e:", "w:", "p:", "#count", "#verbose"]),
        "rollback" | "rb" | "restore" | "rs" => Some(&[
            "u:", "t:", "r:", "a:", "i:", "e:", "w:", "#preview", "#silent", "#verbose",
        ]),
        "purge" => Some(&["t:", "w:", "#optimize"]),
        _ => None,
    }
}
