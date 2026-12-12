# Changelog

## v0.1.5 - 2026-12-12

### Query & Permissions Parity
- Enforce granular `/co lookup` and `/co near` sub-permissions (`coreprotect.lookup.block`, `.container`, `.chat`, `.command`, `.session`, `.kill`, `.item`) when `coreprotect.lookup` is not granted, narrowing implicit lookups to authorized categories, rejecting disallowed explicit `a:` filters, filtering `a:` tab-completions, and exposing the sub-permissions in `plugin.toml`'s `[command-permissions]`.

### Reliability & Memory Safety
- Fix multi-world `ScanJob::step_scan` result capping so global lookups keep the true newest top-`limit` events across overlapping worlds/segments while still early-exiting older segments once `next_segment.max_time < min_kept_time`.
- Abort `/co rollback` and `/co restore` cleanly when a scan hits its safety truncation cap instead of applying a partial/inconsistent state.
- Use chunked WAL frame writes (`WAL_FRAME_CHUNK_EVENTS`) and shrink oversized hot buffers when `/co purge` trims in-memory hot events.

## v0.1.4 - 2026-12-10

- Update BeichenMC dependency to `v0.4.0-mc26.4`, enable `fast-batch` inspect handler muting and item summaries, diff `InventoryChanged` directly, mute untracked worlds, bound hot event buffer & WAL chunk growth, and raise WASM memory limit to 64 MiB.

## v0.1.3 - 2026-12-10

### Reliability & Storage
- Rewrite (or remove when empty) `wal.bcp` after recovering from a torn trailing write or stale already-sealed WAL frames, preventing newly appended WAL events from being stranded behind corrupt tail bytes on a subsequent restart.
- Exclude non-symbol events (`PlayerChat`, `PlayerCommand`, `SignText`, `SessionLogin`, `SessionLogout`) from `symbol_bloom` and `i:`/`e:` symbol matching so `i:air`/`e:air` never falsely matches chat or session rows.

### Memory Safety & Performance
- Replace cloned `SegmentMeta` (and Bloom filter buffers) inside `ScanJob::pending_segments` with lightweight `(world_id, seq)` pairs.
- Add configurable `max-lookup-results` (default `10000`) to bound WASM heap on wide `/co lookup` queries, with pagination truncation indicator (`10000+ results`).
- Bound `Rollback`/`Restore` scan collection and include entity respawns in the `max-rollback-blocks` guard.
- Evict per-player lookup cache on `PlayerQuit`, cap `last_lookup` (32) and `last_undo` (16) caches, and shrink oversized hot buffers after segment compaction or purge.
- Dynamically mute disabled event listeners (`LeavesDecay`, `PortalCreate`, `Explode`, `EntityDeath`, `PlayerDeath`, `AsyncChat`, `PlayerCommandPreprocess`, container/item hooks) via `events::set_listening` on enable and `/co reload`.
- Avoid heap allocation in `GlobalDict::intern_cause` for lowercase cause identifiers on the hot path.

### Query & Command Parity
- Fix potential `i32` subtraction overflow in `SpatialFilter::CubeRadius` using `abs_diff`.
- Reject time ranges (`t:2h-1h`) on `/co purge` and accept `time:` as well as `t:` for the purge summary label.
- Upgrade `/co` tab-completion with context-aware suggestions for `u:`, `w:`, `r:`, `a:`, `t:`, `i:`, `e:`, `/co l <page>`, and `/co tp <world>`.

## v0.1.2

- Harden binary decoders against integer overflow and oversized DEFLATE payloads.
- Switch release WASM profile to thin LTO + stripped debuginfo and update BeichenMC dependency to `v0.3.0-mc26.4`.

## v0.1.1

- Add GitHub Actions test, WASM build, and release workflow.
- Log `AsyncChat` at `Priority::High` before global chat formatters cancel vanilla `PlayerChat`.

## v0.1.0

- Initial release of `beichen-blocklog` (`BCP1` columnar DEFLATE segments, adaptive Bloom indexes, `/co` commands).
