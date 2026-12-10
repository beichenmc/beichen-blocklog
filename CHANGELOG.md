# Changelog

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
