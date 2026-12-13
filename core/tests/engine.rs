use blocklog_core::config::BlockLogConfig;
use blocklog_core::dict::AIR_SYMBOL_ID;
use blocklog_core::model::ActionKind;
use blocklog_core::query::{
    LookupQuery, QueryMode, QueryOrigin, SpatialFilter, parse_duration_secs, parse_query,
};
use blocklog_core::rollback_log::RollbackLedger;
use blocklog_core::segment::{
    decode_segment, decode_wal_tolerant, encode_wal_frame, parse_wal_file_name, segment_path,
    wal_path,
};
use blocklog_core::complete::{param_keys_for, root_suggestions, subcommand_permission};
use blocklog_core::store::{
    BlockLogStore, FileBackend, MAINTENANCE_ENCODE_BUDGET_BYTES, MAINTENANCE_PURGE_HOT_CHUNK_EVENTS,
    MAINTENANCE_PURGE_SEGMENTS_PER_STEP, MAINTENANCE_SEAL_CHUNK_EVENTS,
    MAINTENANCE_WAL_CHUNK_EVENTS, MaintenanceStep, MemFileBackend,
};
use uuid::Uuid;

#[test]
fn round_trip_wal_crash_recovery_and_segment_compaction() {
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig {
        segment_target_events: 256,
        ..Default::default()
    };

    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let w_overworld = store.dict.intern_world("minecraft:overworld", "world");
    let alice_uuid = Uuid::from_u128(0x1111_2222_3333_4444_5555_6666_7777_8888);
    let alice = store.dict.intern_player(alice_uuid, "Alice", 1_700_000_000, true);
    let tnt = store.dict.intern_cause("#tnt");
    let stone = store.dict.intern_symbol("minecraft:stone");
    let chest = store.dict.intern_symbol("minecraft:chest[facing=north]");
    let diamond = store.dict.intern_symbol("minecraft:diamond");
    let zombie = store.dict.intern_symbol("minecraft:zombie");
    let sword = store.dict.intern_symbol("minecraft:player_attack");

    store.record(w_overworld, 1_700_000_001, alice, 10, 64, -5, ActionKind::BlockBreak, stone, AIR_SYMBOL_ID, 0, String::new());
    store.record(w_overworld, 1_700_000_002, alice, 10, 64, -5, ActionKind::BlockPlace, AIR_SYMBOL_ID, chest, 0, String::new());
    store.record(w_overworld, 1_700_000_003, alice, 10, 64, -5, ActionKind::ContainerAdd, chest, diamond, 16, String::new());
    store.record(w_overworld, 1_700_000_004, tnt, 12, 64, -5, ActionKind::BlockExplode, stone, AIR_SYMBOL_ID, 0, String::new());
    store.record(w_overworld, 1_700_000_005, alice, 15, 65, -2, ActionKind::EntityKill, zombie, sword, 0, String::new());
    store.record(w_overworld, 1_700_000_006, alice, 15, 65, -2, ActionKind::PlayerChat, 0, 0, 0, "hello <world>".into());
    store.record(w_overworld, 1_700_000_007, alice, 15, 65, -2, ActionKind::PlayerCommand, 0, 0, 0, "/co status".into());
    store.record(w_overworld, 1_700_000_008, alice, 15, 65, -2, ActionKind::SignText, 0, 0, 0, "Line 1\nLine 2".into());

    store.flush_wal(&mut backend).unwrap();

    // Simulate a torn trailing write at the end of wal.bcp (crash mid-append).
    backend.append_file(&wal_path(w_overworld), b"BCPW\x99\x00\x00\x00corrupt").unwrap();
    let recovered = decode_wal_tolerant(&backend.read_file(&wal_path(w_overworld)).unwrap());
    assert_eq!(recovered.len(), 8);

    // Reopen from scratch — all 8 events survive WAL replay!
    let mut reopened = BlockLogStore::open(&backend, cfg.clone());
    assert_eq!(reopened.stats().total_events, 8);

    // Seal into an immutable compressed .bcp segment and reopen again.
    let meta = reopened.seal_world(&mut backend, w_overworld).unwrap().unwrap();
    assert_eq!(meta.event_count, 8);
    let seg_bytes = backend.read_file(&meta.file_path()).unwrap();
    let (_, decoded) = decode_segment(&seg_bytes).unwrap();
    assert_eq!(decoded.len(), 8);
    assert_eq!(decoded[2].kind, ActionKind::ContainerAdd);
    assert_eq!(decoded[2].amount, 16);
    assert_eq!(decoded[5].text, "hello <world>");
    assert_eq!(decoded[7].text, "Line 1\nLine 2");

    // Verify player rename history works in actor lookups.
    reopened.dict.intern_player(alice_uuid, "AliceRenamed", 1_700_000_100, true);
    assert_eq!(reopened.dict.find_actors("Alice"), vec![alice]);
    assert_eq!(reopened.dict.find_actors("AliceRenamed"), vec![alice]);

    // Inspect exact block (10, 64, -5).
    let inspect = reopened.query_sync(&backend, LookupQuery::inspect_block(w_overworld, 10, 64, -5, false));
    assert_eq!(inspect.matches.len(), 3);
    assert_eq!(inspect.matches[0].kind, ActionKind::ContainerAdd);
    assert_eq!(inspect.matches[0].amount, 16);
    assert_eq!(inspect.matches[1].kind, ActionKind::BlockPlace);
    assert_eq!(inspect.matches[2].kind, ActionKind::BlockBreak);

    // Make sure encode_wal_frame on empty is empty.
    assert!(encode_wal_frame(&[]).is_empty());
}

#[test]
fn bloom_pruning_skips_distant_segments_and_purge_drops_segments_o1() {
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig::default();
    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let bob = store.dict.intern_cause("Bob");
    let stone = store.dict.intern_symbol("minecraft:stone");

    // Create 12 distinct segments in far-apart chunks with increasing timestamps.
    for seg_i in 0..12 {
        let base_x = seg_i * 512;
        let base_t = 1_700_000_000 + i64::from(seg_i) * 3_600;
        for j in 0..100 {
            store.record(
                wid,
                base_t + j,
                bob,
                base_x + (j as i32 % 16),
                64,
                0,
                ActionKind::BlockBreak,
                stone,
                AIR_SYMBOL_ID,
                0,
                String::new(),
            );
        }
        store.seal_world(&mut backend, wid).unwrap();
    }

    assert_eq!(store.stats().segment_count, 12);

    // Inspect a block in segment 0 — Bloom + bbox must prune all 11 other segments!
    let job = store.query_sync(&backend, LookupQuery::inspect_block(wid, 5, 64, 0, false));
    assert_eq!(job.pruned_segments, 11, "expected 11/12 segments pruned");
    assert_eq!(job.scanned_segments, 1);
    assert!(!job.matches.is_empty());

    // Purge segments strictly older than seg 6 (6 whole segments dropped O(1)).
    let cutoff = 1_700_000_000 + 6 * 3_600;
    let rep = store.purge(&mut backend, cutoff, Some(wid), false).unwrap();
    assert_eq!(rep.segments_dropped, 6);
    assert_eq!(rep.events_removed, 600);
    assert!(rep.bytes_freed > 0);
    assert_eq!(store.stats().segment_count, 6);
}

#[test]
fn rollback_ledger_coalesce_split_and_roundtrip() {
    let mut rb = RollbackLedger::new();
    rb.mark_many(&[1, 2, 3, 4, 5, 10, 11, 12]);
    assert_eq!(rb.range_count(), 2);
    assert_eq!(rb.rolled_back_count(), 8);
    assert!(rb.is_rolled_back(3));
    assert!(!rb.is_rolled_back(6));

    // Restore middle IDs -> splits (1..=5) into (1..=2) and (5..=5).
    rb.clear_many(&[3, 4, 10]);
    assert!(rb.is_rolled_back(2));
    assert!(!rb.is_rolled_back(3));
    assert!(!rb.is_rolled_back(4));
    assert!(rb.is_rolled_back(5));
    assert!(!rb.is_rolled_back(10));
    assert!(rb.is_rolled_back(11));

    let enc = rb.encode();
    let dec = RollbackLedger::decode(&enc).unwrap();
    assert_eq!(dec.rolled_back_count(), 5);
    assert!(dec.is_rolled_back(12));
    assert!(!dec.is_rolled_back(3));
}

#[test]
fn query_parser_and_ephemeral_world_filtering() {
    let cfg = BlockLogConfig::default();
    assert!(cfg.is_world_tracked("minecraft:overworld", "world"));
    assert!(cfg.is_world_tracked("minecraft:the_nether", "world_nether"));
    assert!(cfg.is_world_tracked("uhcmundo:lobby", "uhcmundo_lobby"));
    assert!(!cfg.is_world_tracked("beichen:uhc_17", "uhc_17"));
    assert!(!cfg.is_world_tracked("beichen:arena_03", "arena_03"));
    assert!(!cfg.is_world_tracked("beichen:meetup_9", "meetup_9"));

    assert_eq!(parse_duration_secs("30s").unwrap(), 30);
    assert_eq!(parse_duration_secs("1.5h").unwrap(), 5400);
    assert_eq!(parse_duration_secs("1w2d3h4m5s").unwrap(), 604800 + 172800 + 10800 + 240 + 5);

    let mut store = BlockLogStore::open(&MemFileBackend::default(), cfg.clone());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let _alice = store.dict.intern_cause("Alice");
    let _stone = store.dict.intern_symbol("minecraft:stone");
    let _oak = store.dict.intern_symbol("minecraft:oak_stairs[facing=north]");

    let origin = QueryOrigin { world_id: Some(wid), x: 100, y: 64, z: -50 };
    let args: Vec<String> = ["u:Alice", "t:2h-1h", "r:25", "a:+block,-container", "i:oak_stairs", "#preview"]
        .iter()
        .map(|s| (*s).to_string())
        .collect();
    let now = 1_700_010_000;
    let q = parse_query(&args, Some(&origin), &store.dict, &cfg, now, QueryMode::Rollback).unwrap();
    assert_eq!(q.time_from, Some(now - 7200));
    assert_eq!(q.time_to, Some(now - 3600));
    assert!(q.preview);
    assert_eq!(q.include_actors.len(), 1);
    assert_eq!(q.include_symbols.len(), 1);
}

#[test]
fn benchmark_100k_realistic_minecraft_events_compression_density() {
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig::default(); // 65,536 events/segment, deflate level 6
    let mut store = BlockLogStore::open(&backend, cfg);
    let wid = store.dict.intern_world("minecraft:overworld", "world");

    let players: Vec<u32> = (0..25)
        .map(|i| {
            store.dict.intern_player(
                Uuid::from_u128(1000 + i as u128),
                &format!("Player{i:02}"),
                1_700_000_000,
                true,
            )
        })
        .collect();
    let tnt = store.dict.intern_cause("#tnt");

    let blocks: Vec<u32> = [
        "minecraft:stone",
        "minecraft:deepslate",
        "minecraft:cobblestone",
        "minecraft:dirt",
        "minecraft:oak_planks",
        "minecraft:oak_log[axis=y]",
        "minecraft:iron_ore",
        "minecraft:coal_ore",
        "minecraft:torch",
        "minecraft:glass",
        "minecraft:oak_stairs[facing=north,half=bottom]",
        "minecraft:chest[facing=east]",
    ]
    .iter()
    .map(|s| store.dict.intern_symbol(s))
    .collect();
    let diamond = store.dict.intern_symbol("minecraft:diamond");

    // Simulate 100,000 realistic mixed events:
    // - 55% strip-mining / cave mining bursts (correlated positions & blocks)
    // - 25% building / placing structures
    // - 15% TNT explosion craters
    // - 3% container looting
    // - 2% chat/commands
    let mut t = 1_700_000_000i64;
    let total_events = 100_000usize;
    let mut px = 0i32;
    let mut pz = 0i32;

    for i in 0..total_events {
        if i % 4 == 0 {
            t += 1;
        }
        let actor = players[(i / 64) % players.len()];
        let bucket = i % 100;
        if bucket < 55 {
            // Strip mining 1x2 tunnel.
            px += (i % 2) as i32;
            let py = 12 + ((i % 2) as i32);
            if i % 1024 == 0 {
                pz += 3;
                px = 0;
            }
            let blk = if i % 17 == 0 { blocks[6] } else if i % 9 == 0 { blocks[1] } else { blocks[0] };
            store.record(wid, t, actor, px, py, pz, ActionKind::BlockBreak, blk, AIR_SYMBOL_ID, 0, String::new());
        } else if bucket < 80 {
            // Building wall / floor.
            let bx = 500 + ((i % 32) as i32);
            let by = 64 + (((i / 32) % 8) as i32);
            let bz = -200 + (((i / 256) % 32) as i32);
            let blk = blocks[4 + (i % 4)];
            store.record(wid, t, actor, bx, by, bz, ActionKind::BlockPlace, AIR_SYMBOL_ID, blk, 0, String::new());
        } else if bucket < 95 {
            // TNT crater.
            let ex = -300 + ((i % 7) as i32);
            let ey = 62 + (((i / 7) % 5) as i32);
            let ez = 300 + (((i / 35) % 7) as i32);
            store.record(wid, t, tnt, ex, ey, ez, ActionKind::BlockExplode, blocks[3], AIR_SYMBOL_ID, 0, String::new());
        } else if bucket < 98 {
            store.record(wid, t, actor, 505, 65, -195, ActionKind::ContainerRemove, blocks[11], diamond, ((i % 8) + 1) as u32, String::new());
        } else {
            store.record(wid, t, actor, 505, 65, -195, ActionKind::PlayerChat, 0, 0, 0, format!("gg nice fight #{i}"));
        }

        store.maybe_seal_one(&mut backend).unwrap();
    }
    store.seal_world(&mut backend, wid).unwrap();

    let stats = store.stats();
    let actual_disk_bytes = backend.total_bytes();
    let bpe = actual_disk_bytes as f64 / total_events as f64;
    println!(
        "[BCP1 BENCH] 100,000 mixed MC events -> {} bytes ({:.2} bytes/event, {} segments, ratio vs 150B SQLite = {:.1}x smaller)",
        actual_disk_bytes,
        bpe,
        stats.segment_count,
        150.0 / bpe
    );
    assert_eq!(stats.total_events, total_events as u64);
    assert!(bpe < 10.0, "expected <10 B/event, got {bpe:.2} B/event");
}

#[test]
fn benchmark_100k_chaotic_50_player_interleaved_density() {
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig::default();
    let mut store = BlockLogStore::open(&backend, cfg);
    let wid = store.dict.intern_world("minecraft:overworld", "world");

    let players: Vec<u32> = (0..50)
        .map(|i| {
            store.dict.intern_player(
                Uuid::from_u128(5000 + i as u128),
                &format!("SurvivalPlayer_{i:02}"),
                1_700_000_000,
                true,
            )
        })
        .collect();
    let blocks: Vec<u32> = [
        "minecraft:stone",
        "minecraft:deepslate",
        "minecraft:dirt",
        "minecraft:grass_block[snowy=false]",
        "minecraft:cobblestone",
        "minecraft:oak_planks",
        "minecraft:spruce_log[axis=y]",
        "minecraft:sand",
        "minecraft:gravel",
        "minecraft:iron_ore",
        "minecraft:coal_ore",
        "minecraft:diamond_ore",
        "minecraft:oak_stairs[facing=north,half=bottom]",
        "minecraft:oak_stairs[facing=east,half=bottom]",
        "minecraft:torch",
        "minecraft:glass_pane[north=true,south=true]",
        "minecraft:chest[facing=south]",
        "minecraft:water[level=0]",
    ]
    .iter()
    .map(|s| store.dict.intern_symbol(s))
    .collect();

    // Track 50 independent players walking/mining/building around 50 distant bases in [-2000, 2000],
    // interleaved round-robin / pseudo-randomly EVERY SINGLE EVENT (worst case for delta coding!).
    let mut pos: Vec<(i32, i32, i32)> = (0..50)
        .map(|i| ((i * 197 % 4000) - 2000, 12 + (i * 7 % 70), (i * 313 % 4000) - 2000))
        .collect();

    let mut rng: u64 = 0xDEAD_BEEF_CAFE_BABEu64;
    let mut next_u64 = || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };

    let mut t = 1_700_000_000i64;
    let total_events = 100_000usize;
    for i in 0..total_events {
        if i % 8 == 0 {
            t += 1;
        }
        let r = next_u64();
        let pidx = (r as usize) % players.len();
        let actor = players[pidx];
        let (x, y, z) = &mut pos[pidx];
        *x += ((r >> 8) % 3) as i32 - 1;
        *y = (*y + (((r >> 12) % 3) as i32 - 1)).clamp(-60, 200);
        *z += ((r >> 16) % 3) as i32 - 1;

        let blk = blocks[((r >> 20) as usize) % blocks.len()];
        let kind = match (r >> 28) % 20 {
            0..=9 => ActionKind::BlockBreak,
            10..=16 => ActionKind::BlockPlace,
            17 => ActionKind::BlockInteract,
            18 => ActionKind::ContainerRemove,
            _ => ActionKind::PlayerChat,
        };
        match kind {
            ActionKind::BlockPlace => {
                store.record(wid, t, actor, *x, *y, *z, kind, AIR_SYMBOL_ID, blk, 0, String::new());
            }
            ActionKind::ContainerRemove => {
                store.record(wid, t, actor, *x, *y, *z, kind, blocks[16], blk, (((r >> 36) % 64) + 1) as u32, String::new());
            }
            ActionKind::PlayerChat => {
                store.record(wid, t, actor, *x, *y, *z, kind, 0, 0, 0, format!("msg {} at {},{}", r & 0xFFFF, *x, *z));
            }
            _ => {
                store.record(wid, t, actor, *x, *y, *z, kind, blk, AIR_SYMBOL_ID, 0, String::new());
            }
        }
        store.maybe_seal_one(&mut backend).unwrap();
    }
    store.seal_world(&mut backend, wid).unwrap();

    let actual_disk_bytes = backend.total_bytes();
    let bpe = actual_disk_bytes as f64 / total_events as f64;
    println!(
        "[BCP1 BENCH CHAOTIC 50p] 100,000 interleaved 50-player events -> {} bytes ({:.2} bytes/event, ratio vs 150B SQLite = {:.1}x smaller)",
        actual_disk_bytes,
        bpe,
        150.0 / bpe
    );
    assert!(bpe < 14.0, "expected <14 B/event even for chaotic 50-player interleaved stream, got {bpe:.2}");
}

#[test]
fn wal_replay_deduplicates_already_sealed_events_after_crash_mid_seal() {
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig::default();
    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let alice = store.dict.intern_cause("Alice");
    let stone = store.dict.intern_symbol("minecraft:stone");

    for i in 0..5 {
        store.record(
            wid,
            1_700_000_000 + i,
            alice,
            i as i32,
            64,
            0,
            ActionKind::BlockBreak,
            stone,
            AIR_SYMBOL_ID,
            0,
            String::new(),
        );
    }
    store.flush_wal(&mut backend).unwrap();
    // Save a copy of the WAL as if `remove_file(wal.bcp)` never completed after `seal_world`.
    let stale_wal = backend.read_file(&wal_path(wid)).unwrap();
    store.seal_world(&mut backend, wid).unwrap();

    // Record 2 new events after the seal and flush them, then prepend the stale WAL.
    for i in 5..7 {
        store.record(
            wid,
            1_700_000_000 + i,
            alice,
            i as i32,
            64,
            0,
            ActionKind::BlockBreak,
            stone,
            AIR_SYMBOL_ID,
            0,
            String::new(),
        );
    }
    store.flush_wal(&mut backend).unwrap();
    let new_wal = backend.read_file(&wal_path(wid)).unwrap();
    let mut combined_wal = stale_wal;
    combined_wal.extend_from_slice(&new_wal);
    backend.write_file(&wal_path(wid), combined_wal).unwrap();

    // Reopening must replay ONLY the 2 unsealed events, not duplicate the 5 sealed ones.
    let reopened = BlockLogStore::open(&backend, cfg);
    let stats = reopened.stats();
    assert_eq!(stats.total_events, 7);
    assert_eq!(stats.hot_events, 2);
}

#[test]
fn decoders_reject_corrupted_and_oversized_headers_without_panicking() {
    use blocklog_core::bloom::AdaptiveBloom;
    use blocklog_core::dict::GlobalDict;

    // RollbackLedger with huge count (would overflow 9 + count * 16 on 32-bit targets).
    let mut bad_rb = Vec::new();
    bad_rb.extend_from_slice(b"BCPR");
    bad_rb.push(1);
    bad_rb.extend_from_slice(&0x1000_0001u32.to_le_bytes());
    let crc = crc32fast::hash(&bad_rb);
    bad_rb.extend_from_slice(&crc.to_le_bytes());
    assert!(RollbackLedger::decode(&bad_rb).is_err());

    // Bloom with truncated payload.
    let mut c = 0usize;
    assert!(AdaptiveBloom::decode(&[4, 0xFF, 0xFF, 0x00], &mut c).is_err());

    // Dict with huge string length.
    let mut bad_dict = Vec::new();
    bad_dict.extend_from_slice(b"BCPD");
    bad_dict.push(1);
    bad_dict.extend_from_slice(&1u32.to_le_bytes()); // 1 world
    bad_dict.extend_from_slice(&u32::MAX.to_le_bytes()); // impossible string len
    let crc = crc32fast::hash(&bad_dict);
    bad_dict.extend_from_slice(&crc.to_le_bytes());
    assert!(GlobalDict::decode(&bad_dict).is_err());

    // Segment with mismatched/huge event_count in header must fail before allocating.
    let mut backend = MemFileBackend::default();
    let mut store = BlockLogStore::open(&backend, BlockLogConfig::default());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let alice = store.dict.intern_cause("Alice");
    let stone = store.dict.intern_symbol("minecraft:stone");
    store.record(wid, 1_700_000_000, alice, 0, 64, 0, ActionKind::BlockBreak, stone, AIR_SYMBOL_ID, 0, String::new());
    let meta = store.seal_world(&mut backend, wid).unwrap().unwrap();
    let mut bytes = backend.read_file(&meta.file_path()).unwrap();
    // Corrupt event_count (at offset 6 + 6 = 12) to u32::MAX and recompute CRC.
    bytes[12..16].copy_from_slice(&u32::MAX.to_le_bytes());
    let body_len = bytes.len() - 4;
    let new_crc = crc32fast::hash(&bytes[..body_len]);
    bytes[body_len..].copy_from_slice(&new_crc.to_le_bytes());
    assert!(decode_segment(&bytes).is_err());
}

#[test]
fn wal_rewrites_cleanly_after_torn_tail_so_subsequent_appends_survive_restart() {
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig::default();
    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let alice = store.dict.intern_cause("Alice");
    let stone = store.dict.intern_symbol("minecraft:stone");

    // 1. Write 3 events and flush to WAL.
    for i in 0..3 {
        store.record(wid, 1_700_000_000 + i, alice, i as i32, 64, 0, ActionKind::BlockBreak, stone, AIR_SYMBOL_ID, 0, String::new());
    }
    store.flush_wal(&mut backend).unwrap();

    // 2. Simulate crash leaving torn bytes at the end of wal.bcp.
    backend.append_file(&wal_path(wid), b"BCPW\x50\x00\x00\x00torn_tail").unwrap();

    // 3. Reopen, record 2 more events, and flush WAL (must rewrite, not append behind torn tail).
    let mut reopened = BlockLogStore::open(&backend, cfg.clone());
    assert_eq!(reopened.stats().total_events, 3);
    for i in 3..5 {
        reopened.record(wid, 1_700_000_000 + i, alice, i as i32, 64, 0, ActionKind::BlockBreak, stone, AIR_SYMBOL_ID, 0, String::new());
    }
    reopened.flush_wal(&mut backend).unwrap();

    // 4. Reopen a second time — all 5 events must survive!
    let reopened2 = BlockLogStore::open(&backend, cfg.clone());
    assert_eq!(reopened2.stats().total_events, 5);
    assert_eq!(reopened2.stats().hot_events, 5);

    // 5. Stale WAL containing only already-sealed events must be removed on next flush_wal.
    // The active WAL after the rewrite above is a rotated generation
    // (wal_<seq>.bcp), not necessarily the legacy wal.bcp path.
    let active_wal_name = backend
        .list_files(&format!("w/{wid}"))
        .into_iter()
        .find(|n| parse_wal_file_name(n).is_some())
        .expect("active WAL generation present after rewrite");
    let stale_wal = backend
        .read_file(&format!("w/{wid}/{active_wal_name}"))
        .unwrap();
    let mut store3 = reopened2;
    store3.seal_world(&mut backend, wid).unwrap();
    backend.write_file(&wal_path(wid), stale_wal).unwrap();
    let mut store4 = BlockLogStore::open(&backend, cfg);
    assert_eq!(store4.stats().total_events, 5);
    assert_eq!(store4.stats().hot_events, 0);
    store4.flush_wal(&mut backend).unwrap();
    assert!(backend.read_file(&wal_path(wid)).is_none());
}

#[test]
fn lookup_result_cap_sets_truncated_flag_and_bounds_memory() {
    use blocklog_core::format::format_page_with_cap;

    let mut backend = MemFileBackend::default();
    let mut cfg = BlockLogConfig::default();
    cfg.max_lookup_results = 100;
    cfg.clamp();

    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let alice = store.dict.intern_cause("Alice");
    let stone = store.dict.intern_symbol("minecraft:stone");

    // 250 events split across 2 sealed segments + hot tail.
    for i in 0..250 {
        store.record(
            wid,
            1_700_000_000 + i,
            alice,
            i as i32,
            64,
            0,
            ActionKind::BlockBreak,
            stone,
            AIR_SYMBOL_ID,
            0,
            String::new(),
        );
        if i == 99 || i == 199 {
            store.seal_world(&mut backend, wid).unwrap();
        }
    }

    let now = 1_700_001_000;
    let args: Vec<String> = ["t:1h", "r:#global"].iter().map(|s| (*s).to_string()).collect();
    let q = parse_query(&args, None, &store.dict, &cfg, now, QueryMode::Lookup).unwrap();
    assert_eq!(q.limit, Some(100));

    let job = store.query_sync(&backend, q);
    assert_eq!(job.matches.len(), 100);
    assert!(job.truncated);
    // Newest events first.
    assert_eq!(job.matches[0].time_sec, 1_700_000_249);

    let page = format_page_with_cap("Lookup", &job.matches, 1, 7, now, true, "/co l", job.truncated);
    assert!(page.last().unwrap().contains("100+ results"));

    // `#count` must NOT cap and must count all 250 events without storing ResolvedEvents.
    let count_args: Vec<String> = ["t:1h", "r:#global", "#count"]
        .iter()
        .map(|s| (*s).to_string())
        .collect();
    let q_count = parse_query(&count_args, None, &store.dict, &cfg, now, QueryMode::Lookup).unwrap();
    assert_eq!(q_count.limit, None);
    let count_job = store.query_sync(&backend, q_count);
    assert_eq!(count_job.total_matched, 250);
    assert!(count_job.matches.is_empty());
    assert!(!count_job.truncated);
}

#[test]
fn cube_radius_extreme_coords_and_symbol_filter_excludes_chat_events() {
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig::default();
    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let alice = store.dict.intern_cause("Alice");
    let tnt1 = store.dict.intern_cause("#tnt");
    let tnt2 = store.dict.intern_cause("#TNT");
    assert_eq!(tnt1, tnt2);
    let stone = store.dict.intern_symbol("minecraft:stone");

    let now = 1_700_001_000;
    // Event at extreme negative coordinate + chat event at origin.
    store.record(wid, now - 10, alice, i32::MIN + 5, 64, 0, ActionKind::BlockBreak, stone, AIR_SYMBOL_ID, 0, String::new());
    store.record(wid, now - 5, alice, 0, 64, 0, ActionKind::PlayerChat, 0, 0, 0, "hello".into());
    store.record(wid, now - 4, alice, 0, 64, 0, ActionKind::SessionLogin, 0, 0, 0, String::new());
    store.seal_world(&mut backend, wid).unwrap();

    // CubeRadius at extreme positive coordinate must not overflow i32 subtraction.
    let origin = QueryOrigin { world_id: Some(wid), x: i32::MAX - 5, y: 64, z: 0 };
    let args: Vec<String> = ["t:1h", "r:10"].iter().map(|s| (*s).to_string()).collect();
    let q = parse_query(&args, Some(&origin), &store.dict, &cfg, now, QueryMode::Lookup).unwrap();
    let job = store.query_sync(&backend, q);
    assert!(job.matches.is_empty());

    // `i:air` must NOT match PlayerChat or SessionLogin (which carry no symbols).
    let air_args: Vec<String> = ["t:1h", "r:#global", "i:air"]
        .iter()
        .map(|s| (*s).to_string())
        .collect();
    let q_air = parse_query(&air_args, None, &store.dict, &cfg, now, QueryMode::Lookup).unwrap();
    let air_job = store.query_sync(&backend, q_air);
    assert_eq!(air_job.matches.len(), 1);
    assert_eq!(air_job.matches[0].kind, ActionKind::BlockBreak);

    // `e:air` must NOT exclude PlayerChat.
    let ex_air_args: Vec<String> = ["t:1h", "r:#global", "a:chat", "e:air"]
        .iter()
        .map(|s| (*s).to_string())
        .collect();
    let q_ex = parse_query(&ex_air_args, None, &store.dict, &cfg, now, QueryMode::Lookup).unwrap();
    let ex_job = store.query_sync(&backend, q_ex);
    assert_eq!(ex_job.matches.len(), 1);
    assert_eq!(ex_job.matches[0].kind, ActionKind::PlayerChat);

    // Purge must reject time ranges (`t:2h-1h`).
    let bad_purge: Vec<String> = ["t:2h-1h"].iter().map(|s| (*s).to_string()).collect();
    assert!(parse_query(&bad_purge, None, &store.dict, &cfg, now, QueryMode::Purge).is_err());
    let good_purge: Vec<String> = ["t:30d"].iter().map(|s| (*s).to_string()).collect();
    assert!(parse_query(&good_purge, None, &store.dict, &cfg, now, QueryMode::Purge).is_ok());
}

#[test]
fn chunked_wal_flush_and_rewrite_roundtrip_burst() {
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig::default();
    assert_eq!(cfg.segment_target_events, 16_384);

    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let tnt = store.dict.intern_cause("#tnt");
    let stone = store.dict.intern_symbol("minecraft:stone");

    // Record 10,000 events (> 2 WAL chunks of 4,096) in one burst before flushing.
    let burst = 10_000usize;
    for i in 0..burst {
        store.record(
            wid,
            1_700_000_000 + (i as i64 / 100),
            tnt,
            (i % 64) as i32,
            64,
            (i / 64) as i32,
            ActionKind::BlockExplode,
            stone,
            AIR_SYMBOL_ID,
            0,
            String::new(),
        );
    }
    assert_eq!(store.flush_wal(&mut backend).unwrap(), burst);

    // Append trailing garbage so reopen triggers the chunked `wal_needs_rewrite` path.
    backend.append_file(&wal_path(wid), b"BCPW\xff\x00\x00\x00torn").unwrap();
    let mut reopened = BlockLogStore::open(&backend, cfg.clone());
    assert_eq!(reopened.stats().hot_events, burst);
    reopened.record(wid, 1_700_000_999, tnt, 0, 64, 0, ActionKind::BlockExplode, stone, AIR_SYMBOL_ID, 0, String::new());
    assert_eq!(reopened.flush_wal(&mut backend).unwrap(), 1);

    let reopened2 = BlockLogStore::open(&backend, cfg);
    assert_eq!(reopened2.stats().hot_events, burst + 1);
}

// ---------------------------------------------------------------------------
// Bounded maintenance (T01/T02): chunked sealing/WAL/encode never does a
// whole buffer in one step, at the live 65,536-event segment target, with
// loaded history. Assertions are on deterministic work units per step, not
// wall time (see the ignored bench at the bottom for timing measurement).
// ---------------------------------------------------------------------------

fn drive_until_sealed_chunk<B: FileBackend>(
    store: &mut BlockLogStore,
    backend: &mut B,
) -> MaintenanceStep {
    for _ in 0..10_000 {
        let step = store.step_maintenance(backend, true).unwrap();
        if matches!(step, MaintenanceStep::SegmentSealed { .. }) {
            return step;
        }
        assert_ne!(step, MaintenanceStep::Idle, "idle before any chunk sealed");
    }
    panic!("no segment chunk sealed within step budget");
}

fn drive_idle<B: FileBackend>(store: &mut BlockLogStore, backend: &mut B) {
    for _ in 0..100_000 {
        if store.step_maintenance(backend, true).unwrap() == MaintenanceStep::Idle {
            return;
        }
    }
    panic!("maintenance never went idle");
}

fn count_all<B: FileBackend>(store: &BlockLogStore, backend: &B, dict_worlds_time: i64) -> u64 {
    let args: Vec<String> = ["t:3650d", "r:#global", "#count"]
        .iter()
        .map(|s| (*s).to_string())
        .collect();
    let q = parse_query(
        &args,
        None,
        &store.dict,
        &store.config,
        dict_worlds_time,
        QueryMode::Lookup,
    )
    .unwrap();
    store.query_sync(backend, q).total_matched
}

#[test]
fn chunked_seal_at_live_target_preserves_order_and_mid_session_visibility() {
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig {
        segment_target_events: 65_536,
        ..Default::default()
    };
    assert_eq!(cfg.segment_target_events, 65_536);
    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let alice = store.dict.intern_cause("Alice");
    let stone = store.dict.intern_symbol("minecraft:stone");
    let base_t = 1_700_000_000i64;
    for i in 0..65_536i32 {
        store.record(
            wid,
            base_t + i64::from(i),
            alice,
            i,
            64,
            0,
            ActionKind::BlockBreak,
            stone,
            AIR_SYMBOL_ID,
            0,
            String::new(),
        );
    }

    // First sealed chunk: bounded, and the unsealed remainder stays visible
    // exactly once to queries (no miss, no double count).
    let first = drive_until_sealed_chunk(&mut store, &mut backend);
    let MaintenanceStep::SegmentSealed { events, world_id, .. } = first else {
        panic!("expected SegmentSealed");
    };
    assert_eq!(world_id, wid);
    assert!(events <= MAINTENANCE_SEAL_CHUNK_EVENTS && events > 0);
    assert_eq!(store.stats().total_events, 65_536);
    assert_eq!(count_all(&store, &backend, base_t + 70_000), 65_536);
    for probe_x in [10i32, 40_000] {
        let job = store.query_sync(
            &backend,
            LookupQuery::inspect_block(wid, probe_x, 64, 0, false),
        );
        assert_eq!(job.matches.len(), 1, "probe x={probe_x} must resolve exactly once mid-session");
        assert_eq!(job.matches[0].seq_id, u64::from(probe_x as u32) + 1);
    }

    // Events recorded after the session froze go to the fresh hot buffer.
    for i in 0..3i32 {
        store.record(
            wid,
            base_t + 65_536 + i64::from(i),
            alice,
            100_000 + i,
            64,
            0,
            ActionKind::BlockPlace,
            AIR_SYMBOL_ID,
            stone,
            0,
            String::new(),
        );
    }

    // Drive every remaining step, asserting the per-step seal bound.
    let mut chunks = 1usize;
    for _ in 0..100_000 {
        match store.step_maintenance(&mut backend, true).unwrap() {
            MaintenanceStep::Idle => break,
            MaintenanceStep::SegmentSealed { events, .. } => {
                assert!(events <= MAINTENANCE_SEAL_CHUNK_EVENTS);
                chunks += 1;
            }
            _ => {}
        }
    }
    assert_eq!(chunks, 65_536 / MAINTENANCE_SEAL_CHUNK_EVENTS);
    assert_eq!(store.stats().segment_count, chunks);
    assert!(store.is_maintenance_idle());

    // Durable across reopen: exact count, order still newest-first by seq.
    let reopened = BlockLogStore::open(&backend, cfg);
    assert_eq!(reopened.stats().total_events, 65_539);
    assert_eq!(count_all(&reopened, &backend, base_t + 70_000), 65_539);
    let job = reopened.query_sync(
        &backend,
        LookupQuery::inspect_block(wid, 100_001, 64, 0, false),
    );
    assert_eq!(job.matches.len(), 1);
    assert_eq!(job.matches[0].kind, ActionKind::BlockPlace);
}

#[test]
fn loaded_history_maintenance_steps_are_bounded_and_lossless() {
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig::default();
    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let bob = store.dict.intern_cause("Bob");
    let stone = store.dict.intern_symbol("minecraft:stone");
    // Loaded history: 30 sealed segments + a few hundred symbols in dict.
    for i in 0..300 {
        store.dict.intern_symbol(&format!("minecraft:hist_{i}"));
    }
    for seg in 0..30i32 {
        for j in 0..20i32 {
            store.record(
                wid,
                1_700_000_000 + i64::from(seg * 20 + j),
                bob,
                seg * 100 + j,
                64,
                0,
                ActionKind::BlockBreak,
                stone,
                AIR_SYMBOL_ID,
                0,
                String::new(),
            );
        }
        store.seal_world(&mut backend, wid).unwrap();
    }
    store.flush_wal(&mut backend).unwrap();

    // Reopen on the loaded history, then burst 9,000 events referencing 200
    // brand-new symbols (dirty dict + pending WAL + dirty manifest next).
    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let mut new_syms = Vec::new();
    for i in 0..200 {
        new_syms.push(store.dict.intern_symbol(&format!("minecraft:burst_{i}")));
    }
    for i in 0..9_000i32 {
        let sym = new_syms[(i as usize) % new_syms.len()];
        store.record(
            wid,
            1_700_100_000 + i64::from(i),
            bob,
            5_000 + i,
            64,
            0,
            ActionKind::BlockBreak,
            sym,
            AIR_SYMBOL_ID,
            0,
            String::new(),
        );
    }

    let mut saw_dict = false;
    let mut saw_wal = false;
    for _ in 0..100_000 {
        match store.step_maintenance(&mut backend, true).unwrap() {
            MaintenanceStep::Idle => break,
            MaintenanceStep::DictEncodeProgress { bytes, .. } => {
                saw_dict = true;
                assert!(
                    bytes <= MAINTENANCE_ENCODE_BUDGET_BYTES + 4_096,
                    "dict step encoded {bytes} bytes in one step"
                );
            }
            MaintenanceStep::ManifestEncodeProgress { bytes, .. } => {
                assert!(bytes <= MAINTENANCE_ENCODE_BUDGET_BYTES + 4_096);
            }
            MaintenanceStep::WalAppended { events, .. } => {
                saw_wal = true;
                assert!(events <= MAINTENANCE_WAL_CHUNK_EVENTS);
            }
            MaintenanceStep::WalRewriteProgress { events, .. } => {
                assert!(events <= MAINTENANCE_WAL_CHUNK_EVENTS);
            }
            _ => {}
        }
    }
    assert!(saw_dict && saw_wal);
    assert!(store.is_maintenance_idle());

    let reopened = BlockLogStore::open(&backend, cfg);
    assert_eq!(reopened.stats().total_events, 600 + 9_000);
    assert_eq!(count_all(&reopened, &backend, 1_700_200_000), 9_600);
    // Newest burst symbol resolves through the persisted dict after reopen.
    let job = reopened.query_sync(
        &backend,
        LookupQuery::inspect_block(wid, 5_000 + 8_999, 64, 0, false),
    );
    assert_eq!(job.matches.len(), 1);
    assert_eq!(
        job.matches[0].old_symbol,
        format!("minecraft:burst_{}", 8_999 % 200)
    );
}

#[test]
fn abandoned_seal_session_recovers_from_wal_without_duplicates() {
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig {
        segment_target_events: 8_192,
        ..Default::default()
    };
    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let carol = store.dict.intern_cause("Carol");
    let stone = store.dict.intern_symbol("minecraft:stone");
    for i in 0..8_192i32 {
        store.record(
            wid,
            1_700_000_000 + i64::from(i),
            carol,
            i,
            64,
            0,
            ActionKind::BlockBreak,
            stone,
            AIR_SYMBOL_ID,
            0,
            String::new(),
        );
    }
    // Seal exactly one chunk, then simulate a trap/crash: drop the store
    // with the session in flight (orphan chunk segment, no manifest yet).
    let _ = drive_until_sealed_chunk(&mut store, &mut backend);
    assert!(store.has_seal_session());
    drop(store);

    let mut reopened = BlockLogStore::open(&backend, cfg.clone());
    assert_eq!(reopened.stats().total_events, 8_192);
    assert_eq!(count_all(&reopened, &backend, 1_700_100_000), 8_192);

    // Driving to completion on the recovered store re-seals cleanly and the
    // pre-rotation WAL is unlinked after the manifest persists.
    drive_idle(&mut reopened, &mut backend);
    let final_store = BlockLogStore::open(&backend, cfg);
    assert_eq!(final_store.stats().total_events, 8_192);
    assert_eq!(count_all(&final_store, &backend, 1_700_100_000), 8_192);
    assert!(backend.read_file(&wal_path(wid)).is_none());
}

#[test]
fn flush_on_shutdown_seals_large_worlds_chunked_and_keeps_small_tails_in_wal() {
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig::default();
    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let w1 = store.dict.intern_world("minecraft:overworld", "world");
    let w2 = store.dict.intern_world("minecraft:the_nether", "world_nether");
    let w3 = store.dict.intern_world("minecraft:the_end", "world_the_end");
    let dave = store.dict.intern_cause("Dave");
    let stone = store.dict.intern_symbol("minecraft:stone");
    for i in 0..1_500i32 {
        store.record(w1, 1_700_000_000 + i64::from(i), dave, i, 64, 0, ActionKind::BlockBreak, stone, AIR_SYMBOL_ID, 0, String::new());
        store.record(w2, 1_700_000_000 + i64::from(i), dave, i, 64, 0, ActionKind::BlockPlace, AIR_SYMBOL_ID, stone, 0, String::new());
    }
    for i in 0..10i32 {
        store.record(w3, 1_700_000_000 + i64::from(i), dave, i, 64, 0, ActionKind::BlockBreak, stone, AIR_SYMBOL_ID, 0, String::new());
    }
    store.flush_on_shutdown(&mut backend).unwrap();
    assert!(store.is_maintenance_idle());

    let reopened = BlockLogStore::open(&backend, cfg);
    assert_eq!(reopened.stats().total_events, 3_010);
    assert_eq!(count_all(&reopened, &backend, 1_700_100_000), 3_010);
    // The two >=1024 worlds sealed; the 10-event world stayed in WAL.
    assert!(reopened.stats().segment_count >= 2);
    let w3_job = reopened.query_sync(
        &backend,
        LookupQuery::inspect_block(w3, 5, 64, 0, false),
    );
    assert_eq!(w3_job.matches.len(), 1);
}

/// Fault-injecting backend: fails (cleanly, or after a partial append) the
/// next append whose path contains an armed substring, exactly once.
#[derive(Default)]
struct FaultBackend {
    inner: MemFileBackend,
    fail_append_substr: Option<String>,
    partial_append_substr: Option<String>,
}

impl FaultBackend {
    fn arm_fail_next_append_matching(&mut self, substr: &str) {
        self.fail_append_substr = Some(substr.to_string());
    }

    fn arm_partial_next_append_matching(&mut self, substr: &str) {
        self.partial_append_substr = Some(substr.to_string());
    }
}

impl FileBackend for FaultBackend {
    fn read_file(&self, path: &str) -> Option<Vec<u8>> {
        self.inner.read_file(path)
    }

    fn write_file(&mut self, path: &str, data: Vec<u8>) -> Result<(), String> {
        self.inner.write_file(path, data)
    }

    fn append_file(&mut self, path: &str, data: &[u8]) -> Result<(), String> {
        if self
            .partial_append_substr
            .as_ref()
            .is_some_and(|s| path.contains(s.as_str()))
        {
            self.partial_append_substr = None;
            self.inner.append_file(path, &data[..data.len() / 2])?;
            return Err("injected partial append".into());
        }
        if self
            .fail_append_substr
            .as_ref()
            .is_some_and(|s| path.contains(s.as_str()))
        {
            self.fail_append_substr = None;
            return Err("injected append failure".into());
        }
        self.inner.append_file(path, data)
    }

    fn remove_file(&mut self, path: &str) -> bool {
        self.inner.remove_file(path)
    }

    fn list_files(&self, prefix: &str) -> Vec<String> {
        self.inner.list_files(prefix)
    }
}

fn wal_files(backend: &MemFileBackend, wid: u16) -> Vec<String> {
    backend
        .list_files(&format!("w/{wid}"))
        .into_iter()
        .filter(|n| parse_wal_file_name(n).is_some())
        .collect()
}

fn record_burst(
    store: &mut BlockLogStore,
    wid: u16,
    actor: u32,
    stone: u32,
    base_t: i64,
    count: i32,
) {
    for i in 0..count {
        store.record(
            wid,
            base_t + i64::from(i),
            actor,
            i,
            64,
            0,
            ActionKind::BlockBreak,
            stone,
            AIR_SYMBOL_ID,
            0,
            String::new(),
        );
    }
}

#[test]
fn torn_wal_rewrite_keeps_old_generation_intact_until_scratch_complete() {
    let base_t = 1_700_000_000i64;
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig::default();
    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let alice = store.dict.intern_cause("Alice");
    let stone = store.dict.intern_symbol("minecraft:stone");
    record_burst(&mut store, wid, alice, stone, base_t, 9_000);
    store.flush_wal(&mut backend).unwrap();

    // Torn tail (crash mid-append) forces the rewrite path on reopen.
    let old_path = wal_path(wid);
    let mut expected_old = backend.read_file(&old_path).unwrap();
    backend
        .append_file(&old_path, b"BCPW\x99\x00\x00\x00torn")
        .unwrap();
    expected_old.extend_from_slice(b"BCPW\x99\x00\x00\x00torn");

    let mut reopened = BlockLogStore::open(&backend, cfg.clone());
    assert_eq!(reopened.stats().hot_events, 9_000);

    // Drive exactly one rewrite chunk, then "crash" (drop the store).
    let mut first_chunk = false;
    for _ in 0..100 {
        match reopened.step_maintenance(&mut backend, true).unwrap() {
            MaintenanceStep::WalRewriteProgress { events, done, .. } => {
                assert!(events <= MAINTENANCE_WAL_CHUNK_EVENTS && events > 0);
                assert!(!done, "9,000 events need several rewrite chunks");
                first_chunk = true;
                break;
            }
            MaintenanceStep::Idle => panic!("idle before rewrite started"),
            _ => {}
        }
    }
    assert!(first_chunk);
    assert_eq!(
        backend.read_file(&old_path).unwrap(),
        expected_old,
        "live WAL generation must be byte-intact mid-rewrite"
    );
    let wals = wal_files(&backend, wid);
    assert_eq!(wals.len(), 2, "old generation + scratch generation: {wals:?}");
    let scratch_name = wals.iter().find(|n| **n != "wal.bcp").unwrap();
    let scratch = backend
        .read_file(&format!("w/{wid}/{scratch_name}"))
        .unwrap();
    assert_eq!(
        decode_wal_tolerant(&scratch).len(),
        MAINTENANCE_WAL_CHUNK_EVENTS,
        "only the first chunk may be in the scratch file at crash time"
    );
    drop(reopened);

    // Crash-reopen: intact old generation + partial scratch merge and
    // deduplicate to exactly the original events.
    let mut crashed = BlockLogStore::open(&backend, cfg.clone());
    assert_eq!(crashed.stats().total_events, 9_000);
    assert_eq!(count_all(&crashed, &backend, base_t + 70_000), 9_000);

    drive_idle(&mut crashed, &mut backend);
    assert_eq!(wal_files(&backend, wid).len(), 1, "old generation removed after scratch completed");
    let final_store = BlockLogStore::open(&backend, cfg);
    assert_eq!(final_store.stats().total_events, 9_000);
    assert_eq!(count_all(&final_store, &backend, base_t + 70_000), 9_000);
}

#[test]
fn wal_rewrite_error_leaves_old_generation_intact_and_reopen_recovers() {
    let base_t = 1_700_000_000i64;
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig::default();
    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let alice = store.dict.intern_cause("Alice");
    let stone = store.dict.intern_symbol("minecraft:stone");
    record_burst(&mut store, wid, alice, stone, base_t, 9_000);
    store.flush_wal(&mut backend).unwrap();

    let old_path = wal_path(wid);
    let mut expected_old = backend.read_file(&old_path).unwrap();
    backend
        .append_file(&old_path, b"BCPW\x99\x00\x00\x00torn")
        .unwrap();
    expected_old.extend_from_slice(b"BCPW\x99\x00\x00\x00torn");

    let mut fault = FaultBackend {
        inner: backend,
        ..Default::default()
    };
    let mut reopened = BlockLogStore::open(&fault, cfg.clone());
    assert_eq!(reopened.stats().hot_events, 9_000);
    // Scratch generation for seqs 1..=9000 is wal_9001.bcp; fail its
    // second chunk (first appending step) exactly once.
    fault.arm_fail_next_append_matching("wal_9001.bcp");
    let mut saw_error = false;
    for _ in 0..100 {
        match reopened.step_maintenance(&mut fault, true) {
            Err(e) => {
                assert!(e.contains("injected"), "unexpected error: {e}");
                saw_error = true;
                break;
            }
            Ok(MaintenanceStep::Idle) => panic!("idle before injected rewrite error"),
            Ok(_) => {}
        }
    }
    assert!(saw_error);
    assert_eq!(
        fault.inner.read_file(&old_path).unwrap(),
        expected_old,
        "failed rewrite must not tear the live WAL generation"
    );

    // Close/reopen with the error behind us: every event still there.
    drop(reopened);
    let mut recovered = BlockLogStore::open(&fault.inner, cfg.clone());
    assert_eq!(recovered.stats().total_events, 9_000);
    assert_eq!(count_all(&recovered, &fault.inner, base_t + 70_000), 9_000);

    drive_idle(&mut recovered, &mut fault.inner);
    assert_eq!(wal_files(&fault.inner, wid).len(), 1);
    let final_store = BlockLogStore::open(&fault.inner, cfg);
    assert_eq!(final_store.stats().total_events, 9_000);
    assert_eq!(count_all(&final_store, &fault.inner, base_t + 70_000), 9_000);
}

#[test]
fn wal_append_partial_write_error_poisons_wal_instead_of_stranding_frames() {
    let base_t = 1_700_000_000i64;
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig::default();
    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let alice = store.dict.intern_cause("Alice");
    let stone = store.dict.intern_symbol("minecraft:stone");
    record_burst(&mut store, wid, alice, stone, base_t, 100);
    store.flush_wal(&mut backend).unwrap();

    let mut fault = FaultBackend {
        inner: backend,
        ..Default::default()
    };
    let mut reopened = BlockLogStore::open(&fault, cfg.clone());
    record_burst(&mut reopened, wid, alice, stone, base_t + 100, 50);
    fault.arm_partial_next_append_matching("/wal.bcp");
    let mut saw_error = false;
    for _ in 0..100 {
        match reopened.step_maintenance(&mut fault, true) {
            Err(e) => {
                assert!(e.contains("injected"), "unexpected error: {e}");
                saw_error = true;
                break;
            }
            Ok(MaintenanceStep::Idle) => panic!("idle before injected append error"),
            Ok(_) => {}
        }
    }
    assert!(saw_error);
    // The torn frame sits at the legacy WAL tail; only the first flush
    // (100 events) decodes from it.
    assert_eq!(
        decode_wal_tolerant(&fault.inner.read_file(&wal_path(wid)).unwrap()).len(),
        100
    );

    // Recovery re-encodes all 150 hot events into a clean scratch
    // generation instead of appending behind the torn bytes.
    drive_idle(&mut reopened, &mut fault);
    let final_store = BlockLogStore::open(&fault.inner, cfg);
    assert_eq!(final_store.stats().total_events, 150);
    assert_eq!(count_all(&final_store, &fault.inner, base_t + 70_000), 150);
    assert_eq!(wal_files(&fault.inner, wid).len(), 1);
}

#[test]
fn purge_at_65536_high_water_is_bounded_and_repack_crash_safe() {
    let base_t = 1_700_000_000i64;
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig {
        segment_target_events: 65_536,
        ..Default::default()
    };
    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let alice = store.dict.intern_cause("Alice");
    let stone = store.dict.intern_symbol("minecraft:stone");
    record_burst(&mut store, wid, alice, stone, base_t, 65_536);
    drive_idle(&mut store, &mut backend);
    assert_eq!(store.stats().segment_count, 65_536 / MAINTENANCE_SEAL_CHUNK_EVENTS);
    assert_eq!(store.stats().total_events, 65_536);

    // Cutoff lands mid-segment 20 (0-based): segments 0..20 drop whole,
    // segment 20 repacks its 1,024 survivors, 21..32 are kept.
    let cutoff = base_t + 20 * 2_048 + 1_024;
    let seg_files_before: std::collections::HashSet<String> = backend
        .files
        .keys()
        .filter(|p| p.contains("/seg_"))
        .cloned()
        .collect();

    // Preconditions for the boundary segment: its file must decode with
    // exactly the expected meta bounds and survivor count, otherwise the
    // purge job's repack branch can never legitimately trigger.
    let seg20_bytes = backend
        .read_file(&segment_path(wid, 20))
        .expect("boundary segment 20 file present after sealing");
    let (seg20_meta, seg20_events) =
        decode_segment(&seg20_bytes).expect("boundary segment 20 decodes");
    assert_eq!(seg20_meta.event_count, 2_048);
    assert_eq!(seg20_meta.min_time, base_t + 20 * 2_048);
    assert_eq!(seg20_meta.max_time, base_t + 20 * 2_048 + 2_047);
    assert_eq!(seg20_events.len(), 2_048);
    assert_eq!(
        seg20_events
            .iter()
            .filter(|e| e.time_sec >= cutoff)
            .count(),
        1_024,
        "boundary segment must straddle the cutoff with 1,024 survivors"
    );

    assert!(store.request_purge(cutoff, Some(wid), true));
    assert!(!store.request_purge(cutoff, Some(wid), true), "second purge must be rejected while one is active");

    // Drive bounded purge steps until the repack chunk file lands, then
    // crash (drop the store) with the swap done in RAM but no manifest
    // persisted for it.
    let mut new_file_seen = false;
    for _ in 0..10_000 {
        match store.step_maintenance(&mut backend, true).unwrap() {
            MaintenanceStep::PurgeProgress {
                segments_examined,
                events,
                ..
            } => {
                assert!(segments_examined <= MAINTENANCE_PURGE_SEGMENTS_PER_STEP);
                assert!(events <= MAINTENANCE_PURGE_HOT_CHUNK_EVENTS);
            }
            MaintenanceStep::Idle => panic!(
                "idle before repack chunk landed: purge_in_progress={} seal_paused={} segment_count={} seg20_present={} seg32_present={} report={:?}",
                store.purge_in_progress(),
                store.seal_paused(),
                store.stats().segment_count,
                backend.read_file(&segment_path(wid, 20)).is_some(),
                backend.read_file(&segment_path(wid, 32)).is_some(),
                store.take_purge_report(),
            ),
            _ => {}
        }
        let has_new = backend
            .files
            .keys()
            .filter(|p| p.contains("/seg_"))
            .any(|p| !seg_files_before.contains(p));
        if has_new {
            new_file_seen = true;
            break;
        }
    }
    assert!(new_file_seen, "repacked chunk file never appeared");
    drop(store);

    // Crash-reopen mid-purge: the persisted manifest still lists the old
    // segment 20 (its file was not yet unlinked) and the orphan repack
    // chunk is ignored — survivors resolve exactly once from the old
    // segment, and the kept tail is untouched.
    let mut recovered = BlockLogStore::open(&backend, cfg.clone());
    assert_eq!(recovered.stats().segment_count, 32);
    for (x, seq) in [(10i32, 11u64), (40_970, 40_971), (42_960, 42_961), (60_000, 60_001)] {
        let job = recovered.query_sync(
            &backend,
            LookupQuery::inspect_block(wid, x, 64, 0, false),
        );
        assert_eq!(job.matches.len(), 1, "probe x={x} must resolve exactly once after mid-purge crash");
        assert_eq!(job.matches[0].seq_id, seq);
    }

    // Re-run the purge on the recovered store, still one bounded unit
    // per step, to completion.
    assert!(recovered.request_purge(cutoff, Some(wid), true));
    for _ in 0..100_000 {
        match recovered.step_maintenance(&mut backend, true).unwrap() {
            MaintenanceStep::Idle => break,
            MaintenanceStep::PurgeProgress {
                segments_examined,
                events,
                ..
            } => {
                assert!(segments_examined <= MAINTENANCE_PURGE_SEGMENTS_PER_STEP);
                assert!(events <= MAINTENANCE_PURGE_HOT_CHUNK_EVENTS);
            }
            _ => {}
        }
    }
    let report = recovered.take_purge_report().expect("purge report after completion");
    assert_eq!(report.segments_dropped, 20);
    assert_eq!(report.segments_repacked, 1);
    assert_eq!(report.events_removed, 20 * 2_048 + 1_024);
    assert!(!recovered.purge_in_progress());
    assert_eq!(recovered.stats().segment_count, 12);
    assert_eq!(recovered.stats().total_events, 23_552);
    assert_eq!(count_all(&recovered, &backend, base_t + 70_000), 23_552);
    let dropped = recovered.query_sync(
        &backend,
        LookupQuery::inspect_block(wid, 10, 64, 0, false),
    );
    assert!(dropped.matches.is_empty(), "purged probe must not resolve");
    // Old boundary segment unlinked once its replacement was persisted;
    // the repack chunk lives under a fresh segment seq.
    for expired in 0..=20 {
        assert!(backend.read_file(&segment_path(wid, expired)).is_none());
    }
    assert!(backend.read_file(&segment_path(wid, 32)).is_some());

    let final_store = BlockLogStore::open(&backend, cfg);
    assert_eq!(final_store.stats().total_events, 23_552);
    assert_eq!(final_store.stats().segment_count, 12);
    assert_eq!(count_all(&final_store, &backend, base_t + 70_000), 23_552);
}

#[test]
fn completion_tables_gate_aliases_by_permission() {
    let all = |_: &str| true;
    let roots = root_suggestions("", all);
    for expected in ["lookup", "l", "rollback", "rb", "restore", "rs", "inspect", "i", "teleport", "tp", "undo", "near", "compact"] {
        assert!(roots.contains(&expected.to_string()), "missing {expected} in {roots:?}");
    }
    // Lookup-only sender: canonical + alias + near (same node), nothing else.
    let lookup_only = root_suggestions("", |n| n == "coreprotect.lookup");
    assert_eq!(
        lookup_only,
        vec!["lookup".to_string(), "l".to_string(), "near".to_string()]
    );
    // Case-insensitive prefix; Unicode prefix never panics (char-safe).
    let l_only: Vec<String> = ["lookup", "l"]
        .iter()
        .map(|s| (*s).to_string())
        .collect();
    assert_eq!(root_suggestions("L", |n| n == "coreprotect.lookup"), l_only);
    assert!(root_suggestions("é", all).is_empty());
    assert!(root_suggestions("lookupé", all).is_empty());
    // Undo pseudo-node: restore permission alone offers undo.
    let undo_roots = root_suggestions("u", |n| n == "coreprotect.restore");
    assert_eq!(undo_roots, vec!["undo".to_string()]);

    assert_eq!(subcommand_permission("RB"), Some("coreprotect.rollback"));
    assert_eq!(subcommand_permission("l"), Some("coreprotect.lookup"));
    assert_eq!(subcommand_permission("tp"), Some("coreprotect.teleport"));
    assert_eq!(subcommand_permission("bogus"), None);

    assert!(param_keys_for("l").unwrap().contains(&"u:"));
    assert!(param_keys_for("rb").unwrap().contains(&"#preview"));
    assert!(!param_keys_for("rollback").unwrap().contains(&"#count"));
    assert_eq!(param_keys_for("purge"), Some(&["t:", "w:", "#optimize"][..]));
    assert_eq!(param_keys_for("inspect"), None);
}

#[test]
fn lookup_denial_hides_all_lookup_aliases_but_not_siblings() {
    let roots = root_suggestions("", |node| node != "coreprotect.lookup");
    for alias in ["lookup", "l", "near"] {
        assert!(!roots.iter().any(|name| name == alias));
        assert_eq!(subcommand_permission(&alias.to_ascii_uppercase()), Some("coreprotect.lookup"));
    }
    for allowed in ["status", "rollback", "inspect", "tp"] {
        assert!(roots.iter().any(|name| name == allowed));
    }
}

/// Bench plan (manual, ignored): measures per-step guest-equivalent work on
/// a loaded history — 65,536-event seal sessions plus dict/manifest encodes
/// over hundreds of segments. Run:
///   cargo test -p blocklog-core --test engine bench_loaded_history -- --ignored --nocapture
/// Pass criterion: max single-step duration stays a small fraction of the
/// 25 ms guest CPU budget on the target host (native timings here are a
/// lower bound; WASM guest steps are slower, hence the chunk constants in
/// `store` are sized by event/byte counts, not by these numbers).
#[test]
#[ignore = "manual bench"]
fn bench_loaded_history_maintenance_step_timing() {
    use std::time::Instant;
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig {
        segment_target_events: 65_536,
        ..Default::default()
    };
    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let eve = store.dict.intern_cause("Eve");
    let stone = store.dict.intern_symbol("minecraft:stone");
    for seg in 0..50i32 {
        for j in 0..100i32 {
            store.record(wid, 1_700_000_000 + i64::from(seg * 100 + j), eve, seg * 100 + j, 64, 0, ActionKind::BlockBreak, stone, AIR_SYMBOL_ID, 0, String::new());
        }
        store.seal_world(&mut backend, wid).unwrap();
    }
    for i in 0..65_536i32 {
        store.record(wid, 1_700_100_000 + i64::from(i), eve, i, 64, 0, ActionKind::BlockBreak, stone, AIR_SYMBOL_ID, 0, String::new());
    }
    let mut durations_ms = Vec::new();
    let mut sealed = 0usize;
    loop {
        let t0 = Instant::now();
        let step = store.step_maintenance(&mut backend, true).unwrap();
        durations_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
        match step {
            MaintenanceStep::Idle => break,
            MaintenanceStep::SegmentSealed { .. } => sealed += 1,
            _ => {}
        }
    }
    durations_ms.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let n = durations_ms.len();
    println!(
        "[bench] {} steps, {} chunks sealed, p50 {:.3} ms, p95 {:.3} ms, max {:.3} ms",
        n,
        sealed,
        durations_ms[n / 2],
        durations_ms[(n as f64 * 0.95) as usize],
        durations_ms[n - 1],
    );
    assert_eq!(sealed, 65_536 / MAINTENANCE_SEAL_CHUNK_EVENTS);
}

/// Wrapper backend that can fail one `append_file` call to force a WAL rewrite.
struct FailOnceAppendBackend<'a> {
    inner: &'a mut MemFileBackend,
    fail_next_append: bool,
}

impl FileBackend for FailOnceAppendBackend<'_> {
    fn read_file(&self, path: &str) -> Option<Vec<u8>> {
        self.inner.read_file(path)
    }
    fn write_file(&mut self, path: &str, data: Vec<u8>) -> Result<(), String> {
        self.inner.write_file(path, data)
    }
    fn append_file(&mut self, path: &str, data: &[u8]) -> Result<(), String> {
        if self.fail_next_append {
            self.fail_next_append = false;
            return Err("simulated torn append".into());
        }
        self.inner.append_file(path, data)
    }
    fn remove_file(&mut self, path: &str) -> bool {
        self.inner.remove_file(path)
    }
    fn list_files(&self, prefix: &str) -> Vec<String> {
        self.inner.list_files(prefix)
    }
}

/// H4a: A WAL rewrite completing while an active seal session's pre-rotation
/// WAL is still unmanifested must NEVER unlink that pre-rotation WAL.
#[test]
fn wal_rewrite_preserves_unmanifested_seal_session_wal() {
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig {
        segment_target_events: MAINTENANCE_SEAL_CHUNK_EVENTS * 2,
        ..Default::default()
    };
    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let eve = store.dict.intern_cause("Eve");
    let stone = store.dict.intern_symbol("minecraft:stone");
    let base_t = 1_700_000_000i64;
    let initial_count = MAINTENANCE_SEAL_CHUNK_EVENTS * 2;
    for i in 0..initial_count {
        store.record(
            wid,
            base_t + i as i64,
            eve,
            i as i32,
            64,
            0,
            ActionKind::BlockBreak,
            stone,
            AIR_SYMBOL_ID,
            0,
            String::new(),
        );
    }
    store.flush_wal(&mut backend).unwrap();
    let pre_rot_wal = wal_path(wid);
    assert!(backend.read_file(&pre_rot_wal).is_some(), "initial WAL must exist");

    // Seal ONLY the first chunk so the seal session stays active and manifest.bin
    // is NOT yet persisted.
    let meta = store.maybe_seal_one(&mut backend).unwrap().expect("first chunk sealed");
    assert_eq!(meta.event_count as usize, MAINTENANCE_SEAL_CHUNK_EVENTS);
    assert!(store.has_seal_session(), "seal session must remain active");

    // Append new post-rotation hot events and force a WAL rewrite via a failed append.
    for j in 0..10 {
        store.record(
            wid,
            base_t + (initial_count + j) as i64,
            eve,
            (initial_count + j) as i32,
            64,
            0,
            ActionKind::BlockPlace,
            AIR_SYMBOL_ID,
            stone,
            0,
            String::new(),
        );
    }
    let mut failing = FailOnceAppendBackend {
        inner: &mut backend,
        fail_next_append: true,
    };
    let mut saw_append_err = false;
    for _ in 0..16 {
        match store.step_durability(&mut failing) {
            Err(_) => {
                saw_append_err = true;
                break;
            }
            Ok(MaintenanceStep::Idle) => break,
            Ok(_) => {}
        }
    }
    assert!(saw_append_err, "failed append should poison the new WAL generation");

    // Drive the WAL rewrite to completion (without persisting manifest.bin).
    // Pause sealing so only the rewrite finishes.
    store.set_seal_paused(true);
    let mut rewrite_done = false;
    for _ in 0..16 {
        match store.step_maintenance(&mut backend, true).unwrap() {
            MaintenanceStep::WalRewriteProgress { done: true, .. } => {
                rewrite_done = true;
                break;
            }
            MaintenanceStep::ManifestEncodeProgress { .. } => {
                // Stop before any manifest commit could drain pending removals.
                panic!("manifest should not commit before rewrite in this setup");
            }
            MaintenanceStep::Idle => break,
            _ => {}
        }
    }
    assert!(rewrite_done, "WAL rewrite must complete");
    assert!(
        backend.read_file(&pre_rot_wal).is_some(),
        "pre-rotation WAL backing active seal session must NOT be unlinked by WAL rewrite"
    );

    // Simulate crash before manifest.bin commits: reopening must recover ALL
    // initial_count + 10 events with zero loss!
    drop(store);
    let mut recovered = BlockLogStore::open(&backend, cfg);
    assert_eq!(
        recovered.stats().total_events as usize,
        initial_count + 10,
        "all sealed-session and post-rotation events must survive crash reopen"
    );
    // Driving maintenance to Idle afterwards cleans up old WALs once manifest commits.
    for _ in 0..1000 {
        if matches!(
            recovered.step_maintenance(&mut backend, true).unwrap(),
            MaintenanceStep::Idle
        ) {
            break;
        }
    }
    assert_eq!(recovered.stats().total_events as usize, initial_count + 10);
    assert!(
        backend.read_file(&pre_rot_wal).is_none(),
        "pre-rotation WAL should be unlinked once a clean manifest commits"
    );
}

/// H4b: `PurgePhase::Hot` emptying a world's hot buffer while `pending_wal_removals`
/// still holds an unmanifested pre-rotation WAL must NOT unlink that WAL.
#[test]
fn hot_purge_empty_preserves_unmanifested_pending_wal_removal() {
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig {
        segment_target_events: MAINTENANCE_SEAL_CHUNK_EVENTS,
        ..Default::default()
    };
    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let eve = store.dict.intern_cause("Eve");
    let stone = store.dict.intern_symbol("minecraft:stone");
    let keep_t = 1_700_010_000i64;
    let old_t = 1_700_000_100i64;
    let cutoff = 1_700_005_000i64;

    // Record recent events (all >= cutoff) and flush WAL.
    for i in 0..MAINTENANCE_SEAL_CHUNK_EVENTS {
        store.record(
            wid,
            keep_t + i as i64,
            eve,
            i as i32,
            64,
            0,
            ActionKind::BlockBreak,
            stone,
            AIR_SYMBOL_ID,
            0,
            String::new(),
        );
    }
    store.flush_wal(&mut backend).unwrap();
    let pre_rot_wal = wal_path(wid);
    assert!(backend.read_file(&pre_rot_wal).is_some());

    // Seal all recent events into seg_0 without committing manifest.bin:
    // `pending_wal_removals` now holds `(wid, pre_rot_wal)`.
    let meta = store.maybe_seal_one(&mut backend).unwrap().expect("chunk sealed");
    assert_eq!(meta.event_count as usize, MAINTENANCE_SEAL_CHUNK_EVENTS);
    assert!(!store.has_seal_session(), "session finished; old WAL is now in pending_wal_removals");
    assert!(backend.read_file(&pre_rot_wal).is_some());

    // Record old events (< cutoff) in the new hot buffer, flush their new WAL.
    for j in 0..16 {
        store.record(
            wid,
            old_t + j,
            eve,
            j as i32,
            65,
            0,
            ActionKind::BlockPlace,
            AIR_SYMBOL_ID,
            stone,
            0,
            String::new(),
        );
    }
    // Append only the new hot WAL (without running manifest encode).
    loop {
        match store.step_maintenance(&mut backend, true).unwrap() {
            MaintenanceStep::WalAppended { .. } => break,
            MaintenanceStep::ManifestEncodeProgress { .. } => {
                panic!("manifest must not commit before purge starts");
            }
            MaintenanceStep::Idle => break,
            _ => {}
        }
    }

    // Start incremental purge: manifest encode is blocked while purge_job is active,
    // and PurgePhase::Hot removes all 16 old hot events -> WorldDoneRemoveWals.
    assert!(store.request_purge(cutoff, Some(wid), false));
    let mut purge_done = false;
    for _ in 0..256 {
        match store.step_maintenance(&mut backend, true).unwrap() {
            MaintenanceStep::PurgeProgress { done: true, .. } => {
                purge_done = true;
                break;
            }
            MaintenanceStep::ManifestEncodeProgress { .. } => {
                panic!("manifest encode must remain blocked while purge is active");
            }
            MaintenanceStep::Idle => break,
            _ => {}
        }
    }
    assert!(purge_done, "purge must finish");
    assert!(
        backend.read_file(&pre_rot_wal).is_some(),
        "pre-rotation WAL in pending_wal_removals must NOT be unlinked by PurgePhase::Hot"
    );

    // Simulate crash right after PurgePhase::Hot finished, before manifest.bin commits!
    drop(store);
    let recovered = BlockLogStore::open(&backend, cfg);
    assert_eq!(
        recovered.stats().total_events as usize,
        MAINTENANCE_SEAL_CHUNK_EVENTS,
        "all sealed events must survive crash reopen via preserved pre-rotation WAL"
    );
}

/// M4: Multi-chunk in-place `PurgePhase::Hot` preserves survivor order, retains
/// newly appended post-snapshot events, hides the uncollapsed gap from scans/stats,
/// and removes all expired events accurately.
#[test]
fn multi_chunk_hot_purge_in_place_preserves_order_and_post_snapshot_events() {
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig {
        segment_target_events: 100_000,
        ..Default::default()
    };
    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let eve = store.dict.intern_cause("Eve");
    let stone = store.dict.intern_symbol("minecraft:stone");
    let cutoff = 1_700_005_000i64;
    let total_snapshot = MAINTENANCE_PURGE_HOT_CHUNK_EVENTS * 2 + 500; // spans 3 chunks

    // Interleave expired (< cutoff) and surviving (>= cutoff) events across all 3 chunks.
    let mut expected_survivor_seqs = Vec::new();
    for i in 0..total_snapshot {
        let keep = i % 3 == 0;
        let t = if keep { cutoff + i as i64 } else { cutoff - 1_000 - i as i64 };
        let seq = store.record(
            wid,
            t,
            eve,
            i as i32,
            64,
            0,
            ActionKind::BlockBreak,
            stone,
            AIR_SYMBOL_ID,
            0,
            String::new(),
        );
        if keep {
            expected_survivor_seqs.push(seq);
        }
    }
    let expected_removed = (total_snapshot - expected_survivor_seqs.len()) as u64;
    store.flush_wal(&mut backend).unwrap();

    assert!(store.request_purge(cutoff, Some(wid), false));

    // Advance until ONE hot-purge chunk has run (gap is now open).
    let mut hot_chunks = 0usize;
    for _ in 0..64 {
        if let MaintenanceStep::PurgeProgress { events, done, .. } =
            store.step_maintenance(&mut backend, true).unwrap()
        {
            if events > 0 {
                hot_chunks += 1;
                break;
            }
            assert!(!done);
        }
    }
    assert_eq!(hot_chunks, 1);

    // Mid-purge scan and stats must skip the uncollapsed gap (zero removed events from
    // chunk 0 appear in stats or lookup).
    let mid_stats = store.stats();
    assert!(
        (mid_stats.hot_events as usize) < total_snapshot,
        "stats must exclude the uncollapsed purge gap"
    );
    let mid_probe_removed = store.query_sync(
        &backend,
        LookupQuery::inspect_block(wid, 1, 64, 0, false),
    );
    assert!(
        mid_probe_removed.matches.is_empty(),
        "removed event in chunk 0 gap must not appear in mid-purge scan"
    );
    let mid_probe_kept = store.query_sync(
        &backend,
        LookupQuery::inspect_block(wid, 0, 64, 0, false),
    );
    assert_eq!(mid_probe_kept.matches.len(), 1, "kept event in chunk 0 must still scan");

    // Append new post-snapshot events WHILE hot purge is mid-flight!
    let mut post_snapshot_seqs = Vec::new();
    for j in 0..25 {
        let seq = store.record(
            wid,
            cutoff + 50_000 + j,
            eve,
            100_000 + j as i32,
            64,
            0,
            ActionKind::BlockPlace,
            AIR_SYMBOL_ID,
            stone,
            0,
            String::new(),
        );
        post_snapshot_seqs.push(seq);
    }

    // Finish purge + WAL rewrite cleanly.
    for _ in 0..512 {
        if matches!(
            store.step_maintenance(&mut backend, true).unwrap(),
            MaintenanceStep::Idle
        ) {
            break;
        }
    }
    let report = store.take_purge_report().expect("purge report");
    assert_eq!(report.events_removed, expected_removed);

    let mut expected_all = expected_survivor_seqs;
    expected_all.extend_from_slice(&post_snapshot_seqs);
    assert_eq!(store.stats().total_events as usize, expected_all.len());

    // Reopen from disk to verify WAL rewrite persisted the exact compacted + post-snapshot set
    // in strictly ascending sequence order.
    drop(store);
    let reopened = BlockLogStore::open(&backend, cfg);
    assert_eq!(reopened.stats().total_events as usize, expected_all.len());

    let mut q = LookupQuery::inspect_block(wid, 0, 64, 0, false);
    q.spatial = SpatialFilter::WorldOnly { world_id: wid };
    q.limit = None;
    let job = reopened.query_sync(&backend, q);
    let mut actual_seqs: Vec<u64> = job.matches.iter().map(|e| e.seq_id).collect();
    actual_seqs.reverse(); // query returns newest-first
    assert_eq!(actual_seqs, expected_all, "survivors + post-snapshot events must match in exact order");
}

/// Low: `step_durability` flushes dict, WAL, rollbacks, and manifest in priority order
/// before any sealing or purge work runs.
#[test]
fn step_durability_prioritizes_dict_wal_rollbacks_manifest_before_sealing_or_purge() {
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig {
        segment_target_events: 16,
        ..Default::default()
    };
    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let eve = store.dict.intern_cause("Eve");
    let stone = store.dict.intern_symbol("minecraft:stone");

    // Exceed segment_target_events so a seal candidate is eligible, AND mark a rollback dirty.
    for i in 0..32i32 {
        store.record(
            wid,
            1_700_000_000 + i64::from(i),
            eve,
            i,
            64,
            0,
            ActionKind::BlockBreak,
            stone,
            AIR_SYMBOL_ID,
            0,
            String::new(),
        );
    }
    store.mark_rolled_back(&mut backend, wid, &[1, 2, 3]).unwrap();

    let mut steps = Vec::new();
    loop {
        let step = store.step_durability(&mut backend).unwrap();
        if step == MaintenanceStep::Idle {
            break;
        }
        steps.push(step);
    }

    assert!(
        steps.iter().all(|s| !matches!(
            s,
            MaintenanceStep::SegmentSealed { .. } | MaintenanceStep::PurgeProgress { .. }
        )),
        "step_durability must never spend budget on sealing or purge: {steps:?}"
    );
    assert!(matches!(steps[0], MaintenanceStep::DictEncodeProgress { .. }), "dict first: {steps:?}");
    assert!(
        steps.iter().any(|s| matches!(s, MaintenanceStep::WalAppended { .. })),
        "WAL appended: {steps:?}"
    );
    assert!(
        steps.iter().any(|s| matches!(s, MaintenanceStep::RollbacksPersisted { .. })),
        "rollbacks persisted: {steps:?}"
    );

    // Even if shutdown budget expired right after step_durability (before sealing),
    // reopening recovers every event and every rollback flag!
    drop(store);
    let reopened = BlockLogStore::open(&backend, cfg);
    assert_eq!(reopened.stats().total_events, 32);
    assert!(reopened.is_rolled_back(wid, 1));
    assert!(reopened.is_rolled_back(wid, 2));
    assert!(reopened.is_rolled_back(wid, 3));
    assert!(!reopened.is_rolled_back(wid, 4));
}
